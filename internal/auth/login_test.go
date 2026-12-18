package auth

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestLoginFullOAuth21FlowDCRAndLogout(t *testing.T) {
	t.Parallel()

	mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
	storePath := filepath.Join(t.TempDir(), "tokens.json")
	store := NewFileStore(storePath)

	var promptBuf bytes.Buffer
	opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	res, err := Login(ctx, LoginOptions{
		Server:          "github",
		Endpoint:        mock.Endpoint(),
		Store:           store,
		OpenBrowser:     opener,
		PromptOut:       &promptBuf,
		HTTPClient:      mock.Server.Client(),
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.NotNil(t, res)

	cbStatus, cbBody := waitCB()
	assert.Equal(t, http.StatusOK, cbStatus)
	assert.Contains(t, cbBody, "Authentication complete")

	assert.Equal(t, "github", res.Server)
	assert.Equal(t, mock.Endpoint(), res.Endpoint)
	assert.True(t, res.HasRefresh)
	assert.False(t, res.ExpiresAt.IsZero())
	assert.Contains(t, res.Scopes, "mcp:read")
	assert.Contains(t, res.Scopes, "offline_access")
	assert.Contains(t, promptBuf.String(), "/authorize")

	assert.Equal(t, int32(1), mock.DCRCalls.Load())
	assert.Equal(t, int32(1), mock.AuthorizeCalls.Load())
	assert.Equal(t, int32(1), mock.TokenCalls.Load())
	authParams := mock.LastAuthParams()
	assert.Equal(t, "S256", authParams.Get("code_challenge_method"))
	assert.Equal(t, mock.Endpoint(), authParams.Get("resource"))

	wantAccess, wantRefresh := mock.Tokens()
	require.NotEmpty(t, wantAccess)
	require.NotEmpty(t, wantRefresh)

	rec, err := store.Get("github")
	require.NoError(t, err)
	assert.Equal(t, wantAccess, rec.Token.AccessToken)
	assert.Equal(t, wantRefresh, rec.Token.RefreshToken)
	assert.Equal(t, "dcr-client-001", rec.ClientID)
	assert.Equal(t, mock.Endpoint(), rec.Resource)
	assert.Equal(t, mock.Server.URL+"/token", rec.TokenURL)

	info, err := os.Stat(storePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	// Logout removes the persisted token cleanly and is idempotent.
	require.NoError(t, Logout(store, "github"))
	_, err = store.Get("github")
	require.ErrorIs(t, err, ErrTokenNotFound)
	require.NoError(t, Logout(store, "github"))
}

func TestLoginPreregisteredClient(t *testing.T) {
	t.Parallel()

	mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode:             "oauth",
		ExpectedClientID:     "pre-client-42",
		ExpectedClientSecret: "pre-secret-99",
	})
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

	res, err := Login(context.Background(), LoginOptions{
		Server:          "enterprise",
		Endpoint:        mock.Endpoint(),
		Store:           store,
		ClientID:        "pre-client-42",
		ClientSecret:    "pre-secret-99",
		OpenBrowser:     opener,
		HTTPClient:      mock.Server.Client(),
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	assert.Equal(t, "enterprise", res.Server)
	cbStatus, _ := waitCB()
	assert.Equal(t, http.StatusOK, cbStatus)

	assert.Zero(t, mock.DCRCalls.Load(), "preregistered client must skip DCR")

	rec, err := store.Get("enterprise")
	require.NoError(t, err)
	assert.Equal(t, "pre-client-42", rec.ClientID)
	assert.Equal(t, "pre-secret-99", rec.ClientSecret)
}

func TestLoginLegacySSEOnlyServer(t *testing.T) {
	t.Parallel()

	t.Run("SSE-only server returning 401 on GET", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode: "oauth",
			SSEOnly:  true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "legacy-sse",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, "legacy-sse", res.Server)
		assert.True(t, res.HasRefresh)

		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)

		assert.Equal(t, int32(1), mock.SSEGetCalls.Load())

		wantAccess, _ := mock.Tokens()
		require.NotEmpty(t, wantAccess)

		rec, err := store.Get("legacy-sse")
		require.NoError(t, err)
		assert.Equal(t, wantAccess, rec.Token.AccessToken)
	})

	t.Run("SSE-only server returning 403 insufficient_scope completes OAuth flow", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:          "oauth",
			SSEOnly:           true,
			InsufficientScope: true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "sse-stepup",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, "sse-stepup", res.Server)
		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)
	})
}

func TestLoginNoBrowserAndFallbackOnOpenerError(t *testing.T) {
	t.Parallel()

	t.Run("NoBrowser skips opener and prints auth URL", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		var openerCalled atomic.Bool
		pr, pw := io.Pipe()
		t.Cleanup(func() {
			_ = pw.Close()
			_ = pr.Close()
		})
		promptCh, visitErrCh := testutil.DriveNoBrowserAuthURL(t, pr, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:    "headless",
			Endpoint:  mock.Endpoint(),
			Store:     store,
			NoBrowser: true,
			OpenBrowser: func(context.Context, string) error {
				openerCalled.Store(true)
				return nil
			},
			PromptOut:       pw,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		_ = pw.Close()
		require.NoError(t, err)
		require.NoError(t, <-visitErrCh)
		assert.Contains(t, <-promptCh, "/authorize")
		assert.Equal(t, "headless", res.Server)
		assert.False(t, openerCalled.Load())
	})

	t.Run("browser launch error falls back to manual URL", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		pr, pw := io.Pipe()
		t.Cleanup(func() {
			_ = pw.Close()
			_ = pr.Close()
		})
		promptCh, visitErrCh := testutil.DriveNoBrowserAuthURL(t, pr, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:   "fallback",
			Endpoint: mock.Endpoint(),
			Store:    store,
			OpenBrowser: func(context.Context, string) error {
				return errors.New("xdg-open not found")
			},
			PromptOut:       pw,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		_ = pw.Close()
		require.NoError(t, err)
		require.NoError(t, <-visitErrCh)
		assert.Equal(t, "fallback", res.Server)
		assert.Contains(t, <-promptCh, "xdg-open not found")
	})
}

func TestLoginNegativeCases(t *testing.T) {
	t.Parallel()

	t.Run("option validation errors", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		tests := []struct {
			name   string
			opts   LoginOptions
			redact []string
		}{
			{name: "empty server", opts: LoginOptions{Endpoint: "https://example.com/mcp", Store: store}},
			{name: "empty endpoint", opts: LoginOptions{Server: "srv", Store: store}},
			{name: "invalid endpoint", opts: LoginOptions{Server: "srv", Endpoint: "://bad", Store: store}},
			{name: "plaintext non-loopback http", opts: LoginOptions{Server: "srv", Endpoint: "http://example.com/mcp", Store: store}},
			{
				name:   "embedded credentials redacted",
				opts:   LoginOptions{Server: "srv", Endpoint: "https://alice:super-secret-pass@example.com/mcp", Store: store},
				redact: []string{"super-secret-pass", "alice"},
			},
			{name: "non-HTTP scheme", opts: LoginOptions{Server: "srv", Endpoint: "ftp://localhost/mcp", Store: store}},
			{name: "fragment in endpoint", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp#frag", Store: store}},
			{name: "whitespace in endpoint", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp ", Store: store}},
			{name: "nil store", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp"}},
			{name: "secret without client id", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: store, ClientSecret: "sec"}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := Login(context.Background(), tc.opts)
				require.Error(t, err)
				for _, secret := range tc.redact {
					assert.NotContains(t, err.Error(), secret)
				}
			})
		}
	})

	t.Run("Logout validation errors", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.Error(t, Logout(nil, "srv"))
		require.Error(t, Logout(store, ""))
		require.Error(t, Logout(store, "   "))
	})

	t.Run("state mismatch fails without persisting", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:    "oauth",
			TamperState: true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "bad-state",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "state mismatch")
		_, _ = waitCB()

		_, getErr := store.Get("bad-state")
		assert.ErrorIs(t, getErr, ErrTokenNotFound)
	})

	t.Run("callback OAuth error escapes HTML and fails login", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:          "oauth",
			CallbackError:     "access_denied",
			CallbackErrorDesc: "<script>alert(1)</script>",
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "denied",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "access_denied")

		cbStatus, cbBody := waitCB()
		assert.Equal(t, http.StatusBadRequest, cbStatus)
		assert.NotContains(t, cbBody, "<script>")
		assert.Contains(t, cbBody, "&lt;script&gt;")
	})

	t.Run("callback missing code returns 400 without aborting login", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode: "oauth",
			OmitCode: true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		var cbStatus atomic.Int32

		_, err := Login(context.Background(), LoginOptions{
			Server:   "no-code",
			Endpoint: mock.Endpoint(),
			Store:    store,
			OpenBrowser: func(ctx context.Context, rawURL string) error {
				req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
				if reqErr != nil {
					return reqErr
				}
				resp, doErr := mock.Server.Client().Do(req)
				if doErr != nil {
					return doErr
				}
				defer func() { _ = resp.Body.Close() }()
				_, _ = io.Copy(io.Discard, resp.Body)
				cbStatus.Store(int32(resp.StatusCode))
				return nil
			},
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 60 * time.Millisecond,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")
		assert.Equal(t, int32(http.StatusBadRequest), cbStatus.Load())
	})

	t.Run("callback timeout fails cleanly", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:      "oauth",
			HangAuthorize: true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		_, err := Login(context.Background(), LoginOptions{
			Server:          "timeout-srv",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			NoBrowser:       true,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 60 * time.Millisecond,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")
	})

	t.Run("context cancel aborts callback wait", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:      "oauth",
			HangAuthorize: true,
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		ctx, cancel := context.WithCancel(context.Background())
		_, err := Login(ctx, LoginOptions{
			Server:   "cancel-srv",
			Endpoint: mock.Endpoint(),
			Store:    store,
			OpenBrowser: func(context.Context, string) error {
				cancel()
				return nil
			},
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("server returning 200 without auth challenge fails", func(t *testing.T) {
		t.Parallel()
		for _, sseOnly := range []bool{false, true} {
			name := "streamable-200"
			if sseOnly {
				name = "sse-200"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
					NoAuthChallenge: true,
					SSEOnly:         sseOnly,
				})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "open-srv",
					Endpoint:        mock.Endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.Server.Client(),
					CallbackTimeout: time.Second,
				})
				require.Error(t, err)
				assert.Contains(t, err.Error(), "did not require OAuth")
			})
		}
	})

	t.Run("plain 403 forbidden returns ErrForbidden", func(t *testing.T) {
		t.Parallel()
		for _, sseOnly := range []bool{false, true} {
			name := "streamable-403"
			if sseOnly {
				name = "sse-403"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
					PlainForbidden: true,
					SSEOnly:        sseOnly,
				})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "forbidden-srv",
					Endpoint:        mock.Endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.Server.Client(),
					CallbackTimeout: time.Second,
				})
				require.Error(t, err)
				assert.ErrorIs(t, err, ErrForbidden)
			})
		}
	})

	t.Run("store Put failure fails login", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		baseStore := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		store := &failingPutStore{Store: baseStore, putErr: errors.New("permission denied")}
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "unwritable",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "permission denied")
		_, _ = waitCB()
	})

	t.Run("server 500 and unreachable endpoint fail with clear errors", func(t *testing.T) {
		t.Parallel()
		for _, sseOnly := range []bool{false, true} {
			name := "streamable-500"
			if sseOnly {
				name = "sse-500"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
					ServerError: true,
					SSEOnly:     sseOnly,
				})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				_, err := Login(context.Background(), LoginOptions{
					Server:          "broken-srv",
					Endpoint:        mock.Endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.Server.Client(),
					CallbackTimeout: time.Second,
				})
				require.Error(t, err)
			})
		}

		t.Run("unreachable endpoint", func(t *testing.T) {
			t.Parallel()
			deadSrv := httptest.NewServer(http.NotFoundHandler())
			deadURL := deadSrv.URL + "/mcp"
			deadSrv.Close()

			store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
			_, err := Login(context.Background(), LoginOptions{
				Server:          "dead-srv",
				Endpoint:        deadURL,
				Store:           store,
				NoBrowser:       true,
				CallbackTimeout: time.Second,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "connect to")
		})
	})
}

func TestBrowserCommandForOS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		goos    string
		rawURL  string
		wantBin string
		wantErr bool
		redact  []string
	}{
		{name: "darwin https", goos: "darwin", rawURL: "https://auth.example.com/authorize", wantBin: "open"},
		{name: "darwin uppercase HTTPS", goos: "darwin", rawURL: "HTTPS://AUTH.EXAMPLE.COM/authorize?state=ok", wantBin: "open"},
		{name: "linux http loopback", goos: "linux", rawURL: "http://127.0.0.1:8080/authorize", wantBin: "xdg-open"},
		{name: "linux uppercase HTTP loopback", goos: "linux", rawURL: "HTTP://127.0.0.1:8080/authorize", wantBin: "xdg-open"},
		{name: "darwin http localhost", goos: "darwin", rawURL: "http://localhost:8080/authorize", wantBin: "open"},
		{name: "unsupported OS", goos: "windows", rawURL: "https://auth.example.com/authorize", wantErr: true},
		{
			name:    "disallowed file scheme",
			goos:    "darwin",
			rawURL:  "file:///etc/passwd?token=file-secret",
			wantErr: true,
			redact:  []string{"file-secret", "/etc/passwd"},
		},
		{
			name:    "disallowed javascript scheme",
			goos:    "linux",
			rawURL:  "javascript:alert(1)",
			wantErr: true,
			redact:  []string{"alert(1)"},
		},
		{
			name:    "disallowed ftp scheme",
			goos:    "darwin",
			rawURL:  "ftp://auth.example.com/authorize?token=ftp-secret",
			wantErr: true,
			redact:  []string{"ftp-secret"},
		},
		{
			name:    "plaintext non-loopback http",
			goos:    "darwin",
			rawURL:  "http://auth.example.com/authorize?token=plain-secret",
			wantErr: true,
			redact:  []string{"plain-secret"},
		},
		{
			name:    "embedded credentials redacted",
			goos:    "linux",
			rawURL:  "https://alice:browser-secret-pass@auth.example.com/authorize",
			wantErr: true,
			redact:  []string{"browser-secret-pass", "alice"},
		},
		{
			name:    "fragment redacted",
			goos:    "darwin",
			rawURL:  "https://auth.example.com/authorize#secret-frag",
			wantErr: true,
			redact:  []string{"secret-frag"},
		},
		{
			name:    "whitespace redacted",
			goos:    "linux",
			rawURL:  "https://auth.example.com/authorize bad-secret",
			wantErr: true,
			redact:  []string{"bad-secret"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bin, args, err := browserCommandForOS(tc.goos, tc.rawURL)
			if tc.wantErr {
				require.Error(t, err)
				for _, secret := range tc.redact {
					assert.NotContains(t, err.Error(), secret)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantBin, bin)
			assert.Equal(t, []string{tc.rawURL}, args)
		})
	}
}

type closeIdleTrackingRoundTripper struct {
	roundTrip      func(*http.Request) (*http.Response, error)
	closeIdleCalls atomic.Int32
}

func (rt *closeIdleTrackingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return rt.roundTrip(req)
}

func (rt *closeIdleTrackingRoundTripper) CloseIdleConnections() {
	rt.closeIdleCalls.Add(1)
}

func TestLoginClosesIdleConnections(t *testing.T) {
	t.Parallel()

	t.Run("defers CloseIdleConnections on cloned login client", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name      string
			roundTrip func(*http.Request) (*http.Response, error)
			wantErr   string
		}{
			{
				name: "unchallenged 200 closes idle connections",
				roundTrip: func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
					}, nil
				},
				wantErr: "did not require OAuth",
			},
			{
				name: "transport error closes idle connections",
				roundTrip: func(*http.Request) (*http.Response, error) {
					return nil, errors.New("synthetic dial failure")
				},
				wantErr: "synthetic dial failure",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				rt := &closeIdleTrackingRoundTripper{roundTrip: tc.roundTrip}
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:     "github",
					Endpoint:   "https://mcp.example.com/mcp",
					Store:      store,
					NoBrowser:  true,
					HTTPClient: &http.Client{Transport: rt},
				})
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				assert.Equal(t, int32(1), rt.closeIdleCalls.Load(), "Login must close idle connections on exit")
			})
		}
	})

	t.Run("cloneLoginHTTPClient clones *http.Transport without mutating caller", func(t *testing.T) {
		t.Parallel()
		baseTransport := &http.Transport{}
		callerClient := &http.Client{Transport: baseTransport, Timeout: 0}

		cloned := cloneLoginHTTPClient(callerClient)
		require.NotNil(t, cloned)
		assert.Zero(t, callerClient.Timeout)
		assert.Equal(t, defaultLoginHTTPTimeout, cloned.Timeout)
		assert.NotSame(t, baseTransport, cloned.Transport)
		cloned.CloseIdleConnections()
	})
}

func assertCallbackSecurityHeaders(t *testing.T, h http.Header) {
	t.Helper()
	assert.Equal(t, "no-store", h.Get("Cache-Control"))
	assert.Equal(t, "no-cache", h.Get("Pragma"))
	assert.Equal(t, "no-referrer", h.Get("Referrer-Policy"))
	assert.Equal(t, "nosniff", h.Get("X-Content-Type-Options"))
	assert.Equal(t, "default-src 'none'; style-src 'unsafe-inline'", h.Get("Content-Security-Policy"))
}

func TestCallbackServerHardening(t *testing.T) {
	t.Parallel()

	t.Run("rejects non-GET methods with 405 and Allow GET without aborting", func(t *testing.T) {
		t.Parallel()
		methods := []string{http.MethodPost, http.MethodHead, http.MethodOptions}
		for _, method := range methods {
			t.Run(method, func(t *testing.T) {
				t.Parallel()
				cb := &callbackServer{ch: make(chan callbackPayload, 1)}
				req := httptest.NewRequestWithContext(context.Background(), method, "/callback?code=abc&state=xyz", nil)
				rec := httptest.NewRecorder()

				cb.handleCallback(rec, req)

				assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
				assert.Equal(t, http.MethodGet, rec.Header().Get("Allow"))
				assertCallbackSecurityHeaders(t, rec.Header())
				if method == http.MethodHead {
					assert.Empty(t, rec.Body.String())
				}
				assert.Empty(t, cb.ch, "non-GET callback must not deliver to login waiter")
			})
		}
	})

	t.Run("rejects GET missing both code and error with 400 without aborting", func(t *testing.T) {
		t.Parallel()
		targets := []struct {
			name   string
			target string
		}{
			{name: "bare callback", target: "/callback"},
			{name: "state only without code or error", target: "/callback?state=stray"},
		}
		for _, tc := range targets {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cb := &callbackServer{ch: make(chan callbackPayload, 1)}
				req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, tc.target, nil)
				rec := httptest.NewRecorder()

				cb.handleCallback(rec, req)

				assert.Equal(t, http.StatusBadRequest, rec.Code)
				assertCallbackSecurityHeaders(t, rec.Header())
				assert.Empty(t, cb.ch, "callback missing code and error must not deliver to login waiter")
			})
		}
	})

	t.Run("stray non-GET and empty GET requests do not block subsequent valid callback", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{ch: make(chan callbackPayload, 1)}

		stray := []struct {
			method     string
			target     string
			wantStatus int
		}{
			{method: http.MethodPost, target: "/callback?code=wrong", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodHead, target: "/callback", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodOptions, target: "/callback", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodGet, target: "/callback", wantStatus: http.StatusBadRequest},
			{method: http.MethodGet, target: "/callback?state=prefetch", wantStatus: http.StatusBadRequest},
		}
		for _, tc := range stray {
			req := httptest.NewRequestWithContext(context.Background(), tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			cb.handleCallback(rec, req)
			assert.Equal(t, tc.wantStatus, rec.Code)
			assertCallbackSecurityHeaders(t, rec.Header())
		}

		validReq := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodGet,
			"/callback?code=real-code&state=real-state&iss=https://issuer.example",
			nil,
		)
		validRec := httptest.NewRecorder()
		cb.handleCallback(validRec, validReq)

		assert.Equal(t, http.StatusOK, validRec.Code)
		assertCallbackSecurityHeaders(t, validRec.Header())
		assert.Contains(t, validRec.Body.String(), "Authentication complete")

		res, err := cb.Wait(context.Background(), time.Second)
		require.NoError(t, err)
		assert.Equal(t, "real-code", res.Code)
		assert.Equal(t, "real-state", res.State)
		assert.Equal(t, "https://issuer.example", res.Iss)
	})

	t.Run("OAuth error callback delivers error with security headers and escaped HTML", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{ch: make(chan callbackPayload, 1)}
		req := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodGet,
			"/callback?error=access_denied&error_description=%3Cscript%3Ealert(1)%3C/script%3E",
			nil,
		)
		rec := httptest.NewRecorder()

		cb.handleCallback(rec, req)

		assert.Equal(t, http.StatusBadRequest, rec.Code)
		assertCallbackSecurityHeaders(t, rec.Header())
		assert.NotContains(t, rec.Body.String(), "<script>")
		assert.Contains(t, rec.Body.String(), "&lt;script&gt;")

		_, err := cb.Wait(context.Background(), time.Second)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "access_denied")
	})
}

func TestResolveLoginOptionsEndpointsAndTokenKey(t *testing.T) {
	t.Parallel()

	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

	t.Run("accepts case-insensitive HTTPS and loopback HTTP endpoints", func(t *testing.T) {
		t.Parallel()
		endpoints := []string{
			"https://mcp.example.com/mcp",
			"HTTPS://MCP.EXAMPLE.COM:8443/mcp",
			"http://127.0.0.1:8080/mcp",
			"HTTP://127.0.0.1:8080/mcp",
			"http://localhost:8080/mcp",
			"http://[::1]:8080/mcp",
		}
		for _, ep := range endpoints {
			t.Run(ep, func(t *testing.T) {
				t.Parallel()
				resolved, err := resolveLoginOptions(LoginOptions{
					Server:   "srv",
					Endpoint: ep,
					Store:    store,
				})
				require.NoError(t, err)
				assert.Equal(t, ep, resolved.endpoint)
				assert.Equal(t, "srv", resolved.server)
				assert.Equal(t, "srv", resolved.tokenKey)
			})
		}
	})

	t.Run("defaults blank TokenKey to Server and preserves distinct TokenKey", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			server       string
			tokenKey     string
			wantServer   string
			wantTokenKey string
		}{
			{name: "empty defaults to Server", server: "linear", tokenKey: "", wantServer: "linear", wantTokenKey: "linear"},
			{name: "whitespace defaults to Server", server: "linear", tokenKey: "   ", wantServer: "linear", wantTokenKey: "linear"},
			{name: "distinct TokenKey preserved", server: "linear", tokenKey: "repo:/work/app::linear", wantServer: "linear", wantTokenKey: "repo:/work/app::linear"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				resolved, err := resolveLoginOptions(LoginOptions{
					Server:   tc.server,
					TokenKey: tc.tokenKey,
					Endpoint: "https://mcp.linear.app/mcp",
					Store:    store,
				})
				require.NoError(t, err)
				assert.Equal(t, tc.wantServer, resolved.server)
				assert.Equal(t, tc.wantTokenKey, resolved.tokenKey)
			})
		}
	})
}

func TestLoginTokenKeySeparation(t *testing.T) {
	t.Parallel()

	const (
		displayServer = "linear"
		tokenKey      = "repo:/Users/dev/project::linear"
		endpoint      = "https://mcp.linear.app/mcp"
	)

	t.Run("persists under TokenKey while prompt, result, and errors display Server", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		var promptBuf bytes.Buffer

		resolved, err := resolveLoginOptions(LoginOptions{
			Server:    displayServer,
			TokenKey:  tokenKey,
			Endpoint:  endpoint,
			Store:     store,
			NoBrowser: true,
			PromptOut: &promptBuf,
		})
		require.NoError(t, err)

		cb := &callbackServer{ch: make(chan callbackPayload, 1)}
		cb.deliver(callbackPayload{code: "auth-code-1", state: "state-1"})
		state := &loginState{}

		authRes, err := fetchAuthorizationCode(
			context.Background(),
			resolved,
			cb,
			state,
			&mcpauth.AuthorizationArgs{URL: "https://auth.linear.app/authorize?resource=" + endpoint},
		)
		require.NoError(t, err)
		assert.Equal(t, "auth-code-1", authRes.Code)
		assert.Contains(t, promptBuf.String(), displayServer)
		assert.NotContains(t, promptBuf.String(), tokenKey)

		oauthCfg := &oauth2.Config{
			ClientID: "cid-1",
			Endpoint: oauth2.Endpoint{
				AuthURL:  "https://auth.linear.app/authorize",
				TokenURL: "https://auth.linear.app/token",
			},
			Scopes: []string{"mcp:read"},
		}
		expiredNoRefresh := &oauth2.Token{
			AccessToken: "tok-access",
			TokenType:   "Bearer",
			Expiry:      time.Now().UTC().Add(-time.Minute),
		}
		ts, err := persistLoginToken(resolved, state, oauthCfg, expiredNoRefresh)
		require.NoError(t, err)

		// Stored under tokenKey, NOT displayServer.
		stored, err := store.Get(tokenKey)
		require.NoError(t, err)
		assert.Equal(t, tokenKey, stored.Server)
		assert.Equal(t, "tok-access", stored.Token.AccessToken)
		_, err = store.Get(displayServer)
		require.ErrorIs(t, err, ErrTokenNotFound)

		// LoginResult displays Server, NOT TokenKey.
		saved := state.savedRecord()
		require.NotNil(t, saved)
		loginRes := loginResultFromRecord(resolved.server, saved)
		assert.Equal(t, displayServer, loginRes.Server)

		// TokenSource errors display Server, NOT TokenKey.
		_, err = ts.Token()
		require.ErrorIs(t, err, ErrAuthRequired)
		var authErr *AuthRequiredError
		require.ErrorAs(t, err, &authErr)
		assert.Equal(t, displayServer, authErr.Server)
		assert.Equal(t, "run `hub login linear`", authErr.Hint)
		assert.NotContains(t, err.Error(), tokenKey)
	})

	t.Run("Login 403 error displays Server and omits TokenKey", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		client := &http.Client{
			Transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("forbidden")),
				}, nil
			}),
		}

		_, err := Login(context.Background(), LoginOptions{
			Server:     displayServer,
			TokenKey:   tokenKey,
			Endpoint:   endpoint,
			Store:      store,
			NoBrowser:  true,
			HTTPClient: client,
		})
		require.ErrorIs(t, err, ErrForbidden)
		assert.Contains(t, err.Error(), displayServer)
		assert.NotContains(t, err.Error(), tokenKey)
	})
}

func TestLoginWithSeparateTokenKey(t *testing.T) {
	t.Parallel()

	const (
		displayServer = "linear"
		tokenKey      = "repo:/tmp/worktree::linear"
	)

	mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	var promptBuf bytes.Buffer
	opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

	res, err := Login(context.Background(), LoginOptions{
		Server:          displayServer,
		TokenKey:        tokenKey,
		Endpoint:        mock.Endpoint(),
		Store:           store,
		OpenBrowser:     opener,
		PromptOut:       &promptBuf,
		HTTPClient:      mock.Server.Client(),
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	cbStatus, _ := waitCB()
	assert.Equal(t, http.StatusOK, cbStatus)

	assert.Equal(t, displayServer, res.Server)
	assert.Contains(t, promptBuf.String(), displayServer)
	assert.NotContains(t, promptBuf.String(), tokenKey)

	rec, err := store.Get(tokenKey)
	require.NoError(t, err)
	assert.Equal(t, tokenKey, rec.Server)

	_, err = store.Get(displayServer)
	assert.ErrorIs(t, err, ErrTokenNotFound)
}
