package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// dcrHookClient wraps base to invoke onRegister synchronously during POST /register
// before the OAuth flow receives an authorization URL and sets expected state.
func dcrHookClient(base *http.Client, onRegister func(redirectURI string)) *http.Client {
	cp := *base
	baseRT := base.Transport
	if baseRT == nil {
		baseRT = http.DefaultTransport
	}
	cp.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost && req.URL.Path == "/register" && req.Body != nil {
			bodyBytes, readErr := io.ReadAll(req.Body)
			if readErr == nil {
				_ = req.Body.Close()
				req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
				var reg struct {
					RedirectURIs []string `json:"redirect_uris"`
				}
				if json.Unmarshal(bodyBytes, &reg) == nil && len(reg.RedirectURIs) > 0 {
					onRegister(reg.RedirectURIs[0])
				}
			}
		}
		return baseRT.RoundTrip(req)
	})
	return &cp
}

// prmResourceClient wraps base to rewrite the "resource" field of PRM metadata
// responses so query-bearing MCP endpoints match the protected resource URI.
func prmResourceClient(base *http.Client, resource string) *http.Client {
	cp := *base
	baseRT := base.Transport
	if baseRT == nil {
		baseRT = http.DefaultTransport
	}
	cp.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := baseRT.RoundTrip(req)
		if err != nil || !strings.HasPrefix(req.URL.Path, "/.well-known/oauth-protected-resource") || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		bodyBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		var doc map[string]any
		if json.Unmarshal(bodyBytes, &doc) == nil {
			doc["resource"] = resource
			if rewritten, marshalErr := json.Marshal(doc); marshalErr == nil {
				bodyBytes = rewritten
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		resp.ContentLength = int64(len(bodyBytes))
		resp.Header.Del("Content-Length")
		return resp, nil
	})
	return &cp
}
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
	testutil.AssertMode(t, 0o600, info)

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

		// The login ends once the callback has been answered, however long
		// that takes: a short CallbackTimeout could close it first.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var (
			cbStatus int
			cbBody   string
		)
		answered := make(chan struct{})
		_, err := Login(ctx, LoginOptions{
			Server:   "bad-state",
			Endpoint: mock.Endpoint(),
			Store:    store,
			OpenBrowser: func(openCtx context.Context, rawURL string) error {
				openErr := opener(openCtx, rawURL)
				go func() {
					defer close(answered)
					cbStatus, cbBody = waitCB()
					cancel()
				}()
				return openErr
			},
			HTTPClient: mock.Server.Client(),
		})
		require.ErrorIs(t, err, context.Canceled, "a wrong state must leave the login waiting")

		<-answered
		assert.Equal(t, http.StatusBadRequest, cbStatus)
		assert.Contains(t, cbBody, "invalid or missing OAuth state parameter")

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
		// wantArgs defaults to the URL alone.
		wantArgs []string
		wantErr  bool
		redact   []string
	}{
		{name: "darwin https", goos: "darwin", rawURL: "https://auth.example.com/authorize", wantBin: "open"},
		{name: "darwin uppercase HTTPS", goos: "darwin", rawURL: "HTTPS://AUTH.EXAMPLE.COM/authorize?state=ok", wantBin: "open"},
		{name: "linux http loopback", goos: "linux", rawURL: "http://127.0.0.1:8080/authorize", wantBin: "xdg-open"},
		{name: "linux uppercase HTTP loopback", goos: "linux", rawURL: "HTTP://127.0.0.1:8080/authorize", wantBin: "xdg-open"},
		{name: "darwin http localhost", goos: "darwin", rawURL: "http://localhost:8080/authorize", wantBin: "open"},
		{name: "unsupported OS", goos: "plan9", rawURL: "https://auth.example.com/authorize", wantErr: true},
		{name: "windows never goes through a shell", goos: "windows", rawURL: "https://auth.example.com/authorize?a=1&b=2", wantBin: "rundll32", wantArgs: []string{"url.dll,FileProtocolHandler", "https://auth.example.com/authorize?a=1&b=2"}},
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
			wantArgs := tc.wantArgs
			if wantArgs == nil {
				wantArgs = []string{tc.rawURL}
			}
			assert.Equal(t, wantArgs, args)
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

	t.Run("cloneLoginHTTPClient isolates nil, zero-value, typed-nil, and caller transports", func(t *testing.T) {
		t.Parallel()
		baseTransport := &http.Transport{}
		tests := []struct {
			name        string
			base        *http.Client
			wantTimeout time.Duration
			wantNotSame http.RoundTripper
		}{
			{
				name:        "nil client clones http.DefaultTransport",
				base:        nil,
				wantTimeout: defaultLoginHTTPTimeout,
			},
			{
				name:        "zero-value client clones http.DefaultTransport and sets default timeout",
				base:        &http.Client{},
				wantTimeout: defaultLoginHTTPTimeout,
			},
			{
				name:        "client with nil transport preserves explicit positive timeout",
				base:        &http.Client{Timeout: 5 * time.Second},
				wantTimeout: 5 * time.Second,
			},
			{
				name:        "client with typed-nil *http.Transport clones http.DefaultTransport",
				base:        &http.Client{Transport: (*http.Transport)(nil)},
				wantTimeout: defaultLoginHTTPTimeout,
			},
			{
				name:        "client with *http.Transport clones caller transport without mutating caller",
				base:        &http.Client{Transport: baseTransport, Timeout: 0},
				wantTimeout: defaultLoginHTTPTimeout,
				wantNotSame: baseTransport,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cloned := cloneLoginHTTPClient(tc.base)
				require.NotNil(t, cloned)
				assert.Equal(t, tc.wantTimeout, cloned.Timeout)

				tr, ok := cloned.Transport.(*http.Transport)
				require.True(t, ok, "cloned transport must be a concrete *http.Transport")
				require.NotNil(t, tr)
				assert.NotSame(t, http.DefaultTransport, cloned.Transport)
				if tc.wantNotSame != nil {
					assert.NotSame(t, tc.wantNotSame, cloned.Transport)
				}
				if tc.base != nil && tc.wantTimeout == defaultLoginHTTPTimeout {
					assert.Zero(t, tc.base.Timeout)
				}
				cloned.CloseIdleConnections()
			})
		}
	})
}

func TestProbeSSELoginBodyDrain(t *testing.T) {
	t.Parallel()

	const payload = "upstream SSE probe error payload"
	endpoint := "https://mcp.example.com/mcp"

	tests := []struct {
		name           string
		statusCode     int
		wwwAuth        string
		wantErrContain string
		wantSentinel   error
		wantDrained    bool
	}{
		{
			name:           "401 with malformed WWW-Authenticate drains and closes body",
			statusCode:     http.StatusUnauthorized,
			wwwAuth:        `"unterminated`,
			wantErrContain: "WWW-Authenticate",
			wantDrained:    true,
		},
		{
			name:           "401 with PRM discovery failure drains and closes body",
			statusCode:     http.StatusUnauthorized,
			wwwAuth:        `Bearer resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp"`,
			wantErrContain: "synthetic PRM failure",
			wantDrained:    true,
		},
		{
			name:           "403 insufficient_scope with PRM discovery failure drains and closes body",
			statusCode:     http.StatusForbidden,
			wwwAuth:        `Bearer error="insufficient_scope", resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp"`,
			wantErrContain: "synthetic PRM failure",
			wantDrained:    true,
		},
		{
			name:           "403 plain forbidden drains and closes body",
			statusCode:     http.StatusForbidden,
			wantErrContain: "403 Forbidden",
			wantSentinel:   ErrForbidden,
			wantDrained:    true,
		},
		{
			name:           "200 OK closes SSE stream without draining",
			statusCode:     http.StatusOK,
			wantErrContain: "did not require OAuth",
			wantDrained:    false,
		},
		{
			name:           "500 server error drains and closes body",
			statusCode:     http.StatusInternalServerError,
			wantErrContain: "HTTP 500",
			wantDrained:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := testutil.NewTrackingReadCloser(payload)
			var probeHits atomic.Int32

			client := &http.Client{
				Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					if probeHits.Add(1) == 1 {
						header := make(http.Header)
						if tc.wwwAuth != "" {
							header.Set("WWW-Authenticate", tc.wwwAuth)
						}
						return &http.Response{
							StatusCode: tc.statusCode,
							Header:     header,
							Body:       body,
							Request:    req,
						}, nil
					}
					return nil, errors.New("synthetic PRM failure")
				}),
			}

			store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
			resolved, err := resolveLoginOptions(LoginOptions{
				Server:     "sse-srv",
				Endpoint:   endpoint,
				Store:      store,
				NoBrowser:  true,
				HTTPClient: client,
			})
			require.NoError(t, err)

			cb := &callbackServer{redirectURL: "http://127.0.0.1:43210/callback"}
			state := &loginState{}
			acHandler, err := buildAuthorizationCodeHandler(resolved, cb, state)
			require.NoError(t, err)

			_, err = probeSSELogin(context.Background(), resolved, acHandler, state)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErrContain)
			if tc.wantSentinel != nil {
				require.ErrorIs(t, err, tc.wantSentinel)
			}
			assert.True(t, body.Closed(), "probeSSELogin must close resp.Body on every branch")
			if tc.wantDrained {
				assert.Equal(t, int64(len(payload)), body.BytesRead(), "probeSSELogin must drain non-200 error response bodies")
			} else {
				assert.Zero(t, body.BytesRead(), "probeSSELogin must NOT drain HTTP 200 SSE streams")
			}
		})
	}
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
				cb := &callbackServer{
					listenPort:    "8080",
					expectedState: "xyz",
					ch:            make(chan callbackPayload, 1),
				}
				req := httptest.NewRequestWithContext(context.Background(), method, "http://127.0.0.1:8080/callback?code=abc&state=xyz", nil)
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
			{name: "bare callback", target: "http://127.0.0.1:8080/callback"},
			{name: "wrong state without code or error", target: "http://127.0.0.1:8080/callback?state=stray"},
			{name: "valid state without code or error", target: "http://127.0.0.1:8080/callback?state=real-state"},
		}
		for _, tc := range targets {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cb := &callbackServer{
					listenPort:    "8080",
					expectedState: "real-state",
					ch:            make(chan callbackPayload, 1),
				}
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
		cb := &callbackServer{
			listenPort:    "8080",
			expectedState: "real-state",
			ch:            make(chan callbackPayload, 1),
		}

		stray := []struct {
			method     string
			target     string
			wantStatus int
		}{
			{method: http.MethodPost, target: "http://127.0.0.1:8080/callback?code=wrong&state=real-state", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodHead, target: "http://127.0.0.1:8080/callback", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodOptions, target: "http://127.0.0.1:8080/callback", wantStatus: http.StatusMethodNotAllowed},
			{method: http.MethodGet, target: "http://127.0.0.1:8080/callback", wantStatus: http.StatusBadRequest},
			{method: http.MethodGet, target: "http://127.0.0.1:8080/callback?state=prefetch", wantStatus: http.StatusBadRequest},
			{method: http.MethodGet, target: "http://127.0.0.1:8080/callback?state=real-state", wantStatus: http.StatusBadRequest},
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
			"http://127.0.0.1:8080/callback?code=real-code&state=real-state&iss=https://issuer.example",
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
		cb := &callbackServer{
			listenPort:    "8080",
			expectedState: "real-state",
			ch:            make(chan callbackPayload, 1),
		}
		req := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodGet,
			"http://127.0.0.1:8080/callback?state=real-state&error=access_denied&error_description=%3Cscript%3Ealert(1)%3C/script%3E",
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

	t.Run("defaults blank TokenKey and DisplayServer to Server and preserves distinct values", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name              string
			server            string
			tokenKey          string
			displayServer     string
			wantServer        string
			wantTokenKey      string
			wantDisplayServer string
		}{
			{
				name:              "empty defaults to Server",
				server:            "linear",
				wantServer:        "linear",
				wantTokenKey:      "linear",
				wantDisplayServer: "linear",
			},
			{
				name:              "whitespace defaults to Server",
				server:            "linear",
				tokenKey:          "   ",
				displayServer:     "   ",
				wantServer:        "linear",
				wantTokenKey:      "linear",
				wantDisplayServer: "linear",
			},
			{
				name:              "distinct TokenKey preserved",
				server:            "linear",
				tokenKey:          "repo:/work/app::linear",
				wantServer:        "linear",
				wantTokenKey:      "repo:/work/app::linear",
				wantDisplayServer: "linear",
			},
			{
				name:              "distinct DisplayServer preserved",
				server:            "repo:deadbeef:linear",
				displayServer:     "linear",
				wantServer:        "repo:deadbeef:linear",
				wantTokenKey:      "repo:deadbeef:linear",
				wantDisplayServer: "linear",
			},
			{
				name:              "distinct TokenKey and DisplayServer preserved together",
				server:            "linear",
				tokenKey:          "repo:/work/app::linear",
				displayServer:     "Linear Workspace",
				wantServer:        "linear",
				wantTokenKey:      "repo:/work/app::linear",
				wantDisplayServer: "Linear Workspace",
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				resolved, err := resolveLoginOptions(LoginOptions{
					Server:        tc.server,
					TokenKey:      tc.tokenKey,
					DisplayServer: tc.displayServer,
					Endpoint:      "https://mcp.linear.app/mcp",
					Store:         store,
				})
				require.NoError(t, err)
				assert.Equal(t, tc.wantServer, resolved.server)
				assert.Equal(t, tc.wantTokenKey, resolved.tokenKey)
				assert.Equal(t, tc.wantDisplayServer, resolved.displayServer)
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
			&mcpauth.AuthorizationArgs{URL: "https://auth.linear.app/authorize?state=state-1&resource=" + endpoint},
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

func TestLoginDisplayServerPromptErrorsAndStorageKey(t *testing.T) {
	t.Parallel()

	t.Run("uses DisplayServer in prompt while storing under Server key", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		var promptBuf bytes.Buffer
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "repo:deadbeef:linear",
			DisplayServer:   "linear",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			PromptOut:       &promptBuf,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		require.NotNil(t, res)

		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)

		assert.Contains(t, promptBuf.String(), `"linear"`)
		assert.NotContains(t, promptBuf.String(), "repo:deadbeef:linear")
		assert.Equal(t, "repo:deadbeef:linear", res.Server)

		wantAccess, _ := mock.Tokens()
		require.NotEmpty(t, wantAccess)

		rec, err := store.Get("repo:deadbeef:linear")
		require.NoError(t, err)
		assert.Equal(t, wantAccess, rec.Token.AccessToken)
		_, err = store.Get("linear")
		assert.ErrorIs(t, err, ErrTokenNotFound)
	})

	t.Run("uses DisplayServer in error messages across streamable and SSE paths", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name string
			cfg  testutil.MockOAuthMCPConfig
		}{
			{name: "streamable 403", cfg: testutil.MockOAuthMCPConfig{PlainForbidden: true}},
			{name: "sse 403", cfg: testutil.MockOAuthMCPConfig{PlainForbidden: true, SSEOnly: true}},
			{name: "streamable 200", cfg: testutil.MockOAuthMCPConfig{NoAuthChallenge: true}},
			{name: "sse 200", cfg: testutil.MockOAuthMCPConfig{NoAuthChallenge: true, SSEOnly: true}},
			{name: "sse 500", cfg: testutil.MockOAuthMCPConfig{ServerError: true, SSEOnly: true}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				mock := testutil.NewMockOAuthMCPServer(t, tc.cfg)
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "repo:deadbeef:linear",
					DisplayServer:   "linear",
					Endpoint:        mock.Endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.Server.Client(),
					CallbackTimeout: time.Second,
				})
				require.Error(t, err)
				assert.Contains(t, err.Error(), `"linear"`)
				assert.NotContains(t, err.Error(), "repo:deadbeef:linear")
			})
		}
	})
}

func TestLoginCallbackHardeningStrayProbesDoNotAbortLogin(t *testing.T) {
	t.Parallel()

	mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	client := mock.Server.Client()

	type probeOutcome struct {
		name   string
		status int
		allow  string
		body   string
	}
	var (
		mu       sync.Mutex
		outcomes []probeOutcome
		validCB  probeOutcome
	)
	done := make(chan struct{})

	opener := func(_ context.Context, rawURL string) error {
		go func() {
			defer close(done)
			authURL, err := url.Parse(rawURL)
			if err != nil {
				return
			}
			redirectURI := authURL.Query().Get("redirect_uri")
			validState := authURL.Query().Get("state")
			cbURL, err := url.Parse(redirectURI)
			if err != nil {
				return
			}
			listenPort := cbURL.Port()

			sendProbe := func(name, method, targetURL, hostOverride string) probeOutcome {
				reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				req, reqErr := http.NewRequestWithContext(reqCtx, method, targetURL, nil)
				if reqErr != nil {
					return probeOutcome{name: name}
				}
				if hostOverride != "" {
					req.Host = hostOverride
				}
				resp, doErr := client.Do(req)
				if doErr != nil {
					return probeOutcome{name: name}
				}
				data, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				return probeOutcome{
					name:   name,
					status: resp.StatusCode,
					allow:  resp.Header.Get("Allow"),
					body:   string(data),
				}
			}

			probes := []probeOutcome{
				sendProbe("POST rejected", http.MethodPost, redirectURI+"?state="+url.QueryEscape(validState)+"&code=forged", ""),
				sendProbe("non-loopback host without port", http.MethodGet, redirectURI+"?state="+url.QueryEscape(validState)+"&code=forged", "evil.example.com"),
				sendProbe("non-loopback host with port", http.MethodGet, redirectURI+"?state="+url.QueryEscape(validState)+"&code=forged", "evil.example.com:"+listenPort),
				sendProbe("wrong state", http.MethodGet, redirectURI+"?state=wrong-state&code=forged", ""),
				sendProbe("missing state with error", http.MethodGet, redirectURI+"?error=access_denied&error_description=spoofed", ""),
			}
			valid := sendProbe("valid authorize flow", http.MethodGet, rawURL, "")

			mu.Lock()
			outcomes = probes
			validCB = valid
			mu.Unlock()
		}()
		return nil
	}

	res, err := Login(context.Background(), LoginOptions{
		Server:          "hardened",
		Endpoint:        mock.Endpoint(),
		Store:           store,
		OpenBrowser:     opener,
		HTTPClient:      client,
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.NotNil(t, res)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for callback probes")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, outcomes, 5)
	assert.Equal(t, http.StatusMethodNotAllowed, outcomes[0].status)
	assert.Equal(t, http.MethodGet, outcomes[0].allow)
	assert.Equal(t, http.StatusBadRequest, outcomes[1].status)
	assert.Equal(t, http.StatusBadRequest, outcomes[2].status)
	assert.Equal(t, http.StatusBadRequest, outcomes[3].status)
	assert.Contains(t, outcomes[3].body, "invalid or missing OAuth state parameter")
	assert.Equal(t, http.StatusBadRequest, outcomes[4].status)
	assert.Contains(t, outcomes[4].body, "invalid or missing OAuth state parameter")
	assert.Equal(t, http.StatusOK, validCB.status)

	wantAccess, _ := mock.Tokens()
	require.NotEmpty(t, wantAccess)

	rec, getErr := store.Get("hardened")
	require.NoError(t, getErr)
	assert.Equal(t, wantAccess, rec.Token.AccessToken)
}

func TestLoginCallbackErrorSanitizesControlChars(t *testing.T) {
	t.Parallel()

	t.Run("strips ANSI escapes and CRLF from error_description", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:          "oauth",
			CallbackError:     "access_denied",
			CallbackErrorDesc: "\x1b[31mANSI\x1b[0m\r\nforged",
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "ansi-err",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "access_denied")
		assert.Contains(t, err.Error(), "[31mANSI[0m forged")
		for _, r := range err.Error() {
			assert.Falsef(t, r < 0x20 || r == 0x7f, "unexpected control rune %U in error %q", r, err.Error())
		}

		cbStatus, cbBody := waitCB()
		assert.Equal(t, http.StatusBadRequest, cbStatus)
		assert.NotContains(t, cbBody, "\x1b")
		assert.NotContains(t, cbBody, "\r")
	})

	t.Run("control-only error falls back to unknown_error", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{
			listenPort:    "8080",
			expectedState: "valid-state",
			ch:            make(chan callbackPayload, 1),
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://localhost:8080/callback?state=valid-state&error=%1b%00", nil)
		rec := httptest.NewRecorder()
		cb.handleCallback(rec, req)

		assert.Equal(t, http.StatusBadRequest, rec.Code)
		payload := <-cb.ch
		require.Error(t, payload.err)
		assert.Contains(t, payload.err.Error(), `"unknown_error"`)
	})

	t.Run("accepts localhost callback host with matching port", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{
			listenPort:    "8080",
			expectedState: "s-123",
			ch:            make(chan callbackPayload, 1),
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://LOCALHOST:8080/callback?state=s-123&code=ok-code&iss=https://as.example", nil)
		rec := httptest.NewRecorder()
		cb.handleCallback(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		payload := <-cb.ch
		require.NoError(t, payload.err)
		assert.Equal(t, "ok-code", payload.code)
		assert.Equal(t, "s-123", payload.state)
		assert.Equal(t, "https://as.example", payload.iss)
	})

	t.Run("matchesExpectedState fails closed when unset and validates when set", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{}
		assert.False(t, cb.matchesExpectedState(""))
		assert.False(t, cb.matchesExpectedState("any-state"))

		cb.SetExpectedState("expected-secret-state")
		assert.True(t, cb.matchesExpectedState("expected-secret-state"))
		assert.False(t, cb.matchesExpectedState(""))
		assert.False(t, cb.matchesExpectedState("wrong-state"))
	})

	t.Run("callback before SetExpectedState returns 400 without consuming once", func(t *testing.T) {
		t.Parallel()
		cb := &callbackServer{
			listenPort: "8080",
			ch:         make(chan callbackPayload, 1),
		}

		for _, target := range []string{
			"http://127.0.0.1:8080/callback?code=early-hijack&state=guess",
			"http://127.0.0.1:8080/callback?error=access_denied",
		} {
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
			rec := httptest.NewRecorder()
			cb.handleCallback(rec, req)
			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Contains(t, rec.Body.String(), "invalid or missing OAuth state parameter")
		}
		assert.Empty(t, cb.ch, "pre-state callbacks must not deliver or consume sync.Once")

		cb.SetExpectedState("real-state")
		validReq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "http://127.0.0.1:8080/callback?state=real-state&code=real-code", nil)
		validRec := httptest.NewRecorder()
		cb.handleCallback(validRec, validReq)
		assert.Equal(t, http.StatusOK, validRec.Code)

		payload := <-cb.ch
		require.NoError(t, payload.err)
		assert.Equal(t, "real-code", payload.code)
		assert.Equal(t, "real-state", payload.state)
	})

	t.Run("GET /callback during DCR before SetExpectedState does not abort Login", func(t *testing.T) {
		t.Parallel()
		var (
			mu            sync.Mutex
			earlyStatuses []int
			earlyBodies   []string
		)
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		loginClient := dcrHookClient(mock.Server.Client(), func(redirectURI string) {
			probeClient := &http.Client{Timeout: 5 * time.Second}
			for _, query := range []string{
				"?error=access_denied&error_description=early-abort",
				"?code=hijacked&state=guess",
			} {
				reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, redirectURI+query, nil)
				if reqErr != nil {
					cancel()
					continue
				}
				resp, doErr := probeClient.Do(req)
				cancel()
				if doErr != nil {
					continue
				}
				data, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()

				mu.Lock()
				earlyStatuses = append(earlyStatuses, resp.StatusCode)
				earlyBodies = append(earlyBodies, string(data))
				mu.Unlock()
			}
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "pre-state-probe",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      loginClient,
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		require.NotNil(t, res)

		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, earlyStatuses, 2)
		assert.Equal(t, http.StatusBadRequest, earlyStatuses[0])
		assert.Contains(t, earlyBodies[0], "invalid or missing OAuth state parameter")
		assert.Equal(t, http.StatusBadRequest, earlyStatuses[1])
		assert.Contains(t, earlyBodies[1], "invalid or missing OAuth state parameter")

		wantAccess, _ := mock.Tokens()
		require.NotEmpty(t, wantAccess)

		rec, getErr := store.Get("pre-state-probe")
		require.NoError(t, getErr)
		assert.Equal(t, wantAccess, rec.Token.AccessToken)
	})

	t.Run("fetchAuthorizationCode rejects missing state or invalid auth URL", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name        string
			args        *mcpauth.AuthorizationArgs
			wantContain string
		}{
			{name: "nil args", args: nil, wantContain: "missing URL"},
			{name: "unparseable URL", args: &mcpauth.AuthorizationArgs{URL: "https://user:secret@[::1:bad"}, wantContain: "[redacted-invalid-url]"},
			{name: "missing state query param", args: &mcpauth.AuthorizationArgs{URL: "https://as.example.com/authorize?client_id=abc"}, wantContain: "missing required state"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var promptBuf bytes.Buffer
				var openerCalled atomic.Bool
				opts := &resolvedLoginOpts{
					displayServer: "srv",
					promptOut:     &promptBuf,
					openBrowser: func(context.Context, string) error {
						openerCalled.Store(true)
						return nil
					},
					callbackTimeout: time.Second,
				}
				cb := &callbackServer{ch: make(chan callbackPayload, 1)}
				_, err := fetchAuthorizationCode(context.Background(), opts, cb, &loginState{}, tc.args)
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantContain)
				assert.NotContains(t, err.Error(), "secret")
				assert.Empty(t, promptBuf.String())
				assert.False(t, openerCalled.Load())
			})
		}
	})
}

func TestIsValidCallbackHost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		hostHeader string
		listenPort string
		want       bool
	}{
		{name: "loopback IPv4 with matching port", hostHeader: "127.0.0.1:43210", listenPort: "43210", want: true},
		{name: "localhost with matching port", hostHeader: "localhost:43210", listenPort: "43210", want: true},
		{name: "uppercase localhost with matching port", hostHeader: "LOCALHOST:43210", listenPort: "43210", want: true},
		{name: "wrong port", hostHeader: "127.0.0.1:9999", listenPort: "43210", want: false},
		{name: "missing port", hostHeader: "127.0.0.1", listenPort: "43210", want: false},
		{name: "external domain", hostHeader: "evil.example.com:43210", listenPort: "43210", want: false},
		{name: "subdomain suffix spoof", hostHeader: "localhost.evil.com:43210", listenPort: "43210", want: false},
		{name: "IPv6 loopback rejected", hostHeader: "[::1]:43210", listenPort: "43210", want: false},
		{name: "empty host header", hostHeader: "", listenPort: "43210", want: false},
		{name: "empty listen port", hostHeader: "127.0.0.1:43210", listenPort: "", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isValidCallbackHost(tc.hostHeader, tc.listenPort))
		})
	}
}

func TestSanitizeCallbackText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		raw      string
		maxBytes int
		want     string
	}{
		{name: "empty input", raw: "", maxBytes: 64, want: ""},
		{name: "zero maxBytes", raw: "abc", maxBytes: 0, want: ""},
		{name: "only control and whitespace", raw: " \t\r\n\x1b\x00\x7f ", maxBytes: 64, want: ""},
		{name: "ANSI escape and CRLF collapsed", raw: "\x1b[31mANSI\x1b[0m\r\nforged", maxBytes: 256, want: "[31mANSI[0m forged"},
		{name: "C0 DEL and C1 controls stripped", raw: "a\x00b\x07c\x7fd\u009be", maxBytes: 64, want: "abcde"},
		{name: "leading trailing and repeated whitespace collapsed", raw: "  foo\t\tbar\n\n  baz  ", maxBytes: 64, want: "foo bar baz"},
		{name: "ASCII byte truncation", raw: "abcdef", maxBytes: 4, want: "abcd"},
		{name: "UTF-8 safe truncation avoids splitting multibyte rune", raw: "abé", maxBytes: 3, want: "ab"},
		{name: "UTF-8 safe truncation avoids trailing space before excluded rune", raw: "ab é", maxBytes: 3, want: "ab"},
		{name: "UTF-8 safe truncation keeps space when next rune fits", raw: "ab c", maxBytes: 4, want: "ab c"},
		{name: "CJK truncation stays valid UTF-8", raw: "日本語テスト", maxBytes: 7, want: "日本"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeCallbackText(tc.raw, tc.maxBytes)
			assert.Equal(t, tc.want, got)
			assert.LessOrEqual(t, len(got), max(tc.maxBytes, 0))
			assert.True(t, utf8.ValidString(got))
		})
	}
}

func TestRedactEndpointURLAndLoginErrorRedaction(t *testing.T) {
	t.Parallel()

	t.Run("redactEndpointURL table cases", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name string
			raw  string
			want string
		}{
			{name: "blank", raw: "   ", want: ""},
			{name: "clean https", raw: "https://api.example.com:8443/mcp", want: "https://api.example.com:8443/mcp"},
			{name: "loopback http", raw: "http://127.0.0.1:8080/mcp", want: "http://127.0.0.1:8080/mcp"},
			{name: "IPv6 http", raw: "http://[::1]:9000/sse", want: "http://[::1]:9000/sse"},
			{name: "leading whitespace with userinfo", raw: "  https://user:secret@example.com/mcp", want: "https://example.com/mcp"},
			{name: "strips userinfo query and fragment", raw: "https://user:pass@api.example.com/mcp?token=secret123&a=1#frag", want: "https://api.example.com/mcp"},
			{name: "strips bare question mark", raw: "https://api.example.com/mcp?", want: "https://api.example.com/mcp"},
			{name: "schemeless opaque with credentials", raw: "user:secret@example.com/mcp", want: "[redacted-invalid-url]"},
			{name: "https opaque without slashes", raw: "https:user:secret@example.com/mcp", want: "[redacted-invalid-url]"},
			{name: "non-http ftp scheme with credentials", raw: "ftp://user:secret@example.com/mcp", want: "[redacted-invalid-url]"},
			{name: "hostless http url with query", raw: "http://?token=secret123", want: "[redacted-invalid-url]"},
			{name: "malformed URL with credentials", raw: "https://user:supersecret@[::1:bad?token=secret123", want: "[redacted-invalid-url]"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got := redactEndpointURL(tc.raw)
				assert.Equal(t, tc.want, got)
				assert.NotContains(t, got, "secret")
				assert.NotContains(t, got, "secret123")
				assert.NotContains(t, got, "supersecret")
			})
		}
	})

	t.Run("redactErrorURLs preserves unwrap and strips secrets", func(t *testing.T) {
		t.Parallel()
		sentinel := errors.New("connection refused")
		rawErr := fmt.Errorf("request failed: %w", &url.Error{
			Op:  "Post",
			URL: "https://user:pass@api.example.com/mcp?token=secret123",
			Err: sentinel,
		})
		redacted := redactErrorURLs(rawErr, "https://user:pass@api.example.com/mcp?token=secret123")
		require.Error(t, redacted)
		require.ErrorIs(t, redacted, sentinel)
		assert.NotContains(t, redacted.Error(), "secret123")
		assert.NotContains(t, redacted.Error(), "pass")
		assert.Contains(t, redacted.Error(), "https://api.example.com")
		assert.NotContains(t, redacted.Error(), "/mcp")
		assert.NoError(t, redactErrorURLs(nil, "https://example.com?token=x"))
	})

	t.Run("invalid endpoint with query secret never leaks in Login error", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		for _, badURL := range []string{
			"https://user:supersecret@[::1:bad?token=secret123",
			"http://?token=secret123",
			"user:secret@example.com/mcp",
			"https:user:secret@example.com/mcp",
		} {
			_, err := Login(context.Background(), LoginOptions{
				Server:   "bad-url",
				Endpoint: badURL,
				Store:    store,
			})
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "secret123")
			assert.NotContains(t, err.Error(), "supersecret")
		}
	})

	t.Run("unreachable streamable endpoint never leaks query secret", func(t *testing.T) {
		t.Parallel()
		deadSrv := httptest.NewServer(http.NotFoundHandler())
		deadURL := deadSrv.URL + "/mcp?token=secret123"
		deadSrv.Close()

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		_, err := Login(context.Background(), LoginOptions{
			Server:          "dead-secret",
			Endpoint:        deadURL,
			Store:           store,
			NoBrowser:       true,
			CallbackTimeout: time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connect to")
		assert.NotContains(t, err.Error(), "secret123")
	})

	t.Run("SSE transport failure never leaks query secret", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		rt := testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPost {
				return &http.Response{
					StatusCode: http.StatusMethodNotAllowed,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    req,
				}, nil
			}
			return nil, errors.New("dial tcp 127.0.0.1:1: connection refused")
		})
		_, err := Login(context.Background(), LoginOptions{
			Server:          "sse-dead-secret",
			Endpoint:        "http://127.0.0.1:1/mcp?token=secret123",
			Store:           store,
			NoBrowser:       true,
			HTTPClient:      &http.Client{Transport: rt},
			CallbackTimeout: time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "probe SSE endpoint")
		assert.NotContains(t, err.Error(), "secret123")
	})

	t.Run("successful Login preserves full endpoint in TokenRecord and LoginResult", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())
		fullEndpoint := mock.Endpoint() + "?tenant=acme"

		res, err := Login(context.Background(), LoginOptions{
			Server:          "query-ok",
			Endpoint:        fullEndpoint,
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      prmResourceClient(mock.Server.Client(), fullEndpoint),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)
		assert.Equal(t, fullEndpoint, res.Endpoint)

		rec, getErr := store.Get("query-ok")
		require.NoError(t, getErr)
		assert.Equal(t, fullEndpoint, rec.Endpoint)
	})
}
