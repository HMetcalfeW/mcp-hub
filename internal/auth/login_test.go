package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockOAuthServerConfig struct {
	sseOnly              bool
	noAuth               bool
	plainForbidden       bool
	insufficientScope    bool
	serverError          bool
	expectedClientID     string
	expectedClientSecret string
	tamperState          bool
	callbackError        string
	callbackErrorDesc    string
	omitCode             bool
	hangAuthorize        bool
}

type mockOAuthServer struct {
	t   *testing.T
	cfg mockOAuthServerConfig
	srv *httptest.Server

	mu             sync.Mutex
	dcrCalls       int
	authorizeCalls int
	tokenCalls     int
	sseGetCalls    int
	lastAuthParams url.Values
	issuedCodes    map[string]issuedAuthCode
	registeredID   string
}

type issuedAuthCode struct {
	clientID      string
	redirectURI   string
	codeChallenge string
	resource      string
	scopes        string
}

func newMockOAuthServer(t *testing.T, cfg mockOAuthServerConfig) *mockOAuthServer {
	t.Helper()
	m := &mockOAuthServer{
		t:           t,
		cfg:         cfg,
		issuedCodes: make(map[string]issuedAuthCode),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", m.handleMCP)
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", m.handlePRM)
	mux.HandleFunc("/.well-known/oauth-authorization-server", m.handleASMeta)
	mux.HandleFunc("/register", m.handleRegister)
	mux.HandleFunc("/authorize", m.handleAuthorize)
	mux.HandleFunc("/token", m.handleToken)
	m.srv = httptest.NewServer(mux)
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockOAuthServer) endpoint() string {
	return m.srv.URL + "/mcp"
}

func (m *mockOAuthServer) handleMCP(w http.ResponseWriter, r *http.Request) {
	if m.cfg.sseOnly && r.Method == http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if m.cfg.sseOnly && r.Method == http.MethodGet {
		m.mu.Lock()
		m.sseGetCalls++
		m.mu.Unlock()
	}
	if m.cfg.noAuth {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
		return
	}
	if m.cfg.plainForbidden {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("forbidden"))
		return
	}
	if m.cfg.serverError {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal error"))
		return
	}
	if m.cfg.insufficientScope && !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		prmURL := m.srv.URL + "/.well-known/oauth-protected-resource/mcp"
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="insufficient_scope", resource_metadata=%q, scope="mcp:write"`, prmURL))
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
		return
	}

	prmURL := m.srv.URL + "/.well-known/oauth-protected-resource/mcp"
	w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata=%q, scope="mcp:read"`, prmURL))
	w.WriteHeader(http.StatusUnauthorized)
}

func (m *mockOAuthServer) handlePRM(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"resource":              m.endpoint(),
		"authorization_servers": []string{m.srv.URL},
		"scopes_supported":      []string{"mcp:read", "mcp:write"},
	})
}

func (m *mockOAuthServer) handleASMeta(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"issuer":                                         m.srv.URL,
		"authorization_endpoint":                         m.srv.URL + "/authorize",
		"token_endpoint":                                 m.srv.URL + "/token",
		"registration_endpoint":                          m.srv.URL + "/register",
		"jwks_uri":                                       m.srv.URL + "/jwks.json",
		"response_types_supported":                       []string{"code"},
		"grant_types_supported":                          []string{"authorization_code", "refresh_token"},
		"code_challenge_methods_supported":               []string{"S256"},
		"scopes_supported":                               []string{"mcp:read", "mcp:write", "offline_access"},
		"token_endpoint_auth_methods_supported":          []string{"none", "client_secret_post", "client_secret_basic"},
		"authorization_response_iss_parameter_supported": true,
	})
}

func (m *mockOAuthServer) handleRegister(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RedirectURIs            []string `json:"redirect_uris"`
		GrantTypes              []string `json:"grant_types"`
		ResponseTypes           []string `json:"response_types"`
		TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method"`
		ClientName              string   `json:"client_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if len(body.RedirectURIs) == 0 ||
		!slices.Contains(body.GrantTypes, "authorization_code") ||
		!slices.Contains(body.GrantTypes, "refresh_token") ||
		!slices.Contains(body.ResponseTypes, "code") ||
		body.TokenEndpointAuthMethod != "none" ||
		body.ClientName != "mcp-hub" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.dcrCalls++
	m.registeredID = "dcr-client-001"
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"client_id":                  "dcr-client-001",
		"redirect_uris":              body.RedirectURIs,
		"grant_types":                body.GrantTypes,
		"response_types":             body.ResponseTypes,
		"token_endpoint_auth_method": "none",
		"client_name":                body.ClientName,
	})
}

func (m *mockOAuthServer) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	m.mu.Lock()
	m.authorizeCalls++
	m.lastAuthParams = q
	m.mu.Unlock()

	if m.cfg.hangAuthorize {
		w.WriteHeader(http.StatusOK)
		return
	}

	redirectURI := q.Get("redirect_uri")
	u, err := url.Parse(redirectURI)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	outQ := u.Query()
	if m.cfg.callbackError != "" {
		outQ.Set("error", m.cfg.callbackError)
		if m.cfg.callbackErrorDesc != "" {
			outQ.Set("error_description", m.cfg.callbackErrorDesc)
		}
		u.RawQuery = outQ.Encode()
		http.Redirect(w, r, u.String(), http.StatusFound)
		return
	}

	state := q.Get("state")
	if m.cfg.tamperState {
		state = "tampered-state"
	}
	outQ.Set("state", state)
	outQ.Set("iss", m.srv.URL)

	if !m.cfg.omitCode {
		code := "auth-code-999"
		m.mu.Lock()
		m.issuedCodes[code] = issuedAuthCode{
			clientID:      q.Get("client_id"),
			redirectURI:   redirectURI,
			codeChallenge: q.Get("code_challenge"),
			resource:      q.Get("resource"),
			scopes:        q.Get("scope"),
		}
		m.mu.Unlock()
		outQ.Set("code", code)
	}
	u.RawQuery = outQ.Encode()
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func (m *mockOAuthServer) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.tokenCalls++
	code := r.Form.Get("code")
	issued, ok := m.issuedCodes[code]
	m.mu.Unlock()

	if r.Form.Get("grant_type") != "authorization_code" || !ok {
		writeOAuthTokenError(w, "invalid_grant", "unknown code")
		return
	}

	clientID := r.Form.Get("client_id")
	clientSecret := r.Form.Get("client_secret")
	if basicID, basicSecret, hasBasic := r.BasicAuth(); hasBasic {
		clientID = basicID
		clientSecret = basicSecret
	}
	if clientID != issued.clientID {
		writeOAuthTokenError(w, "invalid_client", "client_id mismatch")
		return
	}
	if m.cfg.expectedClientID != "" && clientID != m.cfg.expectedClientID {
		writeOAuthTokenError(w, "invalid_client", "unexpected client_id")
		return
	}
	if m.cfg.expectedClientSecret != "" && clientSecret != m.cfg.expectedClientSecret {
		writeOAuthTokenError(w, "invalid_client", "client_secret mismatch")
		return
	}

	// Verify real PKCE S256 challenge.
	verifier := r.Form.Get("code_verifier")
	sum := sha256.Sum256([]byte(verifier))
	computedChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if computedChallenge != issued.codeChallenge {
		writeOAuthTokenError(w, "invalid_grant", "PKCE S256 verification failed")
		return
	}
	if r.Form.Get("resource") != issued.resource {
		writeOAuthTokenError(w, "invalid_target", "resource mismatch")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  "issued-access-token",
		"refresh_token": "issued-refresh-token",
		"token_type":    "Bearer",
		"expires_in":    3600,
		"scope":         issued.scopes,
	})
}

func writeOAuthTokenError(w http.ResponseWriter, code, desc string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":             code,
		"error_description": desc,
	})
}

// simulateBrowser visits rawURL asynchronously just as a user browser does,
// following the AS redirect to the local loopback /callback server.
func simulateBrowser(t *testing.T, client *http.Client) (func(context.Context, string) error, func() (int, string)) {
	t.Helper()
	var mu sync.Mutex
	var cbStatus int
	var cbBody string
	var started atomic.Bool
	done := make(chan struct{})

	opener := func(_ context.Context, rawURL string) error {
		started.Store(true)
		go func() {
			defer close(done)
			reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
			if err != nil {
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			data, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()

			mu.Lock()
			cbStatus = resp.StatusCode
			cbBody = string(data)
			mu.Unlock()
		}()
		return nil
	}

	waitResult := func() (int, string) {
		t.Helper()
		if !started.Load() {
			return 0, ""
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for simulated browser callback")
		}
		mu.Lock()
		defer mu.Unlock()
		return cbStatus, cbBody
	}
	return opener, waitResult
}

func TestLoginFullOAuth21FlowDCRAndLogout(t *testing.T) {
	t.Parallel()

	mock := newMockOAuthServer(t, mockOAuthServerConfig{})
	storePath := filepath.Join(t.TempDir(), "tokens.json")
	store := NewFileStore(storePath)

	var promptBuf bytes.Buffer
	opener, waitCB := simulateBrowser(t, mock.srv.Client())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	res, err := Login(ctx, LoginOptions{
		Server:          "github",
		Endpoint:        mock.endpoint(),
		Store:           store,
		OpenBrowser:     opener,
		PromptOut:       &promptBuf,
		HTTPClient:      mock.srv.Client(),
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.NotNil(t, res)

	cbStatus, cbBody := waitCB()
	assert.Equal(t, http.StatusOK, cbStatus)
	assert.Contains(t, cbBody, "Authentication complete")

	assert.Equal(t, "github", res.Server)
	assert.Equal(t, mock.endpoint(), res.Endpoint)
	assert.True(t, res.HasRefresh)
	assert.False(t, res.ExpiresAt.IsZero())
	assert.Contains(t, res.Scopes, "mcp:read")
	assert.Contains(t, res.Scopes, "offline_access")
	assert.Contains(t, promptBuf.String(), "/authorize")

	mock.mu.Lock()
	assert.Equal(t, 1, mock.dcrCalls)
	assert.Equal(t, 1, mock.authorizeCalls)
	assert.Equal(t, 1, mock.tokenCalls)
	assert.Equal(t, "S256", mock.lastAuthParams.Get("code_challenge_method"))
	assert.Equal(t, mock.endpoint(), mock.lastAuthParams.Get("resource"))
	mock.mu.Unlock()

	rec, err := store.Get("github")
	require.NoError(t, err)
	assert.Equal(t, "issued-access-token", rec.Token.AccessToken)
	assert.Equal(t, "issued-refresh-token", rec.Token.RefreshToken)
	assert.Equal(t, "dcr-client-001", rec.ClientID)
	assert.Equal(t, mock.endpoint(), rec.Resource)
	assert.Equal(t, mock.srv.URL+"/token", rec.TokenURL)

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

	mock := newMockOAuthServer(t, mockOAuthServerConfig{
		expectedClientID:     "pre-client-42",
		expectedClientSecret: "pre-secret-99",
	})
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	opener, waitCB := simulateBrowser(t, mock.srv.Client())

	res, err := Login(context.Background(), LoginOptions{
		Server:          "enterprise",
		Endpoint:        mock.endpoint(),
		Store:           store,
		ClientID:        "pre-client-42",
		ClientSecret:    "pre-secret-99",
		OpenBrowser:     opener,
		HTTPClient:      mock.srv.Client(),
		CallbackTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	assert.Equal(t, "enterprise", res.Server)
	cbStatus, _ := waitCB()
	assert.Equal(t, http.StatusOK, cbStatus)

	mock.mu.Lock()
	assert.Zero(t, mock.dcrCalls, "preregistered client must skip DCR")
	mock.mu.Unlock()

	rec, err := store.Get("enterprise")
	require.NoError(t, err)
	assert.Equal(t, "pre-client-42", rec.ClientID)
	assert.Equal(t, "pre-secret-99", rec.ClientSecret)
}

func TestLoginLegacySSEOnlyServer(t *testing.T) {
	t.Parallel()

	t.Run("SSE-only server returning 401 on GET", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{sseOnly: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "legacy-sse",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, "legacy-sse", res.Server)
		assert.True(t, res.HasRefresh)

		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)

		mock.mu.Lock()
		assert.Equal(t, 1, mock.sseGetCalls)
		mock.mu.Unlock()

		rec, err := store.Get("legacy-sse")
		require.NoError(t, err)
		assert.Equal(t, "issued-access-token", rec.Token.AccessToken)
	})

	t.Run("SSE-only server returning 403 insufficient_scope completes OAuth flow", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{sseOnly: true, insufficientScope: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "sse-stepup",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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
		mock := newMockOAuthServer(t, mockOAuthServerConfig{})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		var openerCalled atomic.Bool
		urlCh := make(chan string, 1)
		writer := funcWriter(func(p []byte) (int, error) {
			for line := range strings.SplitSeq(string(p), "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "http://") {
					select {
					case urlCh <- line:
					default:
					}
				}
			}
			return len(p), nil
		})

		// Simulate manual user visiting the printed URL.
		visitCtx, cancelVisit := context.WithCancel(context.Background())
		t.Cleanup(cancelVisit)
		go func() {
			var rawURL string
			select {
			case rawURL = <-urlCh:
			case <-visitCtx.Done():
				return
			}
			req, err := http.NewRequestWithContext(visitCtx, http.MethodGet, rawURL, nil)
			if err != nil {
				return
			}
			resp, err := mock.srv.Client().Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()

		res, err := Login(context.Background(), LoginOptions{
			Server:    "headless",
			Endpoint:  mock.endpoint(),
			Store:     store,
			NoBrowser: true,
			OpenBrowser: func(context.Context, string) error {
				openerCalled.Store(true)
				return nil
			},
			PromptOut:       writer,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, "headless", res.Server)
		assert.False(t, openerCalled.Load())
	})

	t.Run("browser launch error falls back to manual URL", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		var promptBuf bytes.Buffer
		opener := func(_ context.Context, rawURL string) error {
			go func() {
				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
				if err != nil {
					return
				}
				resp, err := mock.srv.Client().Do(req)
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}()
			return errors.New("xdg-open not found")
		}

		res, err := Login(context.Background(), LoginOptions{
			Server:          "fallback",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			PromptOut:       &promptBuf,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, "fallback", res.Server)
		assert.Contains(t, promptBuf.String(), "xdg-open not found")
	})
}

func TestLoginNegativeCases(t *testing.T) {
	t.Parallel()

	t.Run("option validation errors", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		tests := []struct {
			name string
			opts LoginOptions
		}{
			{name: "empty server", opts: LoginOptions{Endpoint: "https://example.com/mcp", Store: store}},
			{name: "empty endpoint", opts: LoginOptions{Server: "srv", Store: store}},
			{name: "invalid endpoint", opts: LoginOptions{Server: "srv", Endpoint: "://bad", Store: store}},
			{name: "nil store", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp"}},
			{name: "secret without client id", opts: LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: store, ClientSecret: "sec"}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := Login(context.Background(), tc.opts)
				require.Error(t, err)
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
		mock := newMockOAuthServer(t, mockOAuthServerConfig{tamperState: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "bad-state",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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
		mock := newMockOAuthServer(t, mockOAuthServerConfig{
			callbackError:     "access_denied",
			callbackErrorDesc: "<script>alert(1)</script>",
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "denied",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "access_denied")

		cbStatus, cbBody := waitCB()
		assert.Equal(t, http.StatusBadRequest, cbStatus)
		assert.NotContains(t, cbBody, "<script>")
		assert.Contains(t, cbBody, "&lt;script&gt;")
	})

	t.Run("callback missing code fails login", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{omitCode: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "no-code",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing code")
		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusBadRequest, cbStatus)
	})

	t.Run("callback timeout fails cleanly", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{hangAuthorize: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		_, err := Login(context.Background(), LoginOptions{
			Server:          "timeout-srv",
			Endpoint:        mock.endpoint(),
			Store:           store,
			NoBrowser:       true,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 60 * time.Millisecond,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")
	})

	t.Run("context cancel aborts callback wait", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{hangAuthorize: true})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		ctx, cancel := context.WithCancel(context.Background())
		_, err := Login(ctx, LoginOptions{
			Server:   "cancel-srv",
			Endpoint: mock.endpoint(),
			Store:    store,
			OpenBrowser: func(context.Context, string) error {
				cancel()
				return nil
			},
			HTTPClient:      mock.srv.Client(),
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
				mock := newMockOAuthServer(t, mockOAuthServerConfig{noAuth: true, sseOnly: sseOnly})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "open-srv",
					Endpoint:        mock.endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.srv.Client(),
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
				mock := newMockOAuthServer(t, mockOAuthServerConfig{plainForbidden: true, sseOnly: sseOnly})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "forbidden-srv",
					Endpoint:        mock.endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.srv.Client(),
					CallbackTimeout: time.Second,
				})
				require.Error(t, err)
				assert.ErrorIs(t, err, ErrForbidden)
			})
		}
	})

	t.Run("store Put failure fails login", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{})
		baseStore := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		store := &failingPutStore{Store: baseStore, putErr: errors.New("permission denied")}
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "unwritable",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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
				mock := newMockOAuthServer(t, mockOAuthServerConfig{serverError: true, sseOnly: sseOnly})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				_, err := Login(context.Background(), LoginOptions{
					Server:          "broken-srv",
					Endpoint:        mock.endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.srv.Client(),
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
	}{
		{name: "darwin https", goos: "darwin", rawURL: "https://auth.example.com/authorize", wantBin: "open"},
		{name: "linux http loopback", goos: "linux", rawURL: "http://127.0.0.1:8080/authorize", wantBin: "xdg-open"},
		{name: "unsupported OS", goos: "windows", rawURL: "https://auth.example.com/authorize", wantErr: true},
		{name: "disallowed file scheme", goos: "darwin", rawURL: "file:///etc/passwd", wantErr: true},
		{name: "disallowed javascript scheme", goos: "linux", rawURL: "javascript:alert(1)", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bin, args, err := browserCommandForOS(tc.goos, tc.rawURL)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantBin, bin)
			assert.Equal(t, []string{tc.rawURL}, args)
		})
	}
}

type funcWriter func(p []byte) (int, error)

func (f funcWriter) Write(p []byte) (int, error) {
	return f(p)
}
