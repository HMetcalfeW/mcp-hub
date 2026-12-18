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
	"unicode/utf8"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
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
	endpointQuery        string
	onRegister           func(redirectURI string)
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
	if m.cfg.endpointQuery != "" {
		return m.srv.URL + "/mcp?" + m.cfg.endpointQuery
	}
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

	if m.cfg.onRegister != nil {
		m.cfg.onRegister(body.RedirectURIs[0])
	}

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
		if state := q.Get("state"); state != "" {
			outQ.Set("state", state)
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
			CallbackTimeout: 200 * time.Millisecond,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")

		cbStatus, cbBody := waitCB()
		assert.Equal(t, http.StatusBadRequest, cbStatus)
		assert.Contains(t, cbBody, "invalid or missing OAuth state parameter")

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

func TestLoginDisplayServerPromptErrorsAndStorageKey(t *testing.T) {
	t.Parallel()

	t.Run("uses DisplayServer in prompt while storing under Server key", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		var promptBuf bytes.Buffer
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "repo:deadbeef:linear",
			DisplayServer:   "linear",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			PromptOut:       &promptBuf,
			HTTPClient:      mock.srv.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		require.NotNil(t, res)

		cbStatus, _ := waitCB()
		assert.Equal(t, http.StatusOK, cbStatus)

		assert.Contains(t, promptBuf.String(), `"linear"`)
		assert.NotContains(t, promptBuf.String(), "repo:deadbeef:linear")
		assert.Equal(t, "repo:deadbeef:linear", res.Server)

		rec, err := store.Get("repo:deadbeef:linear")
		require.NoError(t, err)
		assert.Equal(t, "issued-access-token", rec.Token.AccessToken)
		_, err = store.Get("linear")
		assert.ErrorIs(t, err, ErrTokenNotFound)
	})

	t.Run("uses DisplayServer in error messages across streamable and SSE paths", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name string
			cfg  mockOAuthServerConfig
		}{
			{name: "streamable 403", cfg: mockOAuthServerConfig{plainForbidden: true}},
			{name: "sse 403", cfg: mockOAuthServerConfig{plainForbidden: true, sseOnly: true}},
			{name: "streamable 200", cfg: mockOAuthServerConfig{noAuth: true}},
			{name: "sse 200", cfg: mockOAuthServerConfig{noAuth: true, sseOnly: true}},
			{name: "sse 500", cfg: mockOAuthServerConfig{serverError: true, sseOnly: true}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				mock := newMockOAuthServer(t, tc.cfg)
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

				_, err := Login(context.Background(), LoginOptions{
					Server:          "repo:deadbeef:linear",
					DisplayServer:   "linear",
					Endpoint:        mock.endpoint(),
					Store:           store,
					NoBrowser:       true,
					HTTPClient:      mock.srv.Client(),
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

	mock := newMockOAuthServer(t, mockOAuthServerConfig{})
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	client := mock.srv.Client()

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
		Endpoint:        mock.endpoint(),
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

	rec, getErr := store.Get("hardened")
	require.NoError(t, getErr)
	assert.Equal(t, "issued-access-token", rec.Token.AccessToken)
}

func TestLoginCallbackErrorSanitizesControlChars(t *testing.T) {
	t.Parallel()

	t.Run("strips ANSI escapes and CRLF from error_description", func(t *testing.T) {
		t.Parallel()
		mock := newMockOAuthServer(t, mockOAuthServerConfig{
			callbackError:     "access_denied",
			callbackErrorDesc: "\x1b[31mANSI\x1b[0m\r\nforged",
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		_, err := Login(context.Background(), LoginOptions{
			Server:          "ansi-err",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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
		mock := newMockOAuthServer(t, mockOAuthServerConfig{
			onRegister: func(redirectURI string) {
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
			},
		})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())

		res, err := Login(context.Background(), LoginOptions{
			Server:          "pre-state-probe",
			Endpoint:        mock.endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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

		rec, getErr := store.Get("pre-state-probe")
		require.NoError(t, getErr)
		assert.Equal(t, "issued-access-token", rec.Token.AccessToken)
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
		assert.Contains(t, redacted.Error(), "https://api.example.com/mcp")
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
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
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
		mock := newMockOAuthServer(t, mockOAuthServerConfig{endpointQuery: "tenant=acme"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := simulateBrowser(t, mock.srv.Client())
		fullEndpoint := mock.endpoint()

		res, err := Login(context.Background(), LoginOptions{
			Server:          "query-ok",
			Endpoint:        fullEndpoint,
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.srv.Client(),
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
