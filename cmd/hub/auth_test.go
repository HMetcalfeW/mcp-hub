package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

type testHTTPServerConfig struct {
	authMode             string // "none", "bearer", "oauth"
	bearerToken          string
	sseOnly              bool
	noAuthChallenge      bool
	expectedClientID     string
	expectedClientSecret string
	tag                  string
	onCancelStart        func()
	onCancelDone         func()
}

type issuedTestCode struct {
	clientID      string
	redirectURI   string
	codeChallenge string
	resource      string
	scopes        string
}

type testHTTPMCPServer struct {
	cfg           testHTTPServerConfig
	srv           *httptest.Server
	mcpHandler    http.Handler
	revokeRefresh atomic.Bool
	resetNextCall atomic.Bool
	toolCalls     atomic.Int32
	dcrCalls      atomic.Int32
	refreshCalls  atomic.Int32
	tokenSeq      atomic.Int32

	mu                 sync.Mutex
	activeAccessToken  string
	activeRefreshToken string
	issuedCodes        map[string]issuedTestCode
}

func newTestHTTPMCPServer(t *testing.T, cfg testHTTPServerConfig) *testHTTPMCPServer {
	t.Helper()
	if cfg.tag == "" {
		cfg.tag = "http-mock"
	}
	m := &testHTTPMCPServer{
		cfg:         cfg,
		issuedCodes: make(map[string]issuedTestCode),
	}

	mcpSrv := buildTestHTTPMCPProtocolServer(m)
	if cfg.sseOnly {
		m.mcpHandler = mcp.NewSSEHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil)
	} else {
		m.mcpHandler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", m.handleMCP)
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", m.handlePRM)
	mux.HandleFunc("/.well-known/oauth-authorization-server", m.handleASMeta)
	mux.HandleFunc("/register", m.handleRegister)
	mux.HandleFunc("/authorize", m.handleAuthorize)
	mux.HandleFunc("/token", m.handleToken)

	srvCtx, cancelSrv := context.WithCancel(context.Background())
	m.srv = httptest.NewUnstartedServer(mux)
	m.srv.Config.BaseContext = func(net.Listener) context.Context {
		return srvCtx
	}
	m.srv.Start()
	t.Cleanup(func() {
		cancelSrv()
		m.srv.CloseClientConnections()
		m.srv.Close()
	})
	return m
}

func buildTestHTTPMCPProtocolServer(m *testHTTPMCPServer) *mcp.Server {
	falseVal := false
	srv := mcp.NewServer(&mcp.Implementation{Name: "test-http-mcp", Version: "1.0.0"}, nil)

	srv.AddTool(&mcp.Tool{
		Name:        "ping",
		Description: "Return the configured HTTP server tag and invocation count.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"msg": map[string]any{"type": "string"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		n := m.toolCalls.Add(1)
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("%s:%d:%s", m.cfg.tag, n, string(req.Params.Arguments)),
			}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "emit_progress",
		Description: "Emit progress notifications and complete.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"steps": map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
		},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Steps int `json:"steps"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &args)
		}
		steps := max(args.Steps, 2)
		tok := req.Params.GetProgressToken()
		for i := 1; i <= steps; i++ {
			if tok != nil {
				_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i),
					Total:         float64(steps),
					Message:       "step-" + strconv.Itoa(i),
				})
			}
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "progress-done"}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "wait_cancel",
		Description: "Block until client cancels the call context.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if m.cfg.onCancelStart != nil {
			m.cfg.onCancelStart()
		}
		<-ctx.Done()
		if m.cfg.onCancelDone != nil {
			m.cfg.onCancelDone()
		}
		return nil, ctx.Err()
	})

	return srv
}

func (m *testHTTPMCPServer) endpoint() string {
	return m.srv.URL + "/mcp"
}

func (m *testHTTPMCPServer) tokens() (accessTok, refreshTok string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeAccessToken, m.activeRefreshToken
}

func (m *testHTTPMCPServer) handleMCP(w http.ResponseWriter, r *http.Request) {
	if m.cfg.noAuthChallenge {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
		return
	}

	if !m.authorizeRequest(w, r) {
		return
	}

	if m.cfg.sseOnly && r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	if r.Method == http.MethodPost && r.Header.Get("Mcp-Session-Id") != "" && m.resetNextCall.CompareAndSwap(true, false) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"session expired"}}`))
		return
	}

	m.mcpHandler.ServeHTTP(w, r)
}

func (m *testHTTPMCPServer) authorizeRequest(w http.ResponseWriter, r *http.Request) bool {
	switch m.cfg.authMode {
	case config.AuthBearer:
		want := "Bearer " + m.cfg.bearerToken
		if r.Header.Get("Authorization") != want {
			w.Header().Set("WWW-Authenticate", `Bearer realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return false
		}
		return true
	case config.AuthOAuth:
		m.mu.Lock()
		active := m.activeAccessToken
		m.mu.Unlock()
		if active == "" || r.Header.Get("Authorization") != "Bearer "+active {
			prmURL := m.srv.URL + "/.well-known/oauth-protected-resource/mcp"
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata=%q, scope="mcp:read"`, prmURL))
			w.WriteHeader(http.StatusUnauthorized)
			return false
		}
		return true
	default:
		return true
	}
}

func (m *testHTTPMCPServer) handlePRM(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"resource":              m.endpoint(),
		"authorization_servers": []string{m.srv.URL},
		"scopes_supported":      []string{"mcp:read", "mcp:write"},
	})
}

func (m *testHTTPMCPServer) handleASMeta(w http.ResponseWriter, _ *http.Request) {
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

func (m *testHTTPMCPServer) handleRegister(w http.ResponseWriter, r *http.Request) {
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

	m.dcrCalls.Add(1)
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

func (m *testHTTPMCPServer) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	redirectURI := q.Get("redirect_uri")
	u, err := url.Parse(redirectURI)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	code := "code-" + strconv.Itoa(int(m.tokenSeq.Add(1)))
	m.mu.Lock()
	m.issuedCodes[code] = issuedTestCode{
		clientID:      q.Get("client_id"),
		redirectURI:   redirectURI,
		codeChallenge: q.Get("code_challenge"),
		resource:      q.Get("resource"),
		scopes:        q.Get("scope"),
	}
	m.mu.Unlock()

	outQ := u.Query()
	outQ.Set("code", code)
	outQ.Set("state", q.Get("state"))
	outQ.Set("iss", m.srv.URL)
	u.RawQuery = outQ.Encode()
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func (m *testHTTPMCPServer) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch r.Form.Get("grant_type") {
	case "authorization_code":
		m.handleAuthCodeExchange(w, r)
	case "refresh_token":
		m.handleRefreshExchange(w, r)
	default:
		writeTestOAuthErr(w, "unsupported_grant_type", "unsupported grant_type")
	}
}

func (m *testHTTPMCPServer) handleAuthCodeExchange(w http.ResponseWriter, r *http.Request) {
	code := r.Form.Get("code")
	m.mu.Lock()
	issued, ok := m.issuedCodes[code]
	delete(m.issuedCodes, code)
	m.mu.Unlock()
	if !ok {
		writeTestOAuthErr(w, "invalid_grant", "unknown authorization code")
		return
	}

	clientID, clientSecret := extractClientCreds(r)
	if clientID != issued.clientID {
		writeTestOAuthErr(w, "invalid_client", "client_id mismatch")
		return
	}
	if m.cfg.expectedClientID != "" && clientID != m.cfg.expectedClientID {
		writeTestOAuthErr(w, "invalid_client", "unexpected client_id")
		return
	}
	if m.cfg.expectedClientSecret != "" && clientSecret != m.cfg.expectedClientSecret {
		writeTestOAuthErr(w, "invalid_client", "client_secret mismatch")
		return
	}

	verifier := r.Form.Get("code_verifier")
	sum := sha256.Sum256([]byte(verifier))
	if base64.RawURLEncoding.EncodeToString(sum[:]) != issued.codeChallenge {
		writeTestOAuthErr(w, "invalid_grant", "PKCE S256 verification failed")
		return
	}
	if r.Form.Get("resource") != issued.resource {
		writeTestOAuthErr(w, "invalid_target", "resource mismatch")
		return
	}

	seq := m.tokenSeq.Add(1)
	accessTok := fmt.Sprintf("access-secret-tok-%d", seq)
	refreshTok := fmt.Sprintf("refresh-secret-tok-%d", seq)

	m.mu.Lock()
	m.activeAccessToken = accessTok
	m.activeRefreshToken = refreshTok
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  accessTok,
		"refresh_token": refreshTok,
		"token_type":    "Bearer",
		"expires_in":    3600,
		"scope":         issued.scopes,
	})
}

func (m *testHTTPMCPServer) handleRefreshExchange(w http.ResponseWriter, r *http.Request) {
	if m.revokeRefresh.Load() {
		writeTestOAuthErr(w, "invalid_grant", "refresh token revoked")
		return
	}

	m.mu.Lock()
	wantRefresh := m.activeRefreshToken
	m.mu.Unlock()
	if wantRefresh == "" || r.Form.Get("refresh_token") != wantRefresh {
		writeTestOAuthErr(w, "invalid_grant", "unknown refresh token")
		return
	}

	m.refreshCalls.Add(1)
	seq := m.tokenSeq.Add(1)
	accessTok := fmt.Sprintf("rotated-access-tok-%d", seq)
	refreshTok := fmt.Sprintf("rotated-refresh-tok-%d", seq)

	m.mu.Lock()
	m.activeAccessToken = accessTok
	m.activeRefreshToken = refreshTok
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  accessTok,
		"refresh_token": refreshTok,
		"token_type":    "Bearer",
		"expires_in":    3600,
		"scope":         "mcp:read",
	})
}

func extractClientCreds(r *http.Request) (id, secret string) {
	id = r.Form.Get("client_id")
	secret = r.Form.Get("client_secret")
	if basicID, basicSecret, ok := r.BasicAuth(); ok {
		return basicID, basicSecret
	}
	return id, secret
}

func writeTestOAuthErr(w http.ResponseWriter, code, desc string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":             code,
		"error_description": desc,
	})
}

// driveNoBrowserAuthURL reads lines from promptReader until an http(s) URL is
// printed by `hub login --no-browser`, then visits it with an HTTP client to
// complete the loopback OAuth callback.
func driveNoBrowserAuthURL(t *testing.T, promptReader io.Reader, client *http.Client) (<-chan string, <-chan error) {
	t.Helper()
	stderrCh := make(chan string, 1)
	errCh := make(chan error, 1)

	go func() {
		var collected strings.Builder
		scanner := bufio.NewScanner(promptReader)
		visited := false
		for scanner.Scan() {
			line := scanner.Text()
			collected.WriteString(line)
			collected.WriteByte('\n')
			trimmed := strings.TrimSpace(line)
			if !visited && (strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://")) {
				visited = true
				go func(authURL string) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, authURL, nil)
					if err != nil {
						errCh <- err
						return
					}
					resp, err := client.Do(req)
					if err != nil {
						errCh <- err
						return
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					errCh <- nil
				}(trimmed)
			}
		}
		if !visited {
			errCh <- errors.New("no authorization URL printed to stderr")
		}
		stderrCh <- collected.String()
	}()
	return stderrCh, errCh
}

func TestRunLoginAndLogout(t *testing.T) {
	t.Run("full loopback login with --no-browser, reload, no token leak, and logout", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		oauthSrv := newTestHTTPMCPServer(t, testHTTPServerConfig{authMode: config.AuthOAuth})

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "remote-oauth", "--url", oauthSrv.endpoint(), "--auth", "oauth",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		var reloadCalls atomic.Int32
		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" && r.Method == http.MethodPost {
				reloadCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"ok","server_count":1}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))

		errR, errW := io.Pipe()
		stderrDone, visitErrCh := driveNoBrowserAuthURL(t, errR, oauthSrv.srv.Client())

		var outBuf bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		code = run(ctx, []string{"login", "remote-oauth", "--no-browser"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: &outBuf,
			stderr: errW,
		})
		_ = errW.Close()

		loginStderr := <-stderrDone
		require.NoError(t, <-visitErrCh)
		require.Equal(t, exitOK, code, "stderr: %s", loginStderr)

		accessTok, refreshTok := oauthSrv.tokens()
		require.NotEmpty(t, accessTok)
		require.NotEmpty(t, refreshTok)

		stdout := outBuf.String()
		assert.Contains(t, stdout, "authenticated server remote-oauth")
		assert.Contains(t, stdout, oauthSrv.endpoint())
		assert.Contains(t, stdout, "refresh=yes")
		assert.NotContains(t, stdout, accessTok, "login stdout must never print access token")
		assert.NotContains(t, stdout, refreshTok, "login stdout must never print refresh token")
		assert.NotContains(t, loginStderr, accessTok, "login stderr must never print access token")
		assert.NotContains(t, loginStderr, refreshTok, "login stderr must never print refresh token")
		assert.Equal(t, int32(1), reloadCalls.Load())
		assert.Equal(t, int32(1), oauthSrv.dcrCalls.Load())

		// Verify token persisted to isolated tokens.json with 0600 permissions.
		tokensPath := config.TokensPath(filepath.Join(runtimeDir, "auth"))
		info, err := os.Stat(tokensPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

		store := auth.NewFileStore(tokensPath)
		rec, err := store.Get("remote-oauth")
		require.NoError(t, err)
		assert.Equal(t, accessTok, rec.Token.AccessToken)
		assert.Equal(t, refreshTok, rec.Token.RefreshToken)

		// hub logout deletes stored token and triggers daemon reload.
		logoutOut, logoutErr, logoutCode := invokeRun(context.Background(), []string{"logout", "remote-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server remote-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)
		assert.Equal(t, int32(2), reloadCalls.Load())

		_, err = store.Get("remote-oauth")
		require.ErrorIs(t, err, auth.ErrTokenNotFound)

		// Repeated logout is idempotent.
		logoutOut, logoutErr, logoutCode = invokeRun(context.Background(), []string{"logout", "remote-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server remote-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)
	})

	t.Run("preregistered client-id and client-secret-env with browser opener hook", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		oauthSrv := newTestHTTPMCPServer(t, testHTTPServerConfig{
			authMode:             config.AuthOAuth,
			expectedClientID:     "pre-client-123",
			expectedClientSecret: "pre-secret-xyz",
		})

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "prereg", "--url", oauthSrv.endpoint(), "--auth", "oauth",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		t.Setenv("TEST_OAUTH_CLIENT_SECRET", "pre-secret-xyz")

		origOpener := loginOpenBrowser
		loginOpenBrowser = func(_ context.Context, rawURL string) error {
			go func() {
				reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
				if err != nil {
					return
				}
				resp, err := oauthSrv.srv.Client().Do(req)
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()
			return nil
		}
		t.Cleanup(func() { loginOpenBrowser = origOpener })

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stdout, stderr, code := invokeRun(ctx, []string{
			"login", "--client-id", "pre-client-123", "--client-secret-env", "TEST_OAUTH_CLIENT_SECRET", "prereg",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "authenticated server prereg")
		assert.NotContains(t, stdout, "pre-secret-xyz")
		assert.Equal(t, int32(0), oauthSrv.dcrCalls.Load(), "preregistered client must skip DCR")
	})

	t.Run("trusted repo-local oauth server login succeeds while untrusted is rejected", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		oauthSrv := newTestHTTPMCPServer(t, testHTTPServerConfig{authMode: config.AuthOAuth})

		repoDir := shortTempDir(t, "mcphub-auth-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := fmt.Sprintf("[servers.repo-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthSrv.endpoint())
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		// Untrusted repo server must be rejected with hint to run hub trust.
		stdout, stderr, code := invokeRun(context.Background(), []string{"login", "repo-oauth", "--no-browser"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "hub trust")

		// Trust the repo config -> login succeeds.
		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		errR, errW := io.Pipe()
		stderrDone, visitErrCh := driveNoBrowserAuthURL(t, errR, oauthSrv.srv.Client())
		var outBuf bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		code = run(ctx, []string{"login", "repo-oauth", "--no-browser"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: &outBuf,
			stderr: errW,
		})
		_ = errW.Close()
		loginStderr := <-stderrDone
		require.NoError(t, <-visitErrCh)
		require.Equal(t, exitOK, code, "stderr: %s", loginStderr)
		assert.Contains(t, outBuf.String(), "authenticated server repo-oauth")
		assert.Contains(t, loginStderr, "repo-oauth")
		assert.NotContains(t, loginStderr, "repo:", "login prompt must display logical server name, not internal token store key")

		// Modify repo config -> changed hash rejects login with re-run hint.
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML+"\n# changed\n"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"login", "repo-oauth", "--no-browser"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "re-run")
	})

	t.Run("two trusted repos with same oauth server name keep distinct tokens on login and logout (R3)", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		oauthA := newTestHTTPMCPServer(t, testHTTPServerConfig{authMode: config.AuthOAuth, tag: "repo-a"})
		oauthB := newTestHTTPMCPServer(t, testHTTPServerConfig{authMode: config.AuthOAuth, tag: "repo-b"})

		repoA := shortTempDir(t, "mcphub-r3-a-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoA, ".git"), 0o700))
		repoACfg := filepath.Join(repoA, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoACfg, []byte(fmt.Sprintf(
			"[servers.shared-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthA.endpoint(),
		)), 0o600))
		canonicalA, err := filepath.EvalSymlinks(repoACfg)
		require.NoError(t, err)

		repoB := shortTempDir(t, "mcphub-r3-b-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoB, ".git"), 0o700))
		repoBCfg := filepath.Join(repoB, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoBCfg, []byte(fmt.Sprintf(
			"[servers.shared-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthB.endpoint(),
		)), 0o600))
		canonicalB, err := filepath.EvalSymlinks(repoBCfg)
		require.NoError(t, err)

		_, stderr, code := invokeRun(context.Background(), []string{"trust", repoA})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		_, stderr, code = invokeRun(context.Background(), []string{"trust", repoB})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		loginInRepo := func(dir string, srv *testHTTPMCPServer) string {
			t.Helper()
			t.Chdir(dir)
			errR, errW := io.Pipe()
			stderrDone, visitErrCh := driveNoBrowserAuthURL(t, errR, srv.srv.Client())
			var outBuf bytes.Buffer
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			exitCode := run(ctx, []string{"login", "shared-oauth", "--no-browser"}, appIO{
				stdin:  strings.NewReader(""),
				stdout: &outBuf,
				stderr: errW,
			})
			_ = errW.Close()
			collectedErr := <-stderrDone
			require.NoError(t, <-visitErrCh)
			require.Equal(t, exitOK, exitCode, "stderr: %s", collectedErr)
			return outBuf.String()
		}

		outA := loginInRepo(repoA, oauthA)
		assert.Contains(t, outA, "authenticated server shared-oauth")
		assert.NotContains(t, outA, "repo:")
		outB := loginInRepo(repoB, oauthB)
		assert.Contains(t, outB, "authenticated server shared-oauth")
		assert.NotContains(t, outB, "repo:")

		store := auth.NewFileStore(config.TokensPath(filepath.Join(runtimeDir, "auth")))
		keyA := daemon.TokenStoreKey(canonicalA, "shared-oauth")
		keyB := daemon.TokenStoreKey(canonicalB, "shared-oauth")
		require.NotEqual(t, keyA, keyB)

		recA, err := store.Get(keyA)
		require.NoError(t, err)
		recB, err := store.Get(keyB)
		require.NoError(t, err)
		tokA, _ := oauthA.tokens()
		tokB, _ := oauthB.tokens()
		assert.Equal(t, tokA, recA.Token.AccessToken)
		assert.Equal(t, oauthA.endpoint(), recA.Endpoint)
		assert.Equal(t, tokB, recB.Token.AccessToken)
		assert.Equal(t, oauthB.endpoint(), recB.Endpoint)

		// Logging out in Repo A deletes ONLY Repo A's token while preserving Repo B's token.
		t.Chdir(repoA)
		logoutOut, logoutErr, logoutCode := invokeRun(context.Background(), []string{"logout", "shared-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server shared-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)

		_, err = store.Get(keyA)
		require.ErrorIs(t, err, auth.ErrTokenNotFound)
		recBAfter, err := store.Get(keyB)
		require.NoError(t, err)
		assert.Equal(t, tokB, recBAfter.Token.AccessToken)
	})

	t.Run("negative login and logout cases", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		noChallengeSrv := newTestHTTPMCPServer(t, testHTTPServerConfig{noAuthChallenge: true})

		_, _, code := invokeRun(context.Background(), []string{"add", "stdio-srv", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "none-srv", "--url", "https://mcp.example.com/mcp"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "bearer-srv", "--url", "https://mcp.example.com/mcp", "--auth", "bearer", "--auth-env", "MY_TOK"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "noauth-oauth", "--url", noChallengeSrv.endpoint(), "--auth", "oauth"})
		require.Equal(t, exitOK, code)

		tests := []struct {
			name            string
			args            []string
			wantCode        int
			wantStderrSub   string
			forbidStderrSub string
		}{
			{
				name:          "login missing server name",
				args:          []string{"login"},
				wantCode:      exitUsage,
				wantStderrSub: "server name is required",
			},
			{
				name:          "login unexpected second positional",
				args:          []string{"login", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "b"`,
			},
			{
				name:          "login unknown flag",
				args:          []string{"login", "--bogus", "a"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "login client-secret-env without client-id",
				args:          []string{"login", "noauth-oauth", "--client-secret-env", "SOME_ENV"},
				wantCode:      exitUsage,
				wantStderrSub: "--client-secret-env requires --client-id",
			},
			{
				name:            "login client-secret-env containing = rejected without echoing secret",
				args:            []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", "MY_SEC=SUPER_PLAIN_SECRET"},
				wantCode:        exitError,
				wantStderrSub:   "variable name only",
				forbidStderrSub: "SUPER_PLAIN_SECRET",
			},
			{
				name:          "login client-secret-env unset env var",
				args:          []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", "DEFINITELY_UNSET_MCP_HUB_SECRET"},
				wantCode:      exitError,
				wantStderrSub: "is not set or empty",
			},
			{
				name:          "login missing server in config",
				args:          []string{"login", "unknown-srv"},
				wantCode:      exitError,
				wantStderrSub: "not found in config",
			},
			{
				name:          "login stdio server rejected",
				args:          []string{"login", "stdio-srv"},
				wantCode:      exitError,
				wantStderrSub: "only supports http servers",
			},
			{
				name:          "login http none auth server rejected",
				args:          []string{"login", "none-srv"},
				wantCode:      exitError,
				wantStderrSub: `requires auth = "oauth"`,
			},
			{
				name:          "login http bearer auth server rejected",
				args:          []string{"login", "bearer-srv"},
				wantCode:      exitError,
				wantStderrSub: `requires auth = "oauth"`,
			},
			{
				name:          "login server without OAuth challenge fails",
				args:          []string{"login", "noauth-oauth", "--no-browser"},
				wantCode:      exitError,
				wantStderrSub: "did not require OAuth",
			},
			{
				name:          "logout missing server name",
				args:          []string{"logout"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "logout extra positional",
				args:          []string{"logout", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "logout unknown flag",
				args:          []string{"logout", "--bad", "a"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
				if tc.forbidStderrSub != "" {
					assert.NotContains(t, stderr, tc.forbidStderrSub)
				}
			})
		}

		// Write errors on stdout return exit 1 for logout and writeLoginConfirmation.
		var errBuf bytes.Buffer
		code = run(context.Background(), []string{"logout", "noauth-oauth"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: failWriter{err: errors.New("broken stdout")},
			stderr: &errBuf,
		})
		assert.Equal(t, exitError, code)
		assert.Contains(t, errBuf.String(), "broken stdout")

		require.Error(t, writeLoginConfirmation(failWriter{err: errors.New("boom")}, "s", &auth.LoginResult{
			Server:   "s",
			Endpoint: "https://example.com/mcp",
		}))

		// S8: writeLoginConfirmation redacts query strings/credentials from endpoint URLs.
		var confirmBuf bytes.Buffer
		require.NoError(t, writeLoginConfirmation(&confirmBuf, "linear", &auth.LoginResult{
			Server:     "linear",
			Endpoint:   "https://user:pass@mcp.example.com/mcp?token=LOGIN_CONFIRM_SECRET#frag",
			Scopes:     []string{"read"},
			HasRefresh: true,
		}))
		assert.Contains(t, confirmBuf.String(), "https://mcp.example.com/mcp")
		assert.NotContains(t, confirmBuf.String(), "LOGIN_CONFIRM_SECRET")
		assert.NotContains(t, confirmBuf.String(), "pass")
		assert.NotContains(t, confirmBuf.String(), "#frag")
	})
}
