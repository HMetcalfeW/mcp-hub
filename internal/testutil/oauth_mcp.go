package testutil

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/oauth2"
)

// MockOAuthMCPConfig configures a unified mock HTTP/SSE MCP + OAuth 2.1 server.
type MockOAuthMCPConfig struct {
	AuthMode             string // "", "none", "bearer", "oauth"
	BearerToken          string
	SSEOnly              bool
	NoAuthChallenge      bool
	PlainForbidden       bool
	InsufficientScope    bool
	ServerError          bool
	ExpectedClientID     string
	ExpectedClientSecret string
	TamperState          bool
	CallbackError        string
	CallbackErrorDesc    string
	OmitCode             bool
	HangAuthorize        bool
	Tag                  string // default "http-mock"
	PingPlainTag         bool   // return Tag verbatim instead of "<tag>:<n>:<args>"
	OnCancelStart        func()
	OnCancelDone         func()
	// Optional externally-owned fault-injection toggles; allocated automatically if nil.
	RevokeRefresh    *atomic.Bool
	ResetNextCall    *atomic.Bool
	FailCallsWith401 *atomic.Bool
}

type issuedAuthCode struct {
	clientID      string
	redirectURI   string
	codeChallenge string
	resource      string
	scopes        string
}

// MockOAuthMCPServer serves Streamable HTTP or legacy SSE MCP endpoints
// ("/" and "/mcp") alongside full RFC 9728 PRM, RFC 8414 AS metadata,
// RFC 7591 DCR (/register), PKCE S256 /authorize, and /token endpoints.
type MockOAuthMCPServer struct {
	Server           *httptest.Server
	RevokeRefresh    *atomic.Bool
	ResetNextCall    *atomic.Bool
	FailCallsWith401 *atomic.Bool
	ToolCalls        atomic.Int32
	DCRCalls         atomic.Int32
	AuthorizeCalls   atomic.Int32
	TokenCalls       atomic.Int32
	RefreshCalls     atomic.Int32
	SSEGetCalls      atomic.Int32

	cfg        MockOAuthMCPConfig
	mcpHandler http.Handler
	tokenSeq   atomic.Int32

	mu                 sync.Mutex
	activeAccessToken  string
	activeRefreshToken string
	activeResource     string
	lastAuthParams     url.Values
	lastRefreshParams  url.Values
	issuedCodes        map[string]issuedAuthCode
}

// NewMockOAuthMCPServer starts a mock HTTP/SSE MCP + OAuth 2.1 server with
// BaseContext cancellation and CloseClientConnections teardown registered on tb.Cleanup.
func NewMockOAuthMCPServer(tb testing.TB, cfg MockOAuthMCPConfig) *MockOAuthMCPServer {
	tb.Helper()
	if cfg.Tag == "" {
		cfg.Tag = "http-mock"
	}
	m := &MockOAuthMCPServer{
		RevokeRefresh:    orAllocBool(cfg.RevokeRefresh),
		ResetNextCall:    orAllocBool(cfg.ResetNextCall),
		FailCallsWith401: orAllocBool(cfg.FailCallsWith401),
		cfg:              cfg,
		issuedCodes:      make(map[string]issuedAuthCode),
	}
	m.mcpHandler = buildMockMCPHandler(m)

	srvCtx, cancelSrv := context.WithCancel(context.Background())
	m.Server = httptest.NewUnstartedServer(m.buildMux())
	m.Server.Config.BaseContext = func(net.Listener) context.Context {
		return srvCtx
	}
	m.Server.Start()
	tb.Cleanup(func() {
		cancelSrv()
		m.Server.CloseClientConnections()
		m.Server.Close()
	})
	return m
}

// Endpoint returns the "/mcp" URL of the mock server.
func (m *MockOAuthMCPServer) Endpoint() string {
	return m.Server.URL + "/mcp"
}

// Tokens returns the most recently issued access and refresh tokens.
func (m *MockOAuthMCPServer) Tokens() (accessTok, refreshTok string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeAccessToken, m.activeRefreshToken
}

// SetTokens seeds or overrides the active access and refresh tokens accepted
// by the mock server in "oauth" mode.
func (m *MockOAuthMCPServer) SetTokens(accessTok, refreshTok string) {
	m.mu.Lock()
	m.activeAccessToken = accessTok
	m.activeRefreshToken = refreshTok
	m.mu.Unlock()
}

// LastAuthParams returns a cloned copy of the query parameters from the last /authorize call.
func (m *MockOAuthMCPServer) LastAuthParams() url.Values {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneURLValues(m.lastAuthParams)
}

// LastRefreshParams returns a cloned copy of the form parameters from the last
// grant_type=refresh_token /token call.
func (m *MockOAuthMCPServer) LastRefreshParams() url.Values {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneURLValues(m.lastRefreshParams)
}

// SimulateBrowser returns an auth.LoginOptions.OpenBrowser callback that visits
// rawURL asynchronously and a wait helper returning the final callback HTTP status and body.
func SimulateBrowser(tb testing.TB, client *http.Client) (open func(context.Context, string) error, wait func() (int, string)) {
	tb.Helper()
	var (
		mu        sync.Mutex
		cbStatus  int
		cbBody    string
		fetchErr  error
		started   atomic.Bool
		closeOnce sync.Once
	)
	done := make(chan struct{})

	open = func(_ context.Context, rawURL string) error {
		if !started.CompareAndSwap(false, true) {
			return nil
		}
		go func() {
			defer closeOnce.Do(func() { close(done) })
			status, body, err := fetchURL(client, rawURL)
			mu.Lock()
			if err != nil {
				fetchErr = err
			} else {
				cbStatus = status
				cbBody = body
			}
			mu.Unlock()
		}()
		return nil
	}

	wait = func() (int, string) {
		tb.Helper()
		if !started.Load() {
			return 0, ""
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			tb.Fatal("timed out waiting for simulated browser callback")
		}
		mu.Lock()
		defer mu.Unlock()
		if fetchErr != nil {
			tb.Logf("simulated browser request failed: %v", fetchErr)
		}
		return cbStatus, cbBody
	}
	return open, wait
}

// DriveNoBrowserAuthURL scans promptReader for the first http(s) URL printed by
// `hub login --no-browser` and visits it asynchronously using client.
func DriveNoBrowserAuthURL(tb testing.TB, promptReader io.Reader, client *http.Client) (<-chan string, <-chan error) {
	tb.Helper()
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
					_, _, err := fetchURL(client, authURL)
					errCh <- err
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

func orAllocBool(b *atomic.Bool) *atomic.Bool {
	if b != nil {
		return b
	}
	return &atomic.Bool{}
}

func buildMockMCPHandler(m *MockOAuthMCPServer) http.Handler {
	mcpSrv := buildMockMCPServer(m)
	if m.cfg.SSEOnly {
		return mcp.NewSSEHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil)
	}
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return mcpSrv
	}, nil)
}

func buildMockMCPServer(m *MockOAuthMCPServer) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: "test-http-mcp", Version: "1.0.0"}, nil)
	addPingTool(srv, m)
	addProgressTool(srv)
	addWaitCancelTool(srv, m)
	return srv
}

func addPingTool(srv *mcp.Server, m *MockOAuthMCPServer) {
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
			DestructiveHint: new(false),
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		n := m.ToolCalls.Add(1)
		text := m.cfg.Tag
		if !m.cfg.PingPlainTag {
			text = m.cfg.Tag + ":" + strconv.FormatInt(int64(n), 10) + ":" + string(req.Params.Arguments)
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: text}},
		}, nil
	})
}

func addProgressTool(srv *mcp.Server) {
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
			DestructiveHint: new(false),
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
		if tok != nil {
			for i := 1; i <= steps; i++ {
				_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i),
					Total:         float64(steps),
					Message:       "step-" + strconv.Itoa(i),
				})
				if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
					return nil, err
				}
			}
			// Allow final Streamable HTTP progress frame to flush before returning CallToolResult.
			if err := sleepCtx(ctx, 25*time.Millisecond); err != nil {
				return nil, err
			}
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "progress-done"}},
		}, nil
	})
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func addWaitCancelTool(srv *mcp.Server, m *MockOAuthMCPServer) {
	srv.AddTool(&mcp.Tool{
		Name:        "wait_cancel",
		Description: "Block until client cancels the call context.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: new(false),
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if m.cfg.OnCancelStart != nil {
			m.cfg.OnCancelStart()
		}
		<-ctx.Done()
		if m.cfg.OnCancelDone != nil {
			m.cfg.OnCancelDone()
		}
		return nil, ctx.Err()
	})
}

func (m *MockOAuthMCPServer) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/{$}", m.handleMCP)
	mux.HandleFunc("/mcp", m.handleMCP)
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", m.handlePRM)
	mux.HandleFunc("/.well-known/oauth-protected-resource", m.handlePRM)
	mux.HandleFunc("/.well-known/oauth-authorization-server", m.handleASMetadata)
	mux.HandleFunc("/register", m.handleDCR)
	mux.HandleFunc("/authorize", m.handleAuthorize)
	mux.HandleFunc("/token", m.handleToken)
	return mux
}

func (m *MockOAuthMCPServer) handleMCP(w http.ResponseWriter, r *http.Request) {
	if m.cfg.SSEOnly && r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if m.cfg.SSEOnly && r.Method == http.MethodGet {
		m.SSEGetCalls.Add(1)
	}
	if m.cfg.NoAuthChallenge {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
		return
	}
	if m.cfg.PlainForbidden {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("forbidden"))
		return
	}
	if m.cfg.ServerError {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal error"))
		return
	}
	if m.cfg.InsufficientScope && !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="insufficient_scope", resource_metadata=%q, scope="mcp:write"`, m.prmURL(r)))
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if !m.authorizeRequest(w, r) {
		return
	}
	if m.injectPostAuthFault(w, r) {
		return
	}
	m.mcpHandler.ServeHTTP(w, r)
}

func (m *MockOAuthMCPServer) prmURL(r *http.Request) string {
	if r.URL.Path == "/" {
		return m.Server.URL + "/.well-known/oauth-protected-resource"
	}
	return m.Server.URL + "/.well-known/oauth-protected-resource/mcp"
}

func (m *MockOAuthMCPServer) authorizeRequest(w http.ResponseWriter, r *http.Request) bool {
	switch m.cfg.AuthMode {
	case "bearer":
		if r.Header.Get("Authorization") != "Bearer "+m.cfg.BearerToken {
			w.Header().Set("WWW-Authenticate", `Bearer realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthorized"))
			return false
		}
		return true
	case "oauth":
		m.mu.Lock()
		active := m.activeAccessToken
		m.mu.Unlock()
		if active == "" || r.Header.Get("Authorization") != "Bearer "+active {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata=%q, scope="mcp:read"`, m.prmURL(r)))
			w.WriteHeader(http.StatusUnauthorized)
			return false
		}
		return true
	default:
		return true
	}
}

func (m *MockOAuthMCPServer) injectPostAuthFault(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost || (!m.FailCallsWith401.Load() && !m.ResetNextCall.Load()) {
		return false
	}
	bodyBytes, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	if !bytes.Contains(bodyBytes, []byte(`"tools/call"`)) {
		return false
	}
	if m.FailCallsWith401.Load() {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("token revoked"))
		return true
	}
	if r.Header.Get("Mcp-Session-Id") != "" && m.ResetNextCall.CompareAndSwap(true, false) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"session expired"}}`))
		return true
	}
	return false
}

func (m *MockOAuthMCPServer) handlePRM(w http.ResponseWriter, r *http.Request) {
	resource := m.Endpoint()
	if r.URL.Path == "/.well-known/oauth-protected-resource" {
		resource = m.Server.URL
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"resource":              resource,
		"authorization_servers": []string{m.Server.URL},
		"scopes_supported":      []string{"mcp:read", "mcp:write"},
	})
}

func (m *MockOAuthMCPServer) handleASMetadata(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"issuer":                                         m.Server.URL,
		"authorization_endpoint":                         m.Server.URL + "/authorize",
		"token_endpoint":                                 m.Server.URL + "/token",
		"registration_endpoint":                          m.Server.URL + "/register",
		"jwks_uri":                                       m.Server.URL + "/jwks.json",
		"response_types_supported":                       []string{"code"},
		"grant_types_supported":                          []string{"authorization_code", "refresh_token"},
		"code_challenge_methods_supported":               []string{"S256"},
		"scopes_supported":                               []string{"mcp:read", "mcp:write", "offline_access"},
		"token_endpoint_auth_methods_supported":          []string{"none", "client_secret_post", "client_secret_basic"},
		"authorization_response_iss_parameter_supported": true,
	})
}

func (m *MockOAuthMCPServer) handleDCR(w http.ResponseWriter, r *http.Request) {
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

	m.DCRCalls.Add(1)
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

func (m *MockOAuthMCPServer) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	m.AuthorizeCalls.Add(1)
	m.mu.Lock()
	m.lastAuthParams = cloneURLValues(q)
	m.mu.Unlock()

	if m.cfg.HangAuthorize {
		w.WriteHeader(http.StatusOK)
		return
	}

	redirectURI := q.Get("redirect_uri")
	u, err := url.Parse(redirectURI)
	if redirectURI == "" || err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	state := q.Get("state")
	if m.cfg.TamperState {
		state = "tampered-state"
	}
	outQ := u.Query()
	if m.cfg.CallbackError != "" {
		outQ.Set("error", m.cfg.CallbackError)
		if m.cfg.CallbackErrorDesc != "" {
			outQ.Set("error_description", m.cfg.CallbackErrorDesc)
		}
		if state != "" {
			// Echo state on error redirects per RFC 6749 §4.1.2.1.
			outQ.Set("state", state)
		}
		u.RawQuery = outQ.Encode()
		//nolint:gosec // G710: mock OAuth authorization endpoint redirects to caller-supplied redirect_uri
		http.Redirect(w, r, u.String(), http.StatusFound)
		return
	}

	outQ.Set("state", state)
	outQ.Set("iss", m.Server.URL)

	if !m.cfg.OmitCode {
		code := "code-" + strconv.FormatInt(int64(m.tokenSeq.Add(1)), 10)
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
	//nolint:gosec // G710: mock OAuth authorization endpoint redirects to caller-supplied redirect_uri
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func (m *MockOAuthMCPServer) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	m.TokenCalls.Add(1)
	switch r.Form.Get("grant_type") {
	case "authorization_code":
		m.handleAuthCodeExchange(w, r)
	case "refresh_token":
		m.handleRefreshExchange(w, r)
	default:
		writeOAuthError(w, "unsupported_grant_type", "unsupported grant_type")
	}
}

func (m *MockOAuthMCPServer) handleAuthCodeExchange(w http.ResponseWriter, r *http.Request) {
	code := r.Form.Get("code")
	m.mu.Lock()
	issued, ok := m.issuedCodes[code]
	delete(m.issuedCodes, code)
	m.mu.Unlock()
	if !ok {
		writeOAuthError(w, "invalid_grant", "unknown authorization code")
		return
	}

	clientID, clientSecret := extractClientCreds(r)
	if clientID != issued.clientID {
		writeOAuthError(w, "invalid_client", "client_id mismatch")
		return
	}
	if m.cfg.ExpectedClientID != "" && clientID != m.cfg.ExpectedClientID {
		writeOAuthError(w, "invalid_client", "unexpected client_id")
		return
	}
	if m.cfg.ExpectedClientSecret != "" && clientSecret != m.cfg.ExpectedClientSecret {
		writeOAuthError(w, "invalid_client", "client_secret mismatch")
		return
	}
	if oauth2.S256ChallengeFromVerifier(r.Form.Get("code_verifier")) != issued.codeChallenge {
		writeOAuthError(w, "invalid_grant", "PKCE S256 verification failed")
		return
	}
	if r.Form.Get("resource") != issued.resource {
		writeOAuthError(w, "invalid_target", "resource mismatch")
		return
	}

	seq := strconv.FormatInt(int64(m.tokenSeq.Add(1)), 10)
	accessTok := "access-secret-tok-" + seq
	refreshTok := "refresh-secret-tok-" + seq
	m.mu.Lock()
	m.activeAccessToken = accessTok
	m.activeRefreshToken = refreshTok
	m.activeResource = issued.resource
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

func (m *MockOAuthMCPServer) handleRefreshExchange(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.lastRefreshParams = cloneURLValues(r.Form)
	wantRefresh := m.activeRefreshToken
	wantResource := m.activeResource
	m.mu.Unlock()

	if m.RevokeRefresh.Load() {
		writeOAuthError(w, "invalid_grant", "refresh token revoked")
		return
	}
	if wantRefresh == "" || r.Form.Get("refresh_token") != wantRefresh {
		writeOAuthError(w, "invalid_grant", "unknown refresh token")
		return
	}
	if wantResource != "" && r.Form.Get("resource") != wantResource {
		writeOAuthError(w, "invalid_target", "resource mismatch")
		return
	}

	m.RefreshCalls.Add(1)
	seq := strconv.FormatInt(int64(m.tokenSeq.Add(1)), 10)
	accessTok := "rotated-access-tok-" + seq
	refreshTok := "rotated-refresh-tok-" + seq
	m.SetTokens(accessTok, refreshTok)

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

func writeOAuthError(w http.ResponseWriter, code, desc string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":             code,
		"error_description": desc,
	})
}

func cloneURLValues(in url.Values) url.Values {
	if in == nil {
		return nil
	}
	out := make(url.Values, len(in))
	for k, v := range in {
		out[k] = slices.Clone(v)
	}
	return out
}

func fetchURL(client *http.Client, rawURL string) (int, string, error) {
	if client == nil {
		client = http.DefaultClient
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(data), nil
}
