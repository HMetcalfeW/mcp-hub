package auth

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	defaultCallbackTimeout      = 3 * time.Minute
	defaultLoginHTTPTimeout     = 30 * time.Second
	callbackHeaderReadTimeout   = 10 * time.Second
	callbackShutdownGracePeriod = 2 * time.Second
	browserLaunchTimeout        = 10 * time.Second
)

// LoginOptions configures the interactive OAuth 2.1 loopback login flow.
type LoginOptions struct {
	Server          string
	TokenKey        string // optional storage key in Store; defaults to Server when empty
	Endpoint        string
	Store           Store
	ClientID        string
	ClientSecret    string
	NoBrowser       bool
	OpenBrowser     func(ctx context.Context, rawURL string) error // optional override; default OS open/xdg-open
	PromptOut       io.Writer                                      // default io.Discard
	HTTPClient      *http.Client
	CallbackTimeout time.Duration // default 3m
	Logger          *slog.Logger
}

// LoginResult summarizes the credentials persisted by Login.
type LoginResult struct {
	Server     string
	Endpoint   string
	Scopes     []string
	ExpiresAt  time.Time
	HasRefresh bool
}

// Login runs an interactive OAuth 2.1 authorization code + PKCE S256 login flow
// with an ephemeral loopback callback server and persists the token to opts.Store.
func Login(ctx context.Context, opts LoginOptions) (*LoginResult, error) {
	resolved, err := resolveLoginOptions(opts)
	if err != nil {
		return nil, err
	}
	defer resolved.oauthClient.CloseIdleConnections()

	cbServer, err := startCallbackServer(ctx)
	if err != nil {
		return nil, err
	}
	defer cbServer.Close()

	state := &loginState{}
	acHandler, err := buildAuthorizationCodeHandler(resolved, cbServer, state)
	if err != nil {
		return nil, err
	}

	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()

	observer := &loginProbeRoundTripper{base: resolved.oauthClient.Transport}
	if observer.base == nil {
		observer.base = http.DefaultTransport
	}
	probeClient := *resolved.oauthClient
	probeClient.Transport = observer

	wrappedHandler := &loginOAuthHandler{
		inner:       acHandler,
		server:      resolved.server,
		hasSaved:    state.hasSavedRecord,
		cancelProbe: cancelProbe,
	}

	transport := &mcp.StreamableClientTransport{
		Endpoint:             resolved.endpoint,
		HTTPClient:           &probeClient,
		OAuthHandler:         wrappedHandler,
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "mcp-hub", Version: "login"}, nil)
	session, connectErr := client.Connect(probeCtx, transport, nil)
	if session != nil {
		_ = session.Close()
	}

	if rec := state.savedRecord(); rec != nil {
		return loginResultFromRecord(resolved.server, rec), nil
	}
	if authErr := wrappedHandler.authErr(); authErr != nil {
		return nil, authErr
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	if observer.sawFallbackStatus.Load() {
		return probeSSELogin(ctx, resolved, acHandler, state)
	}
	return nil, classifyUnchallengedLogin(resolved.server, resolved.endpoint, observer, connectErr)
}

// Logout removes the stored OAuth token for server from store.
func Logout(store Store, server string) error {
	if store == nil {
		return errors.New("token store is required")
	}
	server = strings.TrimSpace(server)
	if server == "" {
		return errors.New("server name is required")
	}
	return store.Delete(server)
}

type resolvedLoginOpts struct {
	server          string
	tokenKey        string
	endpoint        string
	store           Store
	clientID        string
	clientSecret    string
	noBrowser       bool
	openBrowser     func(ctx context.Context, rawURL string) error
	promptOut       io.Writer
	oauthClient     *http.Client
	callbackTimeout time.Duration
	logger          *slog.Logger
}

func resolveLoginOptions(opts LoginOptions) (*resolvedLoginOpts, error) {
	server := strings.TrimSpace(opts.Server)
	if server == "" {
		return nil, errors.New("server name is required")
	}
	tokenKey := strings.TrimSpace(opts.TokenKey)
	if tokenKey == "" {
		tokenKey = server
	}
	if err := netutil.ValidateHTTPURL(opts.Endpoint); err != nil {
		return nil, fmt.Errorf("invalid endpoint URL: %w", err)
	}
	if opts.Store == nil {
		return nil, errors.New("token store is required")
	}
	clientID := strings.TrimSpace(opts.ClientID)
	if opts.ClientSecret != "" && clientID == "" {
		return nil, errors.New("client_secret requires client_id")
	}

	promptOut := opts.PromptOut
	if promptOut == nil {
		promptOut = io.Discard
	}
	timeout := opts.CallbackTimeout
	if timeout <= 0 {
		timeout = defaultCallbackTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	openBrowser := opts.OpenBrowser
	if openBrowser == nil {
		openBrowser = openBrowserDefault
	}

	return &resolvedLoginOpts{
		server:          server,
		tokenKey:        tokenKey,
		endpoint:        opts.Endpoint,
		store:           opts.Store,
		clientID:        clientID,
		clientSecret:    opts.ClientSecret,
		noBrowser:       opts.NoBrowser,
		openBrowser:     openBrowser,
		promptOut:       promptOut,
		oauthClient:     cloneLoginHTTPClient(opts.HTTPClient),
		callbackTimeout: timeout,
		logger:          logger,
	}, nil
}

func cloneLoginHTTPClient(base *http.Client) *http.Client {
	if base == nil {
		return &http.Client{Timeout: defaultLoginHTTPTimeout}
	}
	cp := *base
	if t, ok := base.Transport.(*http.Transport); ok && t != nil {
		cp.Transport = t.Clone()
	}
	if cp.Timeout <= 0 {
		cp.Timeout = defaultLoginHTTPTimeout
	}
	return &cp
}

type loginState struct {
	mu       sync.Mutex
	resource string
	saved    *TokenRecord
}

func (s *loginState) setResource(res string) {
	s.mu.Lock()
	s.resource = res
	s.mu.Unlock()
}

func (s *loginState) getResource() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resource
}

func (s *loginState) setSavedRecord(rec TokenRecord) {
	cp := rec.Clone()
	s.mu.Lock()
	s.saved = &cp
	s.mu.Unlock()
}

func (s *loginState) savedRecord() *TokenRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saved == nil {
		return nil
	}
	cp := s.saved.Clone()
	return &cp
}

func (s *loginState) hasSavedRecord() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saved != nil
}

func buildAuthorizationCodeHandler(opts *resolvedLoginOpts, cbServer *callbackServer, state *loginState) (*mcpauth.AuthorizationCodeHandler, error) {
	cfg := &mcpauth.AuthorizationCodeHandlerConfig{
		RedirectURL:           cbServer.RedirectURL(),
		RequestRefreshToken:   true,
		AcceptUnadvertisedIss: true,
		Client:                opts.oauthClient,
		DynamicClientRegistrationConfig: &mcpauth.DynamicClientRegistrationConfig{
			Metadata: &oauthex.ClientRegistrationMetadata{
				RedirectURIs:            []string{cbServer.RedirectURL()},
				GrantTypes:              []string{"authorization_code", "refresh_token"},
				ResponseTypes:           []string{"code"},
				TokenEndpointAuthMethod: "none",
				ClientName:              "mcp-hub",
			},
		},
		AuthorizationCodeFetcher: func(fetchCtx context.Context, args *mcpauth.AuthorizationArgs) (*mcpauth.AuthorizationResult, error) {
			return fetchAuthorizationCode(fetchCtx, opts, cbServer, state, args)
		},
		NewTokenSource: func(_ context.Context, oauthCfg *oauth2.Config, tok *oauth2.Token) (oauth2.TokenSource, error) {
			return persistLoginToken(opts, state, oauthCfg, tok)
		},
	}

	if opts.clientID != "" {
		prereg := &oauthex.ClientCredentials{ClientID: opts.clientID}
		if opts.clientSecret != "" {
			prereg.ClientSecretAuth = &oauthex.ClientSecretAuth{ClientSecret: opts.clientSecret}
		}
		cfg.PreregisteredClient = prereg
	}

	return mcpauth.NewAuthorizationCodeHandler(cfg)
}

func fetchAuthorizationCode(
	ctx context.Context,
	opts *resolvedLoginOpts,
	cbServer *callbackServer,
	state *loginState,
	args *mcpauth.AuthorizationArgs,
) (*mcpauth.AuthorizationResult, error) {
	if parsed, err := url.Parse(args.URL); err == nil {
		if res := parsed.Query().Get("resource"); res != "" {
			state.setResource(res)
		}
	}

	_, _ = fmt.Fprintf(opts.promptOut, "Open the following URL to authenticate %q:\n%s\n", opts.server, args.URL)
	if !opts.noBrowser {
		if err := opts.openBrowser(ctx, args.URL); err != nil {
			opts.logger.Warn("failed to open browser automatically; open printed URL manually",
				"func", "auth.fetchAuthorizationCode",
				"server", opts.server,
				"err", err,
			)
			_, _ = fmt.Fprintf(opts.promptOut, "Could not open browser automatically (%v). Open the URL above manually.\n", err)
		}
	}

	return cbServer.Wait(ctx, opts.callbackTimeout)
}

func persistLoginToken(
	opts *resolvedLoginOpts,
	state *loginState,
	oauthCfg *oauth2.Config,
	tok *oauth2.Token,
) (oauth2.TokenSource, error) {
	scopes := slices.Clone(oauthCfg.Scopes)
	if rawScope, ok := tok.Extra("scope").(string); ok && strings.TrimSpace(rawScope) != "" {
		scopes = strings.Fields(rawScope)
	}

	rec := TokenRecord{
		Server:       opts.tokenKey,
		Endpoint:     opts.endpoint,
		Token:        cloneToken(tok),
		ClientID:     oauthCfg.ClientID,
		ClientSecret: oauthCfg.ClientSecret,
		AuthURL:      oauthCfg.Endpoint.AuthURL,
		TokenURL:     oauthCfg.Endpoint.TokenURL,
		AuthStyle:    oauthCfg.Endpoint.AuthStyle,
		Scopes:       scopes,
		Resource:     state.getResource(),
		UpdatedAt:    time.Now().UTC(),
	}
	if err := opts.store.Put(rec); err != nil {
		return nil, fmt.Errorf("persist OAuth token: %w", err)
	}

	ts, err := newPersistingTokenSourceWithClient(opts.store, rec, opts.oauthClient, opts.logger, opts.server, nil)
	if err != nil {
		return nil, err
	}
	state.setSavedRecord(rec)
	return ts, nil
}

func probeSSELogin(
	ctx context.Context,
	opts *resolvedLoginOpts,
	acHandler *mcpauth.AuthorizationCodeHandler,
	state *loginState,
) (*LoginResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, opts.endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build SSE OAuth probe request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := opts.oauthClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("probe SSE endpoint %q: %w", opts.endpoint, err)
	}

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		if err := acHandler.Authorize(ctx, req, resp); err != nil {
			return nil, err
		}
	case http.StatusForbidden:
		if !IsInsufficientScope(resp.Header) {
			netutil.DrainAndClose(resp.Body, 0)
			return nil, fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, opts.server)
		}
		if err := acHandler.Authorize(ctx, req, resp); err != nil {
			return nil, err
		}
	case http.StatusOK:
		// Close without draining because an unauthenticated SSE stream can stay open indefinitely.
		_ = resp.Body.Close()
		return nil, fmt.Errorf("server %q did not require OAuth authentication (HTTP 200)", opts.server)
	default:
		netutil.DrainAndClose(resp.Body, 4096)
		return nil, fmt.Errorf("server %q returned HTTP %d during OAuth discovery", opts.server, resp.StatusCode)
	}

	if rec := state.savedRecord(); rec != nil {
		return loginResultFromRecord(opts.server, rec), nil
	}
	return nil, fmt.Errorf("OAuth authorization completed for %q without persisting a token", opts.server)
}

func classifyUnchallengedLogin(server, endpoint string, observer *loginProbeRoundTripper, connectErr error) error {
	status := int(observer.lastStatus.Load())
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return fmt.Errorf("server %q did not require OAuth authentication (HTTP %d)", server, status)
	}
	if !observer.sawResponse.Load() && connectErr != nil {
		return fmt.Errorf("connect to %q: %w", endpoint, connectErr)
	}
	if connectErr != nil {
		return fmt.Errorf("oauth discovery for %q failed: %w", server, connectErr)
	}
	return fmt.Errorf("server %q did not require OAuth authentication", server)
}

func loginResultFromRecord(server string, rec *TokenRecord) *LoginResult {
	res := &LoginResult{
		Server:   server,
		Endpoint: rec.Endpoint,
		Scopes:   slices.Clone(rec.Scopes),
	}
	if rec.Token != nil {
		res.ExpiresAt = rec.Token.Expiry
		res.HasRefresh = rec.Token.RefreshToken != ""
	}
	return res
}

type loginProbeRoundTripper struct {
	base              http.RoundTripper
	sawFallbackStatus atomic.Bool
	sawResponse       atomic.Bool
	lastStatus        atomic.Int32
}

func (rt *loginProbeRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	rt.sawResponse.Store(true)
	rt.lastStatus.Store(int32(resp.StatusCode)) //nolint:gosec // G115: HTTP status codes are bounded 3-digit values
	if req.Method == http.MethodPost {
		switch resp.StatusCode {
		case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed:
			rt.sawFallbackStatus.Store(true)
		}
	}
	return resp, nil
}

type loginOAuthHandler struct {
	inner       *mcpauth.AuthorizationCodeHandler
	server      string
	hasSaved    func() bool
	cancelProbe context.CancelFunc

	mu  sync.Mutex
	err error
}

func (h *loginOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	return h.inner.TokenSource(ctx)
}

func (h *loginOAuthHandler) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error {
	if resp != nil && resp.StatusCode == http.StatusForbidden && !IsInsufficientScope(resp.Header) {
		netutil.DrainAndClose(resp.Body, 0)
		err := fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, h.server)
		h.recordErr(err)
		h.cancelProbe()
		return err
	}

	err := h.inner.Authorize(ctx, req, resp)
	if err != nil {
		h.recordErr(err)
		h.cancelProbe()
		return err
	}
	if h.hasSaved() {
		// Cancel the probe context once the token is persisted so StreamableClientTransport
		// does not perform a follow-up MCP initialize handshake during `hub login`.
		h.cancelProbe()
	}
	return nil
}

func (h *loginOAuthHandler) recordErr(err error) {
	h.mu.Lock()
	if h.err == nil {
		h.err = err
	}
	h.mu.Unlock()
}

func (h *loginOAuthHandler) authErr() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.err
}

type callbackPayload struct {
	code  string
	state string
	iss   string
	err   error
}

type callbackServer struct {
	redirectURL string
	srv         *http.Server
	once        sync.Once
	ch          chan callbackPayload
	done        chan struct{}
}

func startCallbackServer(ctx context.Context) (*callbackServer, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen on loopback OAuth callback port: %w", err)
	}

	cb := &callbackServer{
		redirectURL: "http://" + ln.Addr().String() + "/callback",
		ch:          make(chan callbackPayload, 1),
		done:        make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/callback", cb.handleCallback)
	cb.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: callbackHeaderReadTimeout,
	}

	go func() {
		defer close(cb.done)
		if serveErr := cb.srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			cb.deliver(callbackPayload{err: fmt.Errorf("OAuth callback server failed: %w", serveErr)})
		}
	}()

	return cb, nil
}

func (cb *callbackServer) RedirectURL() string {
	return cb.redirectURL
}

func (cb *callbackServer) handleCallback(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		setCallbackSecurityHeaders(w.Header())
		w.Header().Set("Allow", http.MethodGet)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusMethodNotAllowed)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, "method not allowed\n")
		}
		return
	}

	q := r.URL.Query()
	oauthErr := q.Get("error")
	code := q.Get("code")
	// Ignore stray local requests or browser prefetches missing both OAuth parameters
	// so they cannot permanently abort the in-flight login.
	if oauthErr == "" && code == "" {
		writeCallbackHTML(w, http.StatusBadRequest, "Invalid callback", "Missing OAuth callback parameters.", "")
		return
	}
	if oauthErr != "" {
		desc := q.Get("error_description")
		err := fmt.Errorf("authorization server returned error %q", oauthErr)
		if desc != "" {
			err = fmt.Errorf("authorization server returned error %q: %s", oauthErr, desc)
		}
		cb.deliver(callbackPayload{err: err})
		writeCallbackHTML(w, http.StatusBadRequest, "Authentication failed", oauthErr, desc)
		return
	}

	cb.deliver(callbackPayload{
		code:  code,
		state: q.Get("state"),
		iss:   q.Get("iss"),
	})
	writeCallbackHTML(w, http.StatusOK, "Authentication complete", "You may close this window and return to mcp-hub.", "")
}

func (cb *callbackServer) deliver(payload callbackPayload) {
	cb.once.Do(func() {
		cb.ch <- payload
	})
}

func (cb *callbackServer) Wait(ctx context.Context, timeout time.Duration) (*mcpauth.AuthorizationResult, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case payload := <-cb.ch:
		if payload.err != nil {
			return nil, payload.err
		}
		return &mcpauth.AuthorizationResult{
			Code:  payload.code,
			State: payload.state,
			Iss:   payload.iss,
		}, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("authorization canceled: %w", ctx.Err())
	case <-timer.C:
		return nil, fmt.Errorf("timed out waiting for OAuth callback after %s", timeout)
	}
}

func (cb *callbackServer) Close() {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), callbackShutdownGracePeriod)
	defer cancel()
	_ = cb.srv.Shutdown(shutdownCtx)
	<-cb.done
}

func setCallbackSecurityHeaders(h http.Header) {
	h.Set("Cache-Control", "no-store")
	h.Set("Pragma", "no-cache")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'")
}

func writeCallbackHTML(w http.ResponseWriter, status int, title, primary, detail string) {
	setCallbackSecurityHeaders(w.Header())
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)

	var body strings.Builder
	body.WriteString("<!doctype html><html><head><meta charset=\"utf-8\"><title>")
	body.WriteString(html.EscapeString(title))
	body.WriteString("</title></head><body><h1>")
	body.WriteString(html.EscapeString(title))
	body.WriteString("</h1><p>")
	body.WriteString(html.EscapeString(primary))
	body.WriteString("</p>")
	if detail != "" {
		body.WriteString("<p>")
		body.WriteString(html.EscapeString(detail))
		body.WriteString("</p>")
	}
	body.WriteString("</body></html>\n")
	_, _ = io.WriteString(w, body.String())
}

func openBrowserDefault(ctx context.Context, rawURL string) error {
	name, args, err := browserCommandForOS(runtime.GOOS, rawURL)
	if err != nil {
		return err
	}
	launchCtx, cancel := context.WithTimeout(ctx, browserLaunchTimeout)
	defer cancel()

	//nolint:gosec // G204: browser launcher binary is fixed by OS and rawURL is validated by netutil.ValidateHTTPURL
	cmd := exec.CommandContext(launchCtx, name, args...)
	return cmd.Run()
}

func browserCommandForOS(goos, rawURL string) (string, []string, error) {
	if err := netutil.ValidateHTTPURL(rawURL); err != nil {
		// Omit rawURL so embedded credentials or query tokens never reach errors or logs.
		return "", nil, fmt.Errorf("refusing to open URL in browser: %w", err)
	}

	switch goos {
	case "darwin":
		return "open", []string{rawURL}, nil
	case "linux":
		return "xdg-open", []string{rawURL}, nil
	default:
		return "", nil, fmt.Errorf("automatic browser launch is not supported on %s", goos)
	}
}
