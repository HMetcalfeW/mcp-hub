package auth

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"html"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	defaultCallbackTimeout      = 3 * time.Minute
	defaultLoginHTTPTimeout     = 30 * time.Second
	callbackHeaderReadTimeout   = 10 * time.Second
	callbackShutdownGracePeriod = 2 * time.Second
	browserLaunchTimeout        = 10 * time.Second
	maxCallbackErrorBytes       = 64
	maxCallbackErrorDescBytes   = 256
)

// LoginOptions configures the interactive OAuth 2.1 loopback login flow.
type LoginOptions struct {
	secretive
	Server          string
	TokenKey        string // optional storage key in Store; defaults to Server when empty
	DisplayServer   string // optional human-facing server name for prompts/errors; defaults to Server
	Endpoint        string
	Store           Store
	ClientID        string
	ClientSecret    string
	NoBrowser       bool
	NoConsentPrompt bool                                           // add no prompt=consent to a request for offline_access
	OpenBrowser     func(ctx context.Context, rawURL string) error // optional override; default OS open/xdg-open
	PromptOut       io.Writer                                      // default io.Discard
	HTTPClient      *http.Client
	CallbackTimeout time.Duration // default 3m
	Logger          *slog.Logger
	ErrorLog        *log.Logger // the callback server's own errors; default discards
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

	cbServer, err := startCallbackServer(ctx, resolved.errorLog)
	if err != nil {
		return nil, err
	}
	defer cbServer.Close()

	state := &loginState{}
	acHandler, err := buildAuthorizationCodeHandler(resolved, cbServer, state)
	if err != nil {
		return nil, err
	}

	res, fallbackSSE, err := probeStreamableLogin(ctx, resolved, acHandler, state)
	if err != nil {
		return nil, err
	}
	if fallbackSSE {
		return probeSSELogin(ctx, resolved, acHandler, state)
	}
	return res, nil
}

func probeStreamableLogin(
	ctx context.Context,
	resolved *resolvedLoginOpts,
	acHandler *mcpauth.AuthorizationCodeHandler,
	state *loginState,
) (*LoginResult, bool, error) {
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
		client:      resolved.oauthClient,
		server:      resolved.displayServer,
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
		return loginResultFromRecord(resolved.server, rec), false, nil
	}
	if authErr := wrappedHandler.authErr(); authErr != nil {
		return nil, false, redactErrorURLs(authErr, resolved.endpoint)
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if observer.sawFallbackStatus.Load() {
		return nil, true, nil
	}
	return nil, false, classifyUnchallengedLogin(resolved.displayServer, resolved.endpoint, observer, connectErr)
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
	// Wait out a refresh in flight. Sign-out still happens when the wait fails.
	if locker, ok := store.(keyLocker); ok {
		ctx, cancel := context.WithTimeout(context.Background(), lockWait)
		defer cancel()
		if unlock, err := locker.lockKey(ctx, server); err == nil {
			defer unlock()
		}
	}
	return store.Delete(server)
}

type resolvedLoginOpts struct {
	secretive
	server          string
	tokenKey        string
	displayServer   string
	endpoint        string
	store           Store
	clientID        string
	clientSecret    string
	noBrowser       bool
	noConsentPrompt bool
	openBrowser     func(ctx context.Context, rawURL string) error
	promptOut       io.Writer
	oauthClient     *http.Client
	callbackTimeout time.Duration
	logger          *slog.Logger
	errorLog        *log.Logger
}

func resolveLoginOptions(opts LoginOptions) (*resolvedLoginOpts, error) {
	server, clientID, err := validateLoginOptions(opts)
	if err != nil {
		return nil, err
	}
	tokenKey := strings.TrimSpace(opts.TokenKey)
	if tokenKey == "" {
		tokenKey = server
	}
	displayServer := strings.TrimSpace(opts.DisplayServer)
	if displayServer == "" {
		displayServer = server
	}

	promptOut := opts.PromptOut
	if promptOut == nil {
		promptOut = io.Discard
	}
	timeout := opts.CallbackTimeout
	if timeout <= 0 {
		timeout = defaultCallbackTimeout
	}
	logger := hublog.Or(opts.Logger)
	errorLog := opts.ErrorLog
	if errorLog == nil {
		errorLog = log.New(io.Discard, "", 0)
	}
	openBrowser := opts.OpenBrowser
	if openBrowser == nil {
		openBrowser = openBrowserDefault
	}

	return &resolvedLoginOpts{
		server:          server,
		tokenKey:        tokenKey,
		displayServer:   displayServer,
		endpoint:        opts.Endpoint,
		store:           opts.Store,
		clientID:        clientID,
		clientSecret:    opts.ClientSecret,
		noBrowser:       opts.NoBrowser,
		noConsentPrompt: opts.NoConsentPrompt,
		openBrowser:     openBrowser,
		promptOut:       promptOut,
		oauthClient:     cloneLoginHTTPClient(opts.HTTPClient),
		callbackTimeout: timeout,
		logger:          logger,
		errorLog:        errorLog,
	}, nil
}

func validateLoginOptions(opts LoginOptions) (server, clientID string, err error) {
	server = strings.TrimSpace(opts.Server)
	if server == "" {
		return "", "", errors.New("server name is required")
	}
	if err := netutil.ValidateHTTPURL(opts.Endpoint); err != nil {
		return "", "", fmt.Errorf("invalid endpoint URL: %w", err)
	}
	if opts.Store == nil {
		return "", "", errors.New("token store is required")
	}
	clientID = strings.TrimSpace(opts.ClientID)
	if opts.ClientSecret != "" && clientID == "" {
		return "", "", errors.New("client_secret requires client_id")
	}
	return server, clientID, nil
}

func cloneLoginHTTPClient(base *http.Client) *http.Client {
	return cloneIsolatedHTTPClient(base, defaultLoginHTTPTimeout, false)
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
	if args == nil {
		return nil, errors.New("authorization request is missing URL")
	}
	parsed, err := url.Parse(args.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid authorization URL %q", redactEndpointURL(args.URL))
	}
	q := parsed.Query()
	oauthState := q.Get("state")
	if oauthState == "" {
		return nil, errors.New("authorization URL missing required state parameter")
	}
	if res := q.Get("resource"); res != "" {
		state.setResource(res)
	}
	cbServer.SetExpectedState(oauthState)

	// Discovery and registration are over, and the requests left are token
	// requests: they stay on their origin, like a refresh. Set any earlier, this
	// would replace the checks go-sdk makes on a discovery redirect.
	opts.oauthClient.CheckRedirect = followWithinOrigin

	// An OpenID Connect provider may drop offline_access, and with it the refresh
	// token, unless the request asks for consent (Core 1.0, section 11).
	authURL := args.URL
	askConsent := !opts.noConsentPrompt && !q.Has("prompt") &&
		slices.Contains(strings.Fields(q.Get("scope")), "offline_access")
	if askConsent {
		authURL += "&prompt=consent"
	}

	_, _ = fmt.Fprintf(opts.promptOut, "Open the following URL to authenticate %q:\n%s\n", opts.displayServer, authURL)
	if !opts.noBrowser {
		if err := opts.openBrowser(ctx, authURL); err != nil {
			opts.logger.Warn("failed to open browser automatically; open printed URL manually",
				"func", "auth.fetchAuthorizationCode",
				"server", opts.displayServer,
				"err", err,
			)
			_, _ = fmt.Fprintf(opts.promptOut, "Could not open browser automatically (%v). Open the URL above manually.\n", err)
		}
	}

	result, err := cbServer.Wait(ctx, opts.callbackTimeout)
	// access_denied too: a server may send it when the person may not consent.
	if askConsent && errors.Is(err, errServerReturnedError) {
		err = fmt.Errorf("%w; hub added prompt=consent to the request: if that is the problem, try --no-consent-prompt", err)
	}
	return result, err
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

	state.setSavedRecord(rec)
	// The sign-in ends here: nothing is sent with this token.
	return oauth2.StaticTokenSource(tok), nil
}

func probeSSELogin(
	ctx context.Context,
	opts *resolvedLoginOpts,
	acHandler *mcpauth.AuthorizationCodeHandler,
	state *loginState,
) (*LoginResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, opts.endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build SSE OAuth probe request: %w", redactErrorURLs(err, opts.endpoint))
	}
	req.Header.Set("Accept", "text/event-stream")

	// As on the streamable probe, another origin does not get to say where to
	// sign in.
	probe := *opts.oauthClient
	probe.CheckRedirect = followWithinOrigin
	resp, err := probe.Do(req)
	if err != nil {
		return nil, fmt.Errorf("probe SSE endpoint %q: %w", originURL(opts.endpoint), redactErrorURLs(err, opts.endpoint))
	}

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		err := authorizeSignIn(ctx, acHandler, opts.oauthClient, req, resp)
		netutil.DrainAndClose(resp.Body, 0)
		if err != nil {
			return nil, redactErrorURLs(err, opts.endpoint)
		}
	case http.StatusForbidden:
		if !IsInsufficientScope(resp.Header) {
			netutil.DrainAndClose(resp.Body, 0)
			return nil, fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, opts.displayServer)
		}
		err := authorizeSignIn(ctx, acHandler, opts.oauthClient, req, resp)
		netutil.DrainAndClose(resp.Body, 0)
		if err != nil {
			return nil, redactErrorURLs(err, opts.endpoint)
		}
	case http.StatusOK:
		// Close without draining because an unauthenticated SSE stream can stay open indefinitely.
		_ = resp.Body.Close()
		return nil, fmt.Errorf("server %q did not require OAuth authentication (HTTP 200)", opts.displayServer)
	default:
		netutil.DrainAndClose(resp.Body, 4096)
		return nil, fmt.Errorf("server %q returned HTTP %d during OAuth discovery", opts.displayServer, resp.StatusCode)
	}

	if rec := state.savedRecord(); rec != nil {
		return loginResultFromRecord(opts.server, rec), nil
	}
	return nil, fmt.Errorf("OAuth authorization completed for %q without persisting a token", opts.displayServer)
}

func classifyUnchallengedLogin(server, endpoint string, observer *loginProbeRoundTripper, connectErr error) error {
	status := int(observer.lastStatus.Load())
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return fmt.Errorf("server %q did not require OAuth authentication (HTTP %d)", server, status)
	}
	if !observer.sawResponse.Load() && connectErr != nil {
		return fmt.Errorf("connect to %q: %w", originURL(endpoint), redactErrorURLs(connectErr, endpoint))
	}
	if connectErr != nil {
		return fmt.Errorf("oauth discovery for %q failed: %w", server, redactErrorURLs(connectErr, endpoint))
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

// authorizeSignIn is go-sdk's Authorize. go-sdk does not say why it passed over
// the resource metadata the server named, so after a failure that document is
// read again and its error is put in front. Not so when the sign-in server sent
// the error back: it was found, and the document had no part in its answer.
func authorizeSignIn(
	ctx context.Context,
	handler *mcpauth.AuthorizationCodeHandler,
	client *http.Client,
	req *http.Request,
	resp *http.Response,
) error {
	discovery := *client // the sign-in changes the redirect rule of client
	err := handler.Authorize(ctx, req, resp)
	if err == nil || ctx.Err() != nil || errors.Is(err, errServerReturnedError) {
		return err
	}
	// The one go-sdk takes: the first Bearer challenge that names a document,
	// else the first challenge that does.
	var named string
	challenges, _ := oauthex.ParseWWWAuthenticate(resp.Header.Values("WWW-Authenticate"))
	for _, c := range challenges {
		u := c.Params["resource_metadata"]
		if u != "" && c.Scheme == "bearer" {
			named = u
			break
		}
		if named == "" {
			named = u
		}
	}
	if named == "" {
		return err
	}
	_, readErr := oauthex.GetProtectedResourceMetadata(ctx, named, req.URL.String(), &discovery)
	cause := errors.Unwrap(readErr) // go-sdk's own text starts with the document's address
	// An interrupt during that read says nothing about the document.
	if cause == nil || ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("the resource metadata the server named cannot be used: %w; %w", metadataReason(cause), err)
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

// errSignedIn stops the probe once the token is saved. Login does not report it.
var errSignedIn = errors.New("signed in")

type loginOAuthHandler struct {
	inner       *mcpauth.AuthorizationCodeHandler
	client      *http.Client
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

	if !h.hasSaved() {
		if err := authorizeSignIn(ctx, h.inner, h.client, req, resp); err != nil {
			h.recordErr(err)
			h.cancelProbe()
			return err
		}
	}
	if !h.hasSaved() {
		return nil
	}
	// The sign-in is over. A nil return would have go-sdk send the request
	// again, and a second 401 would start another authorization, under the
	// redirect rule meant for token requests.
	h.cancelProbe()
	return errSignedIn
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

// errServerReturnedError marks what the authorization server sent to the
// callback, as opposed to a failure to wait for it.
var errServerReturnedError = errors.New("authorization server returned error")

type callbackPayload struct {
	secretive
	code  string
	state string
	iss   string
	err   error
}

type callbackServer struct {
	redirectURL string
	listenPort  string
	srv         *http.Server
	once        sync.Once
	ch          chan callbackPayload
	done        chan struct{}

	stateMu       sync.Mutex
	expectedState string
}

func startCallbackServer(ctx context.Context, errorLog *log.Logger) (*callbackServer, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen on loopback OAuth callback port: %w", err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		return nil, errors.New("loopback OAuth callback listener returned non-TCP address")
	}

	cb := &callbackServer{
		redirectURL: "http://" + ln.Addr().String() + "/callback",
		listenPort:  strconv.Itoa(tcpAddr.Port),
		ch:          make(chan callbackPayload, 1),
		done:        make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/callback", cb.handleCallback)
	cb.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: callbackHeaderReadTimeout,
		ErrorLog:          errorLog,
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

func (cb *callbackServer) SetExpectedState(state string) {
	cb.stateMu.Lock()
	cb.expectedState = state
	cb.stateMu.Unlock()
}

func (cb *callbackServer) matchesExpectedState(got string) bool {
	cb.stateMu.Lock()
	expected := cb.expectedState
	cb.stateMu.Unlock()
	if expected == "" || got == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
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
	if !isValidCallbackHost(r.Host, cb.listenPort) {
		writeCallbackHTML(w, http.StatusBadRequest, "Invalid request", "invalid OAuth callback host", "")
		return
	}

	q := r.URL.Query()
	if !cb.matchesExpectedState(q.Get("state")) {
		writeCallbackHTML(w, http.StatusBadRequest, "Authentication failed", "invalid or missing OAuth state parameter", "")
		return
	}

	rawErr := q.Get("error")
	code := q.Get("code")
	// Ignore stray local requests or browser prefetches missing both OAuth parameters
	// so they cannot permanently abort the in-flight login.
	if rawErr == "" && code == "" {
		writeCallbackHTML(w, http.StatusBadRequest, "Invalid callback", "Missing OAuth callback parameters.", "")
		return
	}
	if rawErr != "" {
		oauthErr := sanitizeCallbackText(rawErr, maxCallbackErrorBytes)
		if oauthErr == "" {
			oauthErr = "unknown_error"
		}
		desc := sanitizeCallbackText(q.Get("error_description"), maxCallbackErrorDescBytes)
		err := fmt.Errorf("%w %q", errServerReturnedError, oauthErr)
		if desc != "" {
			err = fmt.Errorf("%w %q: %s", errServerReturnedError, oauthErr, desc)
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

func isValidCallbackHost(hostHeader, listenPort string) bool {
	if listenPort == "" {
		return false
	}
	host, port, err := net.SplitHostPort(hostHeader)
	if err != nil || port != listenPort {
		return false
	}
	return host == "127.0.0.1" || strings.EqualFold(host, "localhost")
}

func sanitizeCallbackText(raw string, maxBytes int) string {
	if raw == "" || maxBytes <= 0 {
		return ""
	}

	var b strings.Builder
	b.Grow(min(len(raw), maxBytes))
	pendingSpace := false

	for _, r := range raw {
		switch {
		case r == '\t' || r == '\r' || r == '\n' || r == ' ':
			if b.Len() > 0 {
				pendingSpace = true
			}
		case r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f):
			continue
		default:
			rLen := utf8.RuneLen(r)
			needed := rLen
			if pendingSpace {
				needed++
			}
			if b.Len()+needed > maxBytes {
				return b.String()
			}
			if pendingSpace {
				b.WriteByte(' ')
				pendingSpace = false
			}
			b.WriteRune(r)
		}
	}
	return b.String()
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
	case "windows":
		// Not "cmd /c start": a shell would interpret the & in query strings.
		return "rundll32", []string{"url.dll,FileProtocolHandler", rawURL}, nil
	default:
		return "", nil, fmt.Errorf("automatic browser launch is not supported on %s", goos)
	}
}
