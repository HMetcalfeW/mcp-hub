package pool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

const (
	mcpSessionIDHeader     = "Mcp-Session-Id"
	streamableMaxRetries   = 2
	maxAuthErrorDrainBytes = 64 << 10
)

type httpStatusObserver struct {
	server   string
	endpoint string
	authMode string
	authEnv  string

	connected    atomic.Bool
	sessionReset atomic.Bool

	mu                       sync.Mutex
	cancelProbe              context.CancelFunc
	sawStreamableUnsupported bool
	authErr                  error
}

func newHTTPStatusObserver(spec UpstreamSpec, cancelProbe context.CancelFunc) *httpStatusObserver {
	return &httpStatusObserver{
		server:      spec.Name,
		endpoint:    spec.URL,
		authMode:    spec.Auth,
		authEnv:     spec.AuthEnv,
		cancelProbe: cancelProbe,
	}
}

func (o *httpStatusObserver) markConnected() {
	o.connected.Store(true)
}

func (o *httpStatusObserver) isConnecting() bool {
	return !o.connected.Load()
}

func (o *httpStatusObserver) recordAuthError(err error) {
	if err == nil {
		return
	}
	o.mu.Lock()
	if o.authErr == nil {
		o.authErr = err
	}
	cancel := o.cancelProbe
	o.mu.Unlock()

	if o.isConnecting() && cancel != nil {
		cancel()
	}
}

func (o *httpStatusObserver) AuthErr() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.authErr
}

func (o *httpStatusObserver) recordPostStatus(statusCode int) {
	o.mu.Lock()
	o.sawStreamableUnsupported = isStreamableUnsupportedStatus(statusCode)
	o.mu.Unlock()
}

func (o *httpStatusObserver) resetStreamableUnsupported() {
	o.mu.Lock()
	o.sawStreamableUnsupported = false
	o.mu.Unlock()
}

func (o *httpStatusObserver) ShouldFallbackToSSE() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.sawStreamableUnsupported && o.authErr == nil
}

func (o *httpStatusObserver) markSessionReset() {
	o.sessionReset.Store(true)
}

func (o *httpStatusObserver) SessionReset() bool {
	return o.sessionReset.Load()
}

func (o *httpStatusObserver) classifyAuthStatus(resp *http.Response) error {
	hint := o.authHint()
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return auth.NewAuthRequiredError(
			o.server,
			o.endpoint,
			hint,
			"upstream server returned HTTP 401 Unauthorized",
		)
	case http.StatusForbidden:
		if hasInsufficientScope(resp.Header) {
			return auth.NewAuthRequiredError(
				o.server,
				o.endpoint,
				hint,
				"upstream server requires additional OAuth scopes (insufficient_scope)",
			)
		}
		return fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", auth.ErrForbidden, o.server)
	default:
		return nil
	}
}

func (o *httpStatusObserver) authHint() string {
	switch o.authMode {
	case AuthBearer:
		if o.authEnv != "" {
			return "set environment variable " + o.authEnv
		}
		return "configure auth_env for bearer authentication"
	case AuthOAuth:
		return "run `hub login " + o.server + "`"
	default:
		return "configure authentication or run `hub login " + o.server + "`"
	}
}

type observingRoundTripper struct {
	base          http.RoundTripper
	observer      *httpStatusObserver
	delegateOAuth bool
}

func (rt *observingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.observer.isConnecting() {
		if authErr := rt.observer.AuthErr(); authErr != nil {
			return nil, authErr
		}
		if ctxErr := req.Context().Err(); ctxErr != nil {
			return nil, ctxErr
		}
	}

	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		if rt.observer.isConnecting() {
			rt.observer.resetStreamableUnsupported()
		}
		if isAuthError(err) {
			rt.observer.recordAuthError(err)
		}
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		if !rt.delegateOAuth {
			authErr := rt.observer.classifyAuthStatus(resp)
			if resp.Body != nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAuthErrorDrainBytes))
				_ = resp.Body.Close()
			}
			rt.observer.recordAuthError(authErr)
			return nil, authErr
		}
		return resp, nil
	}

	if rt.observer.isConnecting() {
		if req.Method == http.MethodPost {
			rt.observer.recordPostStatus(resp.StatusCode)
		}
		return resp, nil
	}

	// Post-connect HTTP 404s indicate an expired server session on both Streamable HTTP
	// (including JSON-RPC 404 responses that bypass go-sdk ErrSessionMissing) and legacy SSE
	// message POSTs (which do not carry an Mcp-Session-Id header).
	if resp.StatusCode == http.StatusNotFound &&
		(req.Method == http.MethodPost ||
			(req.Method != http.MethodDelete && req.Header.Get(mcpSessionIDHeader) != "")) {
		rt.observer.markSessionReset()
	}
	return resp, nil
}

type observingOAuthHandler struct {
	inner    mcpauth.OAuthHandler
	observer *httpStatusObserver
}

var _ mcpauth.OAuthHandler = (*observingOAuthHandler)(nil)

func (h *observingOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	if h.observer.isConnecting() {
		if authErr := h.observer.AuthErr(); authErr != nil {
			return nil, authErr
		}
	}
	ts, err := h.inner.TokenSource(ctx)
	if err != nil {
		if isAuthError(err) {
			h.observer.recordAuthError(err)
		}
		return nil, err
	}
	if ts == nil {
		return nil, nil
	}
	return &observingTokenSource{inner: ts, observer: h.observer}, nil
}

func (h *observingOAuthHandler) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error {
	err := h.inner.Authorize(ctx, req, resp)
	if err != nil && isAuthError(err) {
		h.observer.recordAuthError(err)
	}
	return err
}

type observingTokenSource struct {
	inner    oauth2.TokenSource
	observer *httpStatusObserver
}

func (s *observingTokenSource) Token() (*oauth2.Token, error) {
	if s.observer.isConnecting() {
		if authErr := s.observer.AuthErr(); authErr != nil {
			return nil, authErr
		}
	}
	tok, err := s.inner.Token()
	if err != nil && isAuthError(err) {
		s.observer.recordAuthError(err)
	}
	return tok, err
}

type httpConnectResult struct {
	session   *mcp.ClientSession
	observer  *httpStatusObserver
	closeIdle func()
}

func connectHTTP(ctx context.Context, spec UpstreamSpec, opts resolvedOptions) (*Upstream, error) {
	tracker := newProgressTracker(spec.Name, opts.logger)
	res, err := connectHTTPSession(ctx, spec, opts, tracker)
	if err != nil {
		return nil, err
	}

	res.observer.markConnected()
	tools, err := listTools(ctx, res.session, opts.listToolsTimeout)
	if err != nil {
		_ = res.session.Close()
		if res.closeIdle != nil {
			res.closeIdle()
		}
		if authErr := resolveAuthError(res.observer.AuthErr(), err); authErr != nil {
			return nil, authErr
		}
		if errors.Is(err, mcp.ErrSessionMissing) || res.observer.SessionReset() {
			return nil, fmt.Errorf("%w: list tools for upstream %s: %w", ErrSessionReset, spec.Name, err)
		}
		return nil, fmt.Errorf("list tools for upstream %s: %w", spec.Name, err)
	}

	u := &Upstream{
		spec:              spec,
		session:           res.session,
		pgid:              0,
		terminateDuration: opts.terminateDuration,
		listToolsTimeout:  opts.listToolsTimeout,
		logger:            opts.logger,
		httpObserver:      res.observer,
		httpCloseIdle:     res.closeIdle,
		progress:          tracker,
		sem:               make(chan struct{}, spec.MaxInflight),
		tools:             tools,
		done:              make(chan struct{}),
	}
	u.healthy.Store(true)
	return u, nil
}

func connectHTTPSession(
	ctx context.Context,
	spec UpstreamSpec,
	opts resolvedOptions,
	tracker *progressTracker,
) (*httpConnectResult, error) {
	connectCtx, cancelConnect := context.WithTimeout(ctx, opts.connectTimeout)
	defer cancelConnect()

	rawOAuth := buildOAuthHandler(spec, opts)
	res, observer, err := connectStreamableHTTP(connectCtx, spec, opts, tracker, rawOAuth)
	if err == nil {
		return res, nil
	}
	if nonFallbackErr := streamableFailureWithoutFallback(connectCtx, spec.Name, observer, err); nonFallbackErr != nil {
		if closeOAuth := oauthCloseIdleFunc(rawOAuth); closeOAuth != nil {
			closeOAuth()
		}
		return nil, nonFallbackErr
	}

	opts.logger.Info("streamable HTTP unsupported; falling back to legacy SSE transport",
		"func", "pool.connectHTTPSession",
		"server", spec.Name,
		"error", err,
	)
	return connectLegacySSE(connectCtx, spec, opts, tracker, rawOAuth)
}

func streamableFailureWithoutFallback(
	connectCtx context.Context,
	serverName string,
	observer *httpStatusObserver,
	err error,
) error {
	if authErr := resolveAuthError(observer.AuthErr(), err); authErr != nil {
		return authErr
	}
	if connectCtx.Err() != nil || !observer.ShouldFallbackToSSE() {
		return fmt.Errorf("connect HTTP upstream %s: %w", serverName, err)
	}
	return nil
}

func connectStreamableHTTP(
	connectCtx context.Context,
	spec UpstreamSpec,
	opts resolvedOptions,
	tracker *progressTracker,
	rawOAuth mcpauth.OAuthHandler,
) (*httpConnectResult, *httpStatusObserver, error) {
	probeCtx, cancelProbe := context.WithCancel(connectCtx)
	defer cancelProbe()

	observer := newHTTPStatusObserver(spec, cancelProbe)
	baseRT, baseCloseIdle := cloneBaseTransport(opts.httpClient)

	innerRT := baseRT
	var oauthHandler mcpauth.OAuthHandler
	delegateOAuth := false

	switch spec.Auth {
	case AuthBearer:
		innerRT = auth.NewBearerRoundTripper(auth.BearerRoundTripperOptions{
			Server:    spec.Name,
			Endpoint:  spec.URL,
			EnvVar:    spec.AuthEnv,
			EnvLookup: opts.envLookup,
			Base:      baseRT,
		})
	case AuthOAuth:
		if rawOAuth != nil {
			oauthHandler = &observingOAuthHandler{inner: rawOAuth, observer: observer}
			delegateOAuth = true
		}
	}

	obsRT := &observingRoundTripper{
		base:          innerRT,
		observer:      observer,
		delegateOAuth: delegateOAuth,
	}
	transport := &mcp.StreamableClientTransport{
		Endpoint:     spec.URL,
		HTTPClient:   newStreamingHTTPClient(opts.httpClient, obsRT),
		OAuthHandler: oauthHandler,
		MaxRetries:   streamableMaxRetries,
	}

	client := newMCPClient(opts, tracker)
	session, err := client.Connect(probeCtx, transport, nil)
	if err != nil {
		if baseCloseIdle != nil {
			baseCloseIdle()
		}
		return nil, observer, err
	}
	return &httpConnectResult{
		session:   session,
		observer:  observer,
		closeIdle: chainCloseIdle(baseCloseIdle, oauthCloseIdleFunc(rawOAuth)),
	}, observer, nil
}

func connectLegacySSE(
	connectCtx context.Context,
	spec UpstreamSpec,
	opts resolvedOptions,
	tracker *progressTracker,
	rawOAuth mcpauth.OAuthHandler,
) (*httpConnectResult, error) {
	sseCtx, cancelSSE := context.WithCancel(connectCtx)
	defer cancelSSE()

	sseObserver := newHTTPStatusObserver(spec, cancelSSE)
	baseRT, baseCloseIdle := cloneBaseTransport(opts.httpClient)

	innerRT := baseRT
	switch spec.Auth {
	case AuthBearer:
		innerRT = auth.NewBearerRoundTripper(auth.BearerRoundTripperOptions{
			Server:    spec.Name,
			Endpoint:  spec.URL,
			EnvVar:    spec.AuthEnv,
			EnvLookup: opts.envLookup,
			Base:      baseRT,
		})
	case AuthOAuth:
		innerRT = auth.NewOAuthRoundTripper(auth.OAuthRoundTripperOptions{
			Server:   spec.Name,
			Endpoint: spec.URL,
			Handler:  rawOAuth,
			Base:     baseRT,
		})
	}

	obsRT := &observingRoundTripper{
		base:          innerRT,
		observer:      sseObserver,
		delegateOAuth: false,
	}
	transport := &mcp.SSEClientTransport{
		Endpoint:   spec.URL,
		HTTPClient: newStreamingHTTPClient(opts.httpClient, obsRT),
	}

	closeIdle := chainCloseIdle(baseCloseIdle, oauthCloseIdleFunc(rawOAuth))
	client := newMCPClient(opts, tracker)
	session, err := client.Connect(sseCtx, transport, &mcp.ClientSessionOptions{
		ProtocolVersion: LegacyProtocolVersion,
	})
	if err != nil {
		if closeIdle != nil {
			closeIdle()
		}
		if authErr := resolveAuthError(sseObserver.AuthErr(), err); authErr != nil {
			return nil, authErr
		}
		return nil, fmt.Errorf("connect HTTP upstream %s (SSE fallback): %w", spec.Name, err)
	}
	return &httpConnectResult{
		session:   session,
		observer:  sseObserver,
		closeIdle: closeIdle,
	}, nil
}

type idleConnectionCloser interface {
	CloseIdleConnections()
}

var _ idleConnectionCloser = (*auth.DaemonOAuthHandler)(nil)

func oauthCloseIdleFunc(h mcpauth.OAuthHandler) func() {
	if c, ok := h.(idleConnectionCloser); ok && c != nil {
		return c.CloseIdleConnections
	}
	return nil
}

func chainCloseIdle(fns ...func()) func() {
	active := make([]func(), 0, len(fns))
	for _, fn := range fns {
		if fn != nil {
			active = append(active, fn)
		}
	}
	if len(active) == 0 {
		return nil
	}
	return func() {
		for _, fn := range active {
			fn()
		}
	}
}

func buildOAuthHandler(spec UpstreamSpec, opts resolvedOptions) mcpauth.OAuthHandler {
	if spec.Auth != AuthOAuth {
		return nil
	}
	if opts.oauthHandlerFactory != nil {
		return opts.oauthHandlerFactory(spec)
	}
	return auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
		Server:     spec.Name,
		Endpoint:   spec.URL,
		Store:      opts.tokenStore,
		HTTPClient: opts.httpClient,
		Logger:     opts.logger,
	})
}

func cloneBaseTransport(base *http.Client) (http.RoundTripper, func()) {
	if base != nil && base.Transport != nil {
		if tr, ok := base.Transport.(*http.Transport); ok && tr != nil {
			cloned := tr.Clone()
			return cloned, cloned.CloseIdleConnections
		}
		return base.Transport, nil
	}
	if tr, ok := http.DefaultTransport.(*http.Transport); ok && tr != nil {
		cloned := tr.Clone()
		return cloned, cloned.CloseIdleConnections
	}
	return http.DefaultTransport, nil
}

func newStreamingHTTPClient(base *http.Client, rt http.RoundTripper) *http.Client {
	var cp http.Client
	if base != nil {
		cp = *base
	}
	cp.Transport = rt
	// Timeout must stay 0 so long-lived SSE streams are not terminated mid-session.
	cp.Timeout = 0
	return &cp
}

func isStreamableUnsupportedStatus(statusCode int) bool {
	return statusCode == http.StatusBadRequest ||
		statusCode == http.StatusNotFound ||
		statusCode == http.StatusMethodNotAllowed
}

func hasInsufficientScope(header http.Header) bool {
	if header == nil {
		return false
	}
	challenges, err := oauthex.ParseWWWAuthenticate(header.Values("WWW-Authenticate"))
	if err != nil {
		return false
	}
	for _, c := range challenges {
		if strings.EqualFold(c.Scheme, "bearer") && strings.EqualFold(c.Params["error"], "insufficient_scope") {
			return true
		}
	}
	return false
}

func isAuthError(err error) bool {
	return errors.Is(err, auth.ErrAuthRequired) || errors.Is(err, auth.ErrForbidden)
}

func resolveAuthError(observed, err error) error {
	if observed != nil {
		return observed
	}
	if isAuthError(err) {
		return err
	}
	return nil
}
