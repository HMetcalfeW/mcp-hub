package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	mcpSessionIDHeader   = "Mcp-Session-Id"
	streamableMaxRetries = 2
)

type httpStatusObserver struct {
	server   string
	endpoint string
	authMode string
	authEnv  string

	neutralHints bool
	logger       *slog.Logger

	connected    atomic.Bool
	sessionReset atomic.Bool
	tooLarge     atomic.Bool

	// streamLost is set while the standalone stream is not being received, and
	// streamOver once it passed the response limit and stays closed.
	streamLost   atomic.Bool
	streamOver   atomic.Bool
	streamWarned atomic.Bool

	// noStream is set for a server that has no standalone stream. streamOpened
	// counts the streams opened after a gap.
	noStream     atomic.Bool
	streamOpened atomic.Uint64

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
	return auth.ClassifyAuthResponse(o.server, o.endpoint, o.authHint(), resp)
}

func (o *httpStatusObserver) authHint() string {
	if o.neutralHints {
		switch o.authMode {
		case AuthOAuth:
			return "sign in to server " + strconv.Quote(o.server)
		case AuthNone, "":
			return "server " + strconv.Quote(o.server) + " needs a token"
		}
	}
	switch o.authMode {
	case AuthBearer:
		if o.authEnv != "" {
			return "set environment variable " + o.authEnv
		}
		return "configure auth_env for bearer authentication"
	case AuthOAuth:
		return "run `hub login " + o.server + "`"
	default:
		return fmt.Sprintf("configure auth = \"bearer\" or \"oauth\" for server %q in config.toml", o.server)
	}
}

// rejectedCode is the code of jsonrpc2.ErrRejected, which go-sdk does not
// export: wire errors compare by code. A write failing with it leaves the
// connection up.
const rejectedCode = -32005

type keptError struct{ error }

func (e keptError) Unwrap() error { return e.error }

func (keptError) Is(target error) bool {
	wire, ok := target.(*jsonrpc.Error)
	return ok && wire.Code == rejectedCode
}

// keepSession stops a refused request from ending the connection. go-sdk's
// legacy SSE transport does that for any other write error.
func (o *httpStatusObserver) keepSession(err error) error {
	if o.isConnecting() || !errors.Is(err, auth.ErrForbidden) {
		return err
	}
	return keptError{err}
}

// rehint replaces the hint of an authentication error made elsewhere. It has to
// run before anything wraps err, which would fix the old text into the message.
func (o *httpStatusObserver) rehint(err error) error {
	var authErr *auth.AuthRequiredError
	if !o.neutralHints || !errors.As(err, &authErr) {
		return err
	}
	return auth.NewAuthRequiredError(authErr.Server, authErr.Endpoint, o.authHint(), authErr.Reason)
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
		// A client does not cancel the handshake (server/discover, initialize). The
		// notice would ask for a token once more, and closing the failed connect
		// waits for it.
		if netutil.MessageMethod(req) == netutil.CancelledNotice {
			return nil, context.Canceled
		}
	}

	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		err = rt.observer.keepSession(rt.observer.rehint(err))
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
			netutil.DrainAndClose(resp.Body, 0)
			rt.observer.recordAuthError(authErr)
			return nil, rt.observer.keepSession(authErr)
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
		err = h.observer.rehint(err)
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
	// Once connected, a plain 403 refuses the request and says nothing about
	// the token, so the handler is not asked about it.
	if !h.observer.isConnecting() && resp != nil &&
		resp.StatusCode == http.StatusForbidden && !auth.IsInsufficientScope(resp.Header) {
		err := h.observer.classifyAuthStatus(resp)
		netutil.DrainAndClose(resp.Body, 0)
		return err
	}
	err := h.observer.rehint(h.inner.Authorize(ctx, req, resp))
	if err != nil && isAuthError(err) {
		h.observer.recordAuthError(err)
	}
	return err
}

// accessToken reads h's current token without recording a failure, which the
// standalone stream may have and the session not.
func accessToken(h mcpauth.OAuthHandler) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		source, err := h.TokenSource(ctx)
		if err != nil || source == nil {
			return "", err
		}
		token, err := source.Token()
		if err != nil || token == nil {
			return "", err
		}
		return token.AccessToken, nil
	}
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
	err = s.observer.rehint(err)
	if err != nil && isAuthError(err) {
		s.observer.recordAuthError(err)
	}
	return tok, err
}

type idleConnectionCloser interface {
	CloseIdleConnections()
}

var _ idleConnectionCloser = (*auth.DaemonOAuthHandler)(nil)

type httpConnectResult struct {
	client    *mcp.Client
	session   *mcp.ClientSession
	observer  *httpStatusObserver
	closeIdle func()
}

func connectHTTP(ctx context.Context, spec UpstreamSpec, sessionID string, opts resolvedOptions) (*Upstream, error) {
	tracker := newProgressTracker(spec.Name, opts.logger)
	events := newEventDispatcher(spec.Name, sessionID, opts.events, opts.logger)
	bridgeDisp := newBridgeDispatcher(spec.Name, opts.bridge, opts.logger)
	res, err := connectHTTPSession(ctx, spec, opts, tracker, events, bridgeDisp)
	if err != nil {
		bridgeDisp.close()
		events.close()
		// Not every failure here has passed quoteErrors, such as a failed sign-in.
		return nil, cleanError(err, spec.URL)
	}

	res.observer.markConnected()
	snap, stage, err := introspectUpstream(ctx, res.session, spec.Name, opts)
	if err != nil {
		_ = res.session.Close()
		bridgeDisp.close()
		events.close()
		if res.closeIdle != nil {
			res.closeIdle()
		}
		if authErr := resolveAuthError(res.observer.AuthErr(), err); authErr != nil {
			return nil, authErr
		}
		if errors.Is(err, mcp.ErrSessionMissing) || res.observer.SessionReset() {
			return nil, fmt.Errorf("%w: %s for upstream %s: %w", ErrSessionReset, stage, spec.Name, err)
		}
		return nil, fmt.Errorf("%s for upstream %s: %w", stage, spec.Name, err)
	}

	u := &Upstream{
		spec:              spec,
		client:            res.client,
		session:           res.session,
		pgid:              0,
		terminateDuration: opts.terminateDuration,
		listToolsTimeout:  opts.listToolsTimeout,
		logger:            opts.logger,
		httpObserver:      res.observer,
		httpCloseIdle:     res.closeIdle,
		progress:          tracker,
		events:            events,
		bridgeDispatch:    bridgeDisp,
		capabilities:      snap.capabilities,
		sem:               make(chan struct{}, spec.MaxInflight),
		done:              make(chan struct{}),
	}
	u.lists.Store(&snap.lists)
	u.healthy.Store(true)
	return u, nil
}

func connectHTTPSession(
	ctx context.Context,
	spec UpstreamSpec,
	opts resolvedOptions,
	tracker *progressTracker,
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
) (*httpConnectResult, error) {
	connectCtx, cancelConnect := context.WithTimeout(ctx, opts.connectTimeout)
	defer cancelConnect()

	rawOAuth := buildOAuthHandler(spec, opts)
	closeOAuthIdle := oauthCloseIdleFunc(rawOAuth)
	succeeded := false
	defer func() {
		if !succeeded && closeOAuthIdle != nil {
			closeOAuthIdle()
		}
	}()

	var tokens auth.TokenSource
	if spec.Auth == AuthBearer {
		tokens = opts.tokens(spec)
	}

	res, observer, err := connectStreamableHTTP(connectCtx, spec, opts, tracker, events, bridgeDisp, rawOAuth, tokens)
	if err == nil {
		res.closeIdle = chainCloseIdle(res.closeIdle, closeOAuthIdle)
		succeeded = true
		return res, nil
	}
	if nonFallbackErr := streamableFailureWithoutFallback(connectCtx, spec.Name, observer, err); nonFallbackErr != nil {
		return nil, nonFallbackErr
	}

	opts.logger.Info("streamable HTTP unsupported; falling back to legacy SSE transport",
		"func", "pool.connectHTTPSession",
		"server", spec.Name,
		"error", err,
	)
	res, err = connectLegacySSE(connectCtx, spec, opts, tracker, events, bridgeDisp, rawOAuth, tokens)
	if err != nil {
		return nil, err
	}
	res.closeIdle = chainCloseIdle(res.closeIdle, closeOAuthIdle)
	succeeded = true
	return res, nil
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
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
	rawOAuth mcpauth.OAuthHandler,
	tokens auth.TokenSource,
) (*httpConnectResult, *httpStatusObserver, error) {
	probeCtx, cancelProbe := context.WithCancel(connectCtx)
	defer cancelProbe()

	observer := newHTTPStatusObserver(spec, cancelProbe)
	observer.neutralHints = opts.neutralHints
	observer.logger = opts.logger
	baseRT, baseCloseIdle := serverTransport(spec, opts.httpClient, observer)
	baseRT = newAbortRoundTripper(baseRT, observer, opts)

	innerRT := baseRT
	var oauthHandler mcpauth.OAuthHandler
	delegateOAuth := false

	switch spec.Auth {
	case AuthBearer:
		innerRT = bearerTransport(spec.URL, tokens, baseRT, observer)
	case AuthOAuth:
		if rawOAuth != nil {
			oauthHandler = &observingOAuthHandler{inner: rawOAuth, observer: observer}
			delegateOAuth = true
		}
	}

	guard := &standaloneStreamGuard{
		base:     innerRT,
		observer: observer,
		logger:   opts.logger,
		count:    opts.countPanic,
	}
	if delegateOAuth {
		guard.token = accessToken(rawOAuth)
	}
	obsRT := &observingRoundTripper{
		base:          guard,
		observer:      observer,
		delegateOAuth: delegateOAuth,
	}
	transport := &mcp.StreamableClientTransport{
		Endpoint:     spec.URL,
		HTTPClient:   newStreamingHTTPClient(opts.httpClient, obsRT),
		OAuthHandler: oauthHandler,
		MaxRetries:   streamableMaxRetries,
		// The pool's own limit covers events, and may allow more than go-sdk's.
		MaxEventSize: -1,
	}

	client := newMCPClient(spec.Name, spec.URL, opts, tracker, events, bridgeDisp)
	explainErrors(client, observer, false)
	client.AddSendingMiddleware(markRequests(observer, opts.logger))
	session, err := client.Connect(context.WithValue(probeCtx, connectionKey{}, true), tracker.tap(transport), nil)
	if err != nil {
		err = observer.markTooLarge(err)
		if baseCloseIdle != nil {
			baseCloseIdle()
		}
		return nil, observer, err
	}
	return &httpConnectResult{
		client:    client,
		session:   session,
		observer:  observer,
		closeIdle: baseCloseIdle,
	}, observer, nil
}

func connectLegacySSE(
	connectCtx context.Context,
	spec UpstreamSpec,
	opts resolvedOptions,
	tracker *progressTracker,
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
	rawOAuth mcpauth.OAuthHandler,
	tokens auth.TokenSource,
) (*httpConnectResult, error) {
	sseCtx, cancelSSE := context.WithCancel(connectCtx)
	defer cancelSSE()

	sseObserver := newHTTPStatusObserver(spec, cancelSSE)
	sseObserver.neutralHints = opts.neutralHints
	sseObserver.logger = opts.logger
	baseRT, baseCloseIdle := serverTransport(spec, opts.httpClient, sseObserver)
	baseRT = newAbortRoundTripper(baseRT, sseObserver, opts)

	innerRT := baseRT
	switch spec.Auth {
	case AuthBearer:
		innerRT = auth.NewTokenLayer(spec.URL, tokens).Over(baseRT)
	case AuthOAuth:
		var handler mcpauth.OAuthHandler
		if rawOAuth != nil {
			handler = &observingOAuthHandler{inner: rawOAuth, observer: sseObserver}
		}
		innerRT = auth.NewOAuthRoundTripper(auth.OAuthRoundTripperOptions{
			Server:   spec.Name,
			Endpoint: spec.URL,
			Handler:  handler,
			Base:     baseRT,
		})
	}

	obsRT := &observingRoundTripper{
		base:          innerRT,
		observer:      sseObserver,
		delegateOAuth: false,
	}
	transport := &mcp.SSEClientTransport{
		Endpoint:     spec.URL,
		HTTPClient:   newStreamingHTTPClient(opts.httpClient, obsRT),
		MaxEventSize: -1, // as for streamable HTTP
	}

	client := newMCPClient(spec.Name, spec.URL, opts, tracker, events, bridgeDisp)
	explainErrors(client, sseObserver, true)
	session, err := client.Connect(sseCtx, tracker.tap(transport), &mcp.ClientSessionOptions{
		ProtocolVersion: LegacyProtocolVersion,
	})
	if err != nil {
		if baseCloseIdle != nil {
			baseCloseIdle()
		}
		err = sseObserver.markTooLarge(err)
		if authErr := resolveAuthError(sseObserver.AuthErr(), err); authErr != nil {
			return nil, authErr
		}
		return nil, fmt.Errorf("connect HTTP upstream %s (SSE fallback): %w", spec.Name, err)
	}
	return &httpConnectResult{
		client:    client,
		session:   session,
		observer:  sseObserver,
		closeIdle: baseCloseIdle,
	}, nil
}

// bearerTransport adds the source's token for the server at endpoint, and turns a
// refused answer into the error that says what to do. That happens here, below
// the stream guard, whose line about a lost stream quotes the error.
func bearerTransport(
	endpoint string, tokens auth.TokenSource, base http.RoundTripper, observer *httpStatusObserver,
) http.RoundTripper {
	return refusalRoundTripper{base: auth.NewTokenLayer(endpoint, tokens).Over(base), observer: observer}
}

type refusalRoundTripper struct {
	base     http.RoundTripper
	observer *httpStatusObserver
}

func (rt refusalRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if authErr := rt.observer.classifyAuthStatus(resp); authErr != nil {
		netutil.DrainAndClose(resp.Body, 0)
		return nil, authErr
	}
	return resp, nil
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
	if len(active) == 1 {
		return active[0]
	}
	return func() {
		for _, fn := range active {
			fn()
		}
	}
}

// serverTransport is what carries one server's requests, below the layers that
// add a token. The second result closes idle connections the pool owns.
func serverTransport(spec UpstreamSpec, client *http.Client, observer *httpStatusObserver) (http.RoundTripper, func()) {
	rt := spec.RoundTripper
	var closeIdle func()
	if rt == nil {
		rt, closeIdle = cloneBaseTransport(client)
	}
	rt = &retryAfterRoundTripper{base: traceRoundTripper{rt}}
	rt = &limitedRoundTripper{base: rt, limit: spec.ResponseBytes, observer: observer}
	if spec.Auth != AuthNone {
		rt = auth.NewOriginRoundTripper(spec.Name, spec.URL, rt)
	}
	return rt, closeIdle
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
