package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// Upstream wraps a live stdio or HTTP/SSE MCP client session, its optional process group,
// cached tool definitions, progress router, and a bounded concurrency semaphore (sem)
// gating and tracking (inflight) in-flight MCP requests (CallTool, ReadResource, GetPrompt, and Complete).
type Upstream struct {
	spec              UpstreamSpec
	client            *mcp.Client
	session           *mcp.ClientSession
	pgid              int
	terminateDuration time.Duration
	listToolsTimeout  time.Duration
	logger            *slog.Logger
	stderr            *stderrCollector
	httpObserver      *httpStatusObserver
	httpCloseIdleOnce sync.Once
	httpCloseIdle     func()
	progress          *progressTracker
	events            *eventDispatcher
	bridgeDispatch    *bridgeDispatcher
	subs              *resourceSubTracker
	capabilities      *mcp.ServerCapabilities

	clientMRTRDisabled bool
	usesDynamicRoots   bool
	roots              *rootsState
	inlineRoots        rootsState

	sem      chan struct{}
	inflight atomic.Int64

	lists   atomic.Pointer[Lists]
	readSeq atomic.Uint64 // of the reads of tools begun

	maxTools int
	fresh    time.Duration
	now      func() time.Time
	marks    *listMarks
	readMu   sync.Mutex
	reading  *listRead // the read FreshTools callers are waiting for

	gate           *workGate     // what Close waits for
	sessionClosing atomic.Bool   // closeSession has been called
	sessionClosed  chan struct{} // closed once it has closed the session
	failOnce       sync.Once
	failed         atomic.Bool
	countPanic     func() int
	lossLogged     sync.Once // the line about a lost session

	lastErrMu sync.RWMutex
	lastErr   string

	healthy    atomic.Bool
	closed     atomic.Bool
	closeEnded atomic.Bool // the first Close has returned
	reported   atomic.Bool // a caller has the error of Close

	doneOnce sync.Once
	done     chan struct{}

	monDone chan struct{}
	onExit  func(*Upstream)

	killGroupOnce sync.Once
	killGroupFn   func(int, time.Duration, *slog.Logger)

	closeOnce sync.Once
	closeErr  error
}

func connectUpstream(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
) (*Upstream, error) {
	return connectUpstreamWithSession(ctx, spec, "", cwd, opts)
}

func connectUpstreamWithSession(
	ctx context.Context,
	spec UpstreamSpec,
	sessionID, cwd string,
	opts resolvedOptions,
) (*Upstream, error) {
	spec = spec.Normalized()
	ctx = withEmptyKey(ctx, spec)
	subTracker := newResourceSubTracker()
	opts.subTracker = subTracker
	if opts.fresh > 0 {
		opts.marks = &listMarks{}
	}

	var (
		u   *Upstream
		err error
	)
	if spec.Transport == TransportHTTP {
		ctx, trace := WithTrace(ctx)
		if u, err = connectHTTP(ctx, spec, sessionID, opts); err != nil {
			err = tracedError{err, trace}
		}
	} else {
		u, err = connectStdio(ctx, spec, sessionID, cwd, opts)
	}
	if err != nil {
		subTracker.failAll(ErrUpstreamClosed)
		return nil, err
	}
	u.subs = subTracker
	subTracker.attachUpstream(u)
	u.adopt(opts)
	if u.bridgeDispatch != nil {
		u.clientMRTRDisabled = u.bridgeDispatch.clientMRTRDisabled
		u.usesDynamicRoots = u.bridgeDispatch.dynamicRoots
		u.roots = u.bridgeDispatch.roots
	}
	return u, nil
}

func connectStdio(
	ctx context.Context,
	spec UpstreamSpec,
	sessionID, cwd string,
	opts resolvedOptions,
) (*Upstream, error) {
	tracker := newProgressTracker(spec.Name, opts.logger)
	events := newEventDispatcher(spec.Name, sessionID, opts.events, opts.logger)
	bridgeDisp := newBridgeDispatcher(spec.Name, opts.bridge, opts.logger)
	client, session, pgid, stderrCol, err := connectWithFallback(ctx, spec, cwd, opts, tracker, events, bridgeDisp)
	if err != nil {
		bridgeDisp.close()
		events.close()
		return nil, err
	}

	snap, stage, err := introspectUpstream(ctx, session, spec.Name, opts)
	if err != nil {
		_ = closeSessionAndGroup(session, pgid, opts.terminateDuration, opts.logger, stderrCol, func() {
			killProcessGroup(pgid, opts.terminateDuration, opts.logger)
		})
		bridgeDisp.close()
		events.close()
		stderrCol.Flush()
		return nil, wrapWithStderr(stage+" for upstream "+spec.label(), err, stderrCol)
	}

	u := &Upstream{
		spec:              spec,
		client:            client,
		session:           session,
		pgid:              pgid,
		terminateDuration: opts.terminateDuration,
		listToolsTimeout:  opts.listToolsTimeout,
		logger:            opts.logger,
		stderr:            stderrCol,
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

func connectWithFallback(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
	tracker *progressTracker,
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
) (*mcp.Client, *mcp.ClientSession, int, *stderrCollector, error) {
	connectCtx, cancel := context.WithTimeout(ctx, opts.connectTimeout)
	defer cancel()

	client, session, pgid, stderrCol, started, err := connectOnce(connectCtx, spec, cwd, opts, tracker, events, bridgeDisp, nil)
	if err == nil {
		return client, session, pgid, stderrCol, nil
	}
	if !started {
		stderrCol.Flush()
		return nil, nil, 0, nil, wrapWithStderr("start upstream "+spec.label(), err, stderrCol)
	}
	killProcessGroup(pgid, opts.terminateDuration, opts.logger)
	stderrCol.Flush()
	if connectCtx.Err() != nil {
		return nil, nil, 0, nil, wrapWithStderr("connect upstream "+spec.label(), err, stderrCol)
	}

	opts.logger.Warn("upstream handshake failed; retrying with legacy protocol version",
		"func", "pool.connectUpstream",
		"server", spec.Name,
		"protocol_version", LegacyProtocolVersion,
		"error", err,
	)
	legacyOpts := &mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion}
	client, session, pgid, stderrCol, started, err = connectOnce(connectCtx, spec, cwd, opts, tracker, events, bridgeDisp, legacyOpts)
	if err != nil {
		if started {
			killProcessGroup(pgid, opts.terminateDuration, opts.logger)
		}
		stderrCol.Flush()
		return nil, nil, 0, nil, wrapWithStderr("connect upstream "+spec.label()+" (legacy fallback)", err, stderrCol)
	}
	return client, session, pgid, stderrCol, nil
}

func connectOnce(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
	tracker *progressTracker,
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
	sessionOpts *mcp.ClientSessionOptions,
) (client *mcp.Client, session *mcp.ClientSession, pgid int, stderrCol *stderrCollector, started bool, err error) {
	var extra io.Writer
	if opts.stderrWriter != nil {
		extra = opts.stderrWriter(spec.Name)
	}
	stderrCol = newStderrCollector(spec.Name, opts.logger, extra)
	cmd := newCommand(spec, cwd, opts.envLookup, stderrCol)

	client = newMCPClient(spec.Name, "", opts, tracker, events, bridgeDisp)
	transport := abortable{newStdioTransport(cmd, opts.terminateDuration), cmd, opts.abort}

	session, err = client.Connect(ctx, tracker.tap(transport), sessionOpts)
	if cmd.Process != nil {
		started = true
		pgid = cmd.Process.Pid
	}
	if err != nil {
		return nil, nil, pgid, stderrCol, started, err
	}
	return client, session, pgid, stderrCol, started, nil
}

func newMCPClient(
	serverName, address string,
	opts resolvedOptions,
	tracker *progressTracker,
	events *eventDispatcher,
	bridgeDisp *bridgeDispatcher,
	below ...mcp.Middleware, // run before quoteErrors rewrites an address
) *mcp.Client {
	clientOpts := &mcp.ClientOptions{
		Logger: opts.logger,
		// Explicitly pass empty capabilities so go-sdk does not advertise roots by default.
		Capabilities: &mcp.ClientCapabilities{},
	}
	if tracker != nil {
		clientOpts.ProgressNotificationHandler = tracker.handleNotification
	}
	events.configureClientOptions(clientOpts)
	opts.marks.watch(clientOpts)
	installRoots := configureBridgeClientOptions(serverName, address, opts.bridge, bridgeDisp, opts.logger, clientOpts)
	if opts.noInputRounds {
		clientOpts.MultiRoundTrip = &mcp.MultiRoundTripOptions{Disabled: true}
	}
	if address != "" {
		clientOpts.Logger = slog.New(quotingHandler{opts.logger.Handler(), address})
	}
	client := mcp.NewClient(opts.clientInfo, clientOpts)
	client.AddSendingMiddleware(below...)
	client.AddSendingMiddleware(quoteErrors(address))
	client.AddSendingMiddleware(noListCache)
	if opts.subTracker != nil {
		opts.subTracker.installMiddleware(client)
	}
	if installRoots {
		rs := &rootsState{}
		if bridgeDisp != nil {
			bridgeDisp.dynamicRoots = true
			bridgeDisp.roots = rs
		}
		client.AddReceivingMiddleware(rootsListMiddleware(serverName, opts.bridge.ListRoots, rs))
	} else if bridgeDisp != nil {
		bridgeDisp.dynamicRoots = false
		bridgeDisp.roots = nil
	}
	client.AddReceivingMiddleware(endWith(opts.asking)) // the last one is the outermost
	return client
}

// endWith ends the handling of what a server sends when over ends.
func endWith(over context.Context) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(over, cancel)()
			return next(ctx, method, req)
		}
	}
}

func listTools(ctx context.Context, session *mcp.ClientSession, timeout time.Duration, limit int) ([]*mcp.Tool, error) {
	if initRes := session.InitializeResult(); initRes != nil &&
		initRes.Capabilities != nil &&
		initRes.Capabilities.Tools == nil {
		return []*mcp.Tool{}, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tools := make([]*mcp.Tool, 0)
	for tool, err := range session.Tools(listCtx, nil) {
		if err != nil {
			return nil, err
		}
		tools = append(tools, tool)
		if len(tools) == limit {
			break
		}
	}
	return tools, nil
}

func wrapWithStderr(prefix string, err error, stderr *stderrCollector) error {
	if stderr == nil {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	tail := stderr.Tail()
	if tail == "" {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	return fmt.Errorf("%s: %w (stderr: %s)", prefix, err, tail)
}

func normalizeToolArgs(rawArgs json.RawMessage) any {
	trimmed := bytes.TrimSpace(rawArgs)
	// Return untyped nil so go-sdk sends {} rather than marshaling typed-nil json.RawMessage as null.
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return json.RawMessage(trimmed)
}

func (u *Upstream) startMonitor(onExit func(*Upstream)) {
	u.onExit = onExit
	u.monDone = make(chan struct{})
	goSafe(u.logger, u.spec.Name, "monitor", u.fail, u.monitor)
}

func (u *Upstream) monitor() {
	defer close(u.monDone)

	err := cleanError(u.session.Wait(), u.spec.URL)
	// go-sdk can end a lost session before the call that met the loss returns.
	// Said before u reads as unhealthy, after which it may be replaced.
	lost := u.httpObserver != nil && u.httpObserver.SessionReset()
	if lost {
		u.reportLost()
	}
	u.healthy.Store(false)
	if u.subs != nil {
		u.subs.failAll(ErrUpstreamClosed)
	}
	u.closeDone()

	if !u.closed.Load() {
		switch {
		case err != nil:
			u.setLastErrorIfEmpty(err.Error())
		case u.spec.Transport == TransportHTTP:
			u.setLastErrorIfEmpty("upstream HTTP session closed")
		default:
			u.setLastErrorIfEmpty("upstream process exited")
		}
		if !lost {
			u.logger.Warn("upstream exited unexpectedly",
				"func", "pool.Upstream.monitor",
				"server", u.spec.Name,
				"scope", u.spec.Scope,
				"error", err,
			)
		}
	}

	// Evict before reaping any surviving grandchildren so subsequent Acquire calls
	// can spawn a replacement without waiting on process-group teardown.
	if u.onExit != nil {
		u.onExit(u)
	}
	if !u.closed.Load() {
		u.killProcessGroupOnce()
		u.closeHTTPIdleOnce()
		u.bridgeDispatch.close()
		u.events.close()
		if u.stderr != nil {
			u.stderr.Flush()
		}
	}
}

func (u *Upstream) closeHTTPIdleOnce() {
	u.httpCloseIdleOnce.Do(func() {
		if u.httpCloseIdle != nil {
			u.httpCloseIdle()
		}
	})
}

func (u *Upstream) killProcessGroupOnce() {
	u.killGroupOnce.Do(func() {
		fn := u.killGroupFn
		if fn == nil {
			fn = killProcessGroup
		}
		fn(u.pgid, u.terminateDuration, u.logger)
	})
}

func (u *Upstream) closeDone() {
	u.doneOnce.Do(func() {
		close(u.done)
	})
}

func (u *Upstream) setLastError(msg string) {
	u.lastErrMu.Lock()
	u.lastErr = msg
	u.lastErrMu.Unlock()
}

func (u *Upstream) setLastErrorIfEmpty(msg string) {
	u.lastErrMu.Lock()
	if u.lastErr == "" {
		u.lastErr = msg
	}
	u.lastErrMu.Unlock()
}

func (u *Upstream) lastError() string {
	u.lastErrMu.RLock()
	defer u.lastErrMu.RUnlock()
	return u.lastErr
}

// Name returns the configured upstream server name.
func (u *Upstream) Name() string {
	return u.spec.Name
}

// Scope returns the normalized upstream scope ("session" or "shared").
func (u *Upstream) Scope() string {
	return u.spec.Scope
}

// FreshTools returns the cached tool definitions, reading them again first when
// they may be old: a change was reported or may have been missed, or they are
// past Options.Fresh.
// Concurrent callers share one read and its result. A change reported during the
// read makes it read again, maxReads times at most; after that it returns
// ErrListChanged, so that nothing is called on a list known to be old.
func (u *Upstream) FreshTools(ctx context.Context) ([]*mcp.Tool, error) {
	return u.freshTools(ctx, u.fresh)
}

// freshTools is FreshTools for a list that is old after maxAge.
func (u *Upstream) freshTools(ctx context.Context, maxAge time.Duration) ([]*mcp.Tool, error) {
	if !u.listStale(maxAge) {
		return u.Tools(), nil
	}
	want := u.changes()
	for reads := 1; ; {
		u.readMu.Lock()
		r := u.reading
		lead := r == nil
		if lead {
			r = &listRead{gen: u.changes(), done: make(chan struct{})}
			u.reading = r
		}
		u.readMu.Unlock()

		if lead {
			u.read(ctx, r)
		} else {
			select {
			case <-r.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if r.gen < want || r.abandoned {
				continue
			}
		}
		if r.err != nil || r.gen >= u.changes() {
			return slices.Clone(r.tools), r.err
		}
		if reads >= maxReads {
			return nil, fmt.Errorf("%w during each of %d reads", ErrListChanged, reads)
		}
		reads, want = reads+1, u.changes()
	}
}

type listRead struct {
	gen       uint64 // changes reported before it began
	done      chan struct{}
	tools     []*mcp.Tool
	err       error
	abandoned bool // its caller gave up, so the others have no answer yet
}

func (u *Upstream) read(ctx context.Context, r *listRead) {
	r.abandoned = true // unless RefreshTools returns
	defer func() {
		u.readMu.Lock()
		u.reading = nil
		u.readMu.Unlock()
		close(r.done)
	}()
	r.tools, r.err = u.RefreshTools(ctx)
	r.abandoned = r.err != nil && ctx.Err() != nil
}

func (u *Upstream) listStale(maxAge time.Duration) bool {
	now := u.clock().Round(0)
	return u.mayBeOld(u.Lists().toolsRead, now, maxAge)
}

// RefreshTools re-queries the upstream's paginated tools/list endpoint and updates the cache.
func (u *Upstream) RefreshTools(ctx context.Context) ([]*mcp.Tool, error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	ctx, end, err := u.gate.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	// Read before listing, so a change reported during the read stays unseen.
	started := u.listNow()
	seq := u.readSeq.Add(1)
	ctx, met := WithTrace(ctx) // for the error: see tracedError
	tools, err := listTools(ctx, u.session, u.listToolsTimeout, u.maxTools)
	if err != nil {
		err = u.gate.explain(u.classifyCallError(ctx, err))
		u.awaitEnd(ctx, err)
		return nil, tracedError{fmt.Errorf("refresh tools for upstream %q: %w", u.spec.label(), err), met}
	}
	// A read that began earlier and finished later has the older list.
	u.publish(func(l *Lists) {
		if seq > l.version {
			if !reflect.DeepEqual(l.tools, tools) {
				l.unchangedSince, l.outdated = time.Time{}, false
			}
			l.tools, l.toolsRead, l.version = tools, started, seq
		}
	})
	return slices.Clone(tools), nil
}

// endWait is how long awaitEnd waits at most. The end is mostly there at once,
// but with another call on the connection go-sdk gets to it only after the server
// has answered the DELETE of the session.
const endWait = time.Second

// awaitEnd follows a request that failed with err. go-sdk ends a connection over
// some failures, such as an HTTP status that is no answer to the request, and may
// not be done with that when the request returns: u still reads as healthy then.
// It does not wait where the connection stays: err says so, or the protocol
// version does, which from 2026-07-28 lets no one request end it.
func (u *Upstream) awaitEnd(ctx context.Context, err error) {
	var answer *jsonrpc.Error           // the server's own, or go-sdk's for a failure that ends nothing
	var unread *json.UnmarshalTypeError // an answer that arrived, with a result of another shape
	if errors.As(err, &answer) || errors.As(err, &unread) || errors.Is(err, errCanceledOverLimit) ||
		isAuthError(err) || errors.Is(err, context.DeadlineExceeded) || u.usesSEP2575() {
		return
	}
	select {
	case <-u.done:
	case <-ctx.Done():
	case <-time.After(endWait):
	}
}

// CallTool invokes toolName once with bounded concurrency and zero automatic retries.
func (u *Upstream) CallTool(ctx context.Context, toolName string, rawArgs json.RawMessage) (*mcp.CallToolResult, error) {
	return u.CallToolWithOptions(ctx, toolName, rawArgs, CallOptions{})
}

// CallToolWithProgress invokes toolName once with bounded concurrency and zero automatic retries.
// When sink is non-nil, a unique string upstream progress token is minted and forwarded via a
// non-blocking per-call queue; canceling ctx automatically propagates notifications/cancelled upstream.
func (u *Upstream) CallToolWithProgress(
	ctx context.Context,
	toolName string,
	rawArgs json.RawMessage,
	sink ProgressSink,
) (*mcp.CallToolResult, error) {
	return u.CallToolWithOptions(ctx, toolName, rawArgs, CallOptions{Progress: sink})
}

// CallToolWithOptions invokes toolName once with bounded concurrency, zero automatic retries,
// and optional per-call progress, MRTR continuation, and SEP-2575 log-level metadata.
func (u *Upstream) CallToolWithOptions(
	ctx context.Context,
	toolName string,
	rawArgs json.RawMessage,
	opts CallOptions,
) (*mcp.CallToolResult, error) {
	// The caller decided on the list held now; the wait for a slot can be long.
	decidedOn := u.Lists().toolsRead.changes
	ctx, release, err := u.startCall(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	// A caller with its own check judges by the definition. Without one, any
	// change stops the call.
	if opts.Before != nil {
		if err := opts.Before(); err != nil {
			return nil, err
		}
	} else if u.changes() != decidedOn {
		return nil, fmt.Errorf("%w: call to %q not sent; read the tool again and retry", ErrListChanged, toolName)
	}

	params := &mcp.CallToolParams{
		Name:           toolName,
		Arguments:      normalizeToolArgs(rawArgs),
		InputResponses: maps.Clone(opts.InputResponses),
		RequestState:   opts.RequestState,
	}
	applyCallLogLevel(&params.Meta, opts)
	if opts.Progress != nil && u.progress != nil {
		tok, cleanup := u.progress.register(ctx, opts.Progress)
		params.SetProgressToken(tok)
		defer cleanup()
	}

	sent, ok := ctx.Value(traceKey{}).(*Trace)
	if !ok {
		ctx, sent = WithTrace(ctx)
	}
	res, err := u.session.CallTool(ctx, params)
	if err != nil {
		err = u.gate.explain(u.classifyCallError(ctx, err))
		// go-sdk keeps the failure that ends a connection and hands it to a call
		// it has still to write, maybe before u reads as over. Nothing of such a
		// call left, and a caller makes it again only where u is over.
		if posted, _, _ := sent.Result(); !posted && u.spec.Transport == TransportHTTP {
			u.awaitEnd(ctx, err)
		}
		return nil, err
	}
	return res, nil
}

func (u *Upstream) classifyCallError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return err
	}
	if errors.Is(err, mcp.ErrSessionMissing) || (u.httpObserver != nil && u.httpObserver.SessionReset()) {
		wrapped := fmt.Errorf("%w: %w", ErrSessionReset, err)
		u.markSessionReset(wrapped)
		return wrapped
	}
	if errors.Is(err, auth.ErrAuthRequired) {
		u.setLastError(err.Error())
		return err
	}
	if errors.Is(err, mcp.ErrConnectionClosed) {
		u.healthy.Store(false)
		if u.subs != nil {
			u.subs.failAll(err)
		}
		u.closeDone()
	}
	return err
}

func (u *Upstream) markSessionReset(err error) {
	u.reportLost() // before anything that lets an Acquire replace u
	u.healthy.Store(false)
	u.setLastError(ErrSessionReset.Error())
	if u.subs != nil {
		u.subs.failAll(err)
	}
	u.closeDone()
	u.closeSession()
}

// reportLost logs the loss of an HTTP session, once. A later caller returns
// only when the line is written, so that it is ahead of the next connection's.
// A connection that was closed or replaced before is no loss to anyone.
func (u *Upstream) reportLost() {
	if u.closed.Load() {
		return
	}
	u.lossLogged.Do(func() {
		u.logger.Warn("HTTP session lost; a new one is made when needed",
			"func", "pool.Upstream.reportLost",
			"server", u.spec.Name,
			"scope", u.spec.Scope,
			"calls_in_flight", u.Inflight(), // with a call that met the loss
		)
	})
}

// SpecEqual reports whether this upstream was created from a spec equivalent to spec.
func (u *Upstream) SpecEqual(spec UpstreamSpec) bool {
	return u.spec.Equal(spec)
}

// Inflight returns the number of currently executing MCP requests
// (CallTool, ReadResource, GetPrompt, and Complete).
func (u *Upstream) Inflight() int {
	return int(u.inflight.Load())
}

// Healthy reports whether the upstream session is still open and has not exited.
func (u *Upstream) Healthy() bool {
	return u.healthy.Load() && !u.closed.Load()
}

// Close shuts down the MCP session, terminates its entire process group, and
// waits for the monitor goroutine to exit. Close is idempotent.
func (u *Upstream) Close() error {
	u.closeOnce.Do(func() {
		defer u.closeEnded.Store(true)
		u.closed.Store(true)
		u.healthy.Store(false)
		if u.subs != nil {
			u.subs.failAll(ErrUpstreamClosed)
		}
		u.closeDone()

		u.closeErr = closeSessionAndGroup(u.session, u.pgid, u.terminateDuration, u.namedLogger(), u.stderr, u.killProcessGroupOnce)
		if u.closeErr != nil {
			u.closeErr = fmt.Errorf("close server %q: %w", u.spec.label(), cleanError(u.closeErr, u.spec.URL))
		}
		if u.monDone != nil {
			<-u.monDone
		}
		u.bridgeDispatch.close()
		u.events.close()
		u.closeHTTPIdleOnce()
		if u.stderr != nil {
			u.stderr.Flush()
		}
	})
	return u.closeErr
}
