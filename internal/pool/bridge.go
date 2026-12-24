package pool

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	bridgeQueueSize         = 64
	bridgeCloseGrace        = 100 * time.Millisecond
	methodListRoots         = "roots/list"
	rootsChangedTriggerURI  = "mcp-hub://internal/roots-changed-trigger"
	rootsChangedTriggerName = "mcp-hub-roots-changed-trigger"
	maxSharedLogMeta        = 256
	maxSharedLogData        = 4096
)

// SessionBridge binds a single downstream client session to its ScopeSession upstreams.
// Pool NEVER attaches a SessionBridge to ScopeShared upstreams.
type SessionBridge struct {
	// CapabilitiesForServer returns the ClientCapabilities to advertise to the named upstream
	// (filtering RootsV2, Sampling, Elicitation per downstream capabilities and policy).
	CapabilitiesForServer func(serverName string) *mcp.ClientCapabilities
	// DisableClientMRTR disables go-sdk's clientMultiRoundTripMiddleware so 2026-07-28 MRTR
	// InputRequests are returned directly to the caller for passthrough.
	DisableClientMRTR bool

	// Server-initiated handlers (invoked ONLY on ScopeSession upstreams):
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
	ListRoots func(ctx context.Context, serverName string) (*mcp.ListRootsResult, error)
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
	CreateMessage         func(ctx context.Context, serverName string, params *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error)
	Elicit                func(ctx context.Context, serverName string, params *mcp.ElicitParams) (*mcp.ElicitResult, error)
	OnElicitationComplete func(serverName string, params *mcp.ElicitationCompleteParams)
	//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window for full protocol parity
	OnLoggingMessage func(serverName string, params *mcp.LoggingMessageParams)
}

// CallOptions carries optional per-call MCP metadata (progress, MRTR continuation, SEP-2575 log level).
type CallOptions struct {
	// Before, when set, runs once the call holds its slot, and an error from it
	// stops the call unsent. It stands in for the check against ErrListChanged.
	Before func() error

	Progress       ProgressSink
	InputResponses mcp.InputResponseMap
	RequestState   string
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level during SEP-2577 deprecation window
	LogLevel mcp.LoggingLevel // SEP-2575 _meta["io.modelcontextprotocol/logLevel"]
}

// asyncQueue decouples incoming upstream notifications from jsonrpc2's sequential
// read loop using a bounded non-blocking channel so slow consumers cannot stall RPCs.
type asyncQueue[T any] struct {
	serverName string
	eventKind  string
	logger     *slog.Logger
	handler    func(T)

	ch       chan T
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	hook     panicHook
}

func newAsyncQueue[T any](serverName, eventKind string, logger *slog.Logger, handler func(T)) *asyncQueue[T] {
	q := &asyncQueue[T]{
		serverName: serverName,
		eventKind:  eventKind,
		logger:     logger,
		handler:    handler,
		ch:         make(chan T, bridgeQueueSize),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	goSafe(logger, serverName, "bridge callback", q.hook.fire, q.run)
	return q
}

func (q *asyncQueue[T]) enqueue(item T) {
	if q == nil {
		return
	}
	select {
	case <-q.stop:
		return
	default:
	}
	select {
	case q.ch <- item:
	case <-q.stop:
	default:
		if q.logger != nil {
			q.logger.Debug("dropped upstream notification because callback queue is full",
				"func", "pool.asyncQueue.enqueue",
				"server", q.serverName,
				"event", q.eventKind,
			)
		}
	}
}

func (q *asyncQueue[T]) run() {
	defer close(q.done)
	for {
		select {
		case <-q.stop:
			return
		default:
		}
		select {
		case <-q.stop:
			return
		case item := <-q.ch:
			q.handler(item)
		}
	}
}

func (q *asyncQueue[T]) close() {
	if q == nil {
		return
	}
	q.stopOnce.Do(func() {
		close(q.stop)
	})
	// Bound teardown wait so a stalled callback cannot deadlock Upstream.Close.
	timer := time.NewTimer(bridgeCloseGrace)
	defer timer.Stop()
	select {
	case <-q.done:
	case <-timer.C:
	}
}

// rootsState tracks the last root set observed by or synced to an upstream client.
// Allocated before mcp.Client creation so rootsListMiddleware can seed initial roots
// without racing on Upstream construction.
type rootsState struct {
	mu       sync.Mutex
	observed bool
	last     map[string]string
}

//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
func (s *rootsState) seedObserved(roots []*mcp.Root) {
	if s == nil {
		return
	}
	next := normalizeRootsMap(roots)
	s.mu.Lock()
	if !s.observed {
		s.last = next
		s.observed = true
	}
	s.mu.Unlock()
}

//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
func normalizeRootsMap(roots []*mcp.Root) map[string]string {
	out := make(map[string]string, len(roots))
	for _, r := range roots {
		if r == nil || r.URI == "" {
			continue
		}
		out[r.URI] = r.Name
	}
	return out
}

type bridgeDispatcher struct {
	//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window for full protocol parity
	logQueue            *asyncQueue[*mcp.LoggingMessageParams]
	elicitCompleteQueue *asyncQueue[*mcp.ElicitationCompleteParams]
	clientMRTRDisabled  bool
	dynamicRoots        bool
	roots               *rootsState
}

func newBridgeDispatcher(serverName string, bridge *SessionBridge, logger *slog.Logger) *bridgeDispatcher {
	if bridge == nil {
		return nil
	}
	d := &bridgeDispatcher{
		clientMRTRDisabled: bridge.DisableClientMRTR,
	}
	if bridge.OnLoggingMessage != nil {
		cb := bridge.OnLoggingMessage
		//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window for full protocol parity
		d.logQueue = newAsyncQueue(serverName, "notifications/message", logger, func(p *mcp.LoggingMessageParams) {
			cb(serverName, p)
		})
	}
	if bridge.OnElicitationComplete != nil {
		cb := bridge.OnElicitationComplete
		d.elicitCompleteQueue = newAsyncQueue(serverName, "notifications/elicitation/complete", logger, func(p *mcp.ElicitationCompleteParams) {
			cb(serverName, p)
		})
	}
	return d
}

func (d *bridgeDispatcher) close() {
	if d == nil {
		return
	}
	d.logQueue.close()
	d.elicitCompleteQueue.close()
}

// configureBridgeClientOptions wires capabilities, handlers, and MRTR settings onto clientOpts.
// It returns true when the dynamic "roots/list" receiving middleware should be installed on the client.
func configureBridgeClientOptions(
	serverName, address string,
	bridge *SessionBridge,
	bridgeDisp *bridgeDispatcher,
	logger *slog.Logger,
	clientOpts *mcp.ClientOptions,
) bool {
	if bridge == nil {
		if logger != nil {
			//nolint:staticcheck // SA1019: route ScopeShared upstream logs to slog during SEP-2577 deprecation window
			clientOpts.LoggingMessageHandler = sharedLoggingHandler(serverName, address, logger)
		}
		return false
	}

	if bridge.DisableClientMRTR {
		clientOpts.MultiRoundTrip = &mcp.MultiRoundTripOptions{Disabled: true}
	}
	if bridgeDisp != nil {
		bridgeDisp.clientMRTRDisabled = bridge.DisableClientMRTR
	}

	installRoots := configureBridgeCapabilities(serverName, bridge, clientOpts)
	configureBridgeNotifications(serverName, address, bridgeDisp, logger, clientOpts)
	return installRoots
}

func configureBridgeCapabilities(
	serverName string,
	bridge *SessionBridge,
	clientOpts *mcp.ClientOptions,
) bool {
	if bridge.CapabilitiesForServer != nil {
		caps := cloneClientCapabilities(bridge.CapabilitiesForServer(serverName))
		clientOpts.Capabilities = caps

		// Only register handlers when the corresponding capability is enabled, because go-sdk
		// automatically infers Sampling/Elicitation capabilities whenever handlers are non-nil.
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
		if caps.Sampling != nil && bridge.CreateMessage != nil {
			setCreateMessageHandler(serverName, bridge.CreateMessage, clientOpts)
		}
		if caps.Elicitation != nil && bridge.Elicit != nil {
			setElicitationHandler(serverName, bridge.Elicit, clientOpts)
		}
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
		return caps.RootsV2 != nil && bridge.ListRoots != nil
	}

	caps := &mcp.ClientCapabilities{}
	installRoots := false
	if bridge.ListRoots != nil {
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
		caps.RootsV2 = &mcp.RootCapabilities{ListChanged: true}
		installRoots = true
	}
	clientOpts.Capabilities = caps

	if bridge.CreateMessage != nil {
		setCreateMessageHandler(serverName, bridge.CreateMessage, clientOpts)
	}
	if bridge.Elicit != nil {
		setElicitationHandler(serverName, bridge.Elicit, clientOpts)
	}
	return installRoots
}

func setCreateMessageHandler(
	serverName string,
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
	fn func(ctx context.Context, serverName string, params *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error),
	clientOpts *mcp.ClientOptions,
) {
	// Never set CreateMessageHandler alongside CreateMessageWithToolsHandler: go-sdk panics if both are set.
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
	clientOpts.CreateMessageWithToolsHandler = func(ctx context.Context, req *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
		var params *mcp.CreateMessageWithToolsParams
		if req != nil {
			params = req.Params
		}
		return fn(ctx, serverName, params)
	}
}

func setElicitationHandler(
	serverName string,
	fn func(ctx context.Context, serverName string, params *mcp.ElicitParams) (*mcp.ElicitResult, error),
	clientOpts *mcp.ClientOptions,
) {
	clientOpts.ElicitationHandler = func(ctx context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		var params *mcp.ElicitParams
		if req != nil {
			params = req.Params
		}
		return fn(ctx, serverName, params)
	}
}

func configureBridgeNotifications(
	serverName, address string,
	bridgeDisp *bridgeDispatcher,
	logger *slog.Logger,
	clientOpts *mcp.ClientOptions,
) {
	if bridgeDisp != nil && bridgeDisp.elicitCompleteQueue != nil {
		q := bridgeDisp.elicitCompleteQueue
		clientOpts.ElicitationCompleteHandler = func(_ context.Context, req *mcp.ElicitationCompleteNotificationRequest) {
			if req == nil || req.Params == nil {
				return
			}
			q.enqueue(req.Params)
		}
	}

	if bridgeDisp != nil && bridgeDisp.logQueue != nil {
		q := bridgeDisp.logQueue
		//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window for full protocol parity
		clientOpts.LoggingMessageHandler = func(_ context.Context, req *mcp.LoggingMessageRequest) {
			if req == nil || req.Params == nil {
				return
			}
			q.enqueue(req.Params)
		}
		return
	}

	if logger != nil {
		//nolint:staticcheck // SA1019: route unbridged upstream logs to slog during SEP-2577 deprecation window
		clientOpts.LoggingMessageHandler = sharedLoggingHandler(serverName, address, logger)
	}
}

// rootsListMiddleware intercepts "roots/list" requests for both legacy RPCs and 2026-07-28 MRTR
// because mcp.Client does not expose a ListRootsHandler option.
func rootsListMiddleware(
	serverName string,
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
	fn func(ctx context.Context, serverName string) (*mcp.ListRootsResult, error),
	roots *rootsState,
) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != methodListRoots {
				return next(ctx, method, req)
			}
			res, err := fn(ctx, serverName)
			if err != nil {
				return nil, err
			}
			if res == nil {
				roots.seedObserved(nil)
				//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
				return &mcp.ListRootsResult{Roots: []*mcp.Root{}}, nil
			}
			roots.seedObserved(res.Roots)
			if res.Roots == nil {
				cp := *res
				//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
				cp.Roots = []*mcp.Root{}
				return &cp, nil
			}
			return res, nil
		}
	}
}

func cloneClientCapabilities(in *mcp.ClientCapabilities) *mcp.ClientCapabilities {
	if in == nil {
		return &mcp.ClientCapabilities{}
	}
	out := *in
	out.Experimental = deepCloneMap(in.Experimental)
	out.Extensions = deepCloneMap(in.Extensions)
	//nolint:staticcheck // SA1019: preserve RootsV2 capability during SEP-2577 deprecation window
	out.RootsV2 = clonePtr(in.RootsV2)
	//nolint:staticcheck // SA1019: keep legacy Roots field aligned with RootsV2
	if out.RootsV2 != nil {
		//nolint:staticcheck // SA1019: keep legacy Roots field aligned with RootsV2
		out.Roots = *out.RootsV2
	} else {
		//nolint:staticcheck // SA1019: clear legacy Roots field when RootsV2 is disabled
		out.Roots.ListChanged = false
	}
	//nolint:staticcheck // SA1019: preserve Sampling capability during SEP-2577 deprecation window
	if in.Sampling != nil {
		//nolint:staticcheck // SA1019: preserve Sampling capability during SEP-2577 deprecation window
		s := *in.Sampling
		s.Tools = clonePtr(in.Sampling.Tools)
		s.Context = clonePtr(in.Sampling.Context)
		//nolint:staticcheck // SA1019: preserve Sampling capability during SEP-2577 deprecation window
		out.Sampling = &s
	}
	if in.Elicitation != nil {
		e := *in.Elicitation
		e.Form = clonePtr(in.Elicitation.Form)
		e.URL = clonePtr(in.Elicitation.URL)
		out.Elicitation = &e
	}
	return &out
}

// sharedLoggingHandler logs what a server sends to its log. The server's own
// address is cut out first: cutting to length could leave part of a key.
func sharedLoggingHandler(
	serverName, address string,
	logger *slog.Logger,
) func(context.Context, *mcp.LoggingMessageRequest) {
	cleanServer := sanitizeLogString(serverName, maxSharedLogMeta)
	return func(ctx context.Context, req *mcp.LoggingMessageRequest) {
		if logger == nil || req == nil || req.Params == nil {
			return
		}
		params := req.Params
		lvl := mcpLevelToSlogLevel(params.Level)
		if !logger.Enabled(ctx, lvl) {
			return
		}
		logger.Log(ctx, lvl, "upstream log message",
			"func", "pool.sharedLoggingHandler",
			"server", cleanServer,
			"mcp_logger", sanitizeLogString(netutil.CutAddress(params.Logger, address), maxSharedLogMeta),
			"mcp_level", sanitizeLogString(string(params.Level), 32),
			"data", sanitizeLogString(netutil.CutAddress(logDataText(params.Data), address), maxSharedLogData),
		)
	}
}

//nolint:staticcheck // SA1019: map MCP logging levels to slog levels during SEP-2577 deprecation window
func mcpLevelToSlogLevel(level mcp.LoggingLevel) slog.Level {
	switch strings.ToLower(strings.TrimSpace(string(level))) {
	case "debug":
		return slog.LevelDebug
	case "info", "notice":
		return slog.LevelInfo
	case "warning":
		return slog.LevelWarn
	case "error", "critical", "alert", "emergency":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// logDataText is data as text. Its JSON keeps "&" as it is, so that an address
// in it reads as it was written.
func logDataText(data any) string {
	switch v := data.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.RawMessage:
		return string(v)
	default:
		var b strings.Builder
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(v); err != nil {
			return fmt.Sprint(v)
		}
		return b.String()
	}
}

func sanitizeLogString(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	written := 0
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			r = ' '
		}
		if maxLen > 0 && written >= maxLen {
			b.WriteString("...")
			break
		}
		b.WriteRune(r)
		written++
	}
	return strings.TrimSpace(b.String())
}

func applyCallLogLevel(meta *mcp.Meta, opts CallOptions) {
	if opts.LogLevel == "" {
		return
	}
	if *meta == nil {
		*meta = mcp.Meta{}
	}
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level during SEP-2577 deprecation window
	(*meta)[mcp.MetaKeyLogLevel] = opts.LogLevel
}

// ServerInfo returns the name and version the server gave when it connected.
func (u *Upstream) ServerInfo() (name, version string) {
	if u == nil || u.session == nil {
		return "", ""
	}
	if res := u.session.InitializeResult(); res != nil && res.ServerInfo != nil {
		return res.ServerInfo.Name, res.ServerInfo.Version
	}
	return "", ""
}

// ProtocolVersion returns the negotiated MCP protocol version for this upstream,
// or "" if the session has not been initialized.
func (u *Upstream) ProtocolVersion() string {
	if u == nil || u.session == nil {
		return ""
	}
	initRes := u.session.InitializeResult()
	if initRes == nil {
		return ""
	}
	return initRes.ProtocolVersion
}

// ClientMRTRDisabled reports whether this upstream's mcp.Client was created with
// go-sdk's client multi-round-trip middleware disabled for raw MRTR passthrough.
func (u *Upstream) ClientMRTRDisabled() bool {
	if u == nil {
		return false
	}
	return u.clientMRTRDisabled
}

func (u *Upstream) rootsTracker() *rootsState {
	if u.roots != nil {
		return u.roots
	}
	return &u.inlineRoots
}

// SyncRoots reconciles the upstream's tracked root set with roots, emitting a
// single notifications/roots/list_changed notification only when the root set changed.
//
//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
func (u *Upstream) SyncRoots(roots []*mcp.Root) {
	if u == nil || u.client == nil || !u.Healthy() {
		return
	}
	if u.usesDynamicRoots {
		u.syncDynamicRoots(roots)
		return
	}
	u.syncStaticRoots(roots)
}

//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
func (u *Upstream) syncDynamicRoots(roots []*mcp.Root) {
	next := normalizeRootsMap(roots)
	rs := u.rootsTracker()

	rs.mu.Lock()
	if rs.observed && maps.Equal(rs.last, next) {
		rs.mu.Unlock()
		return
	}
	rs.last = next
	rs.observed = true
	rs.mu.Unlock()

	u.triggerRootsListChanged()
}

//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
func (u *Upstream) syncStaticRoots(roots []*mcp.Root) {
	rs := u.rootsTracker()
	rs.mu.Lock()
	defer rs.mu.Unlock()

	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
	nextByURI := make(map[string]*mcp.Root, len(roots))
	nextNames := make(map[string]string, len(roots))
	for _, r := range roots {
		if r == nil || r.URI == "" {
			continue
		}
		cp := *r
		cp.Meta = deepCloneMap(r.Meta)
		nextByURI[cp.URI] = &cp
		nextNames[cp.URI] = cp.Name
	}

	var toRemove []string
	for uri := range rs.last {
		if _, exists := nextNames[uri]; !exists {
			toRemove = append(toRemove, uri)
		}
	}
	slices.Sort(toRemove)

	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
	var toAdd []*mcp.Root
	for uri, r := range nextByURI {
		prevName, exists := rs.last[uri]
		if !exists || prevName != r.Name {
			toAdd = append(toAdd, r)
		}
	}
	slices.SortFunc(toAdd, func(a, b *mcp.Root) int { //nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
		return strings.Compare(a.URI, b.URI)
	})

	if len(toRemove) == 0 && len(toAdd) == 0 {
		return
	}
	rs.last = nextNames
	rs.observed = true
	if !u.Healthy() {
		return
	}
	if len(toRemove) > 0 {
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
		u.client.RemoveRoots(toRemove...)
	}
	if len(toAdd) > 0 {
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
		u.client.AddRoots(toAdd...)
	}
}

// NotifyRootsChanged invalidates any cached root snapshot and emits a single
// notifications/roots/list_changed notification when dynamic roots are enabled.
func (u *Upstream) NotifyRootsChanged() {
	if u == nil || u.client == nil || !u.Healthy() {
		return
	}
	rs := u.rootsTracker()
	rs.mu.Lock()
	rs.observed = false
	rs.last = nil
	rs.mu.Unlock()

	if !u.usesDynamicRoots {
		return
	}
	u.triggerRootsListChanged()
}

func (u *Upstream) triggerRootsListChanged() {
	if !u.Healthy() {
		return
	}
	// Because rootsListMiddleware intercepts every roots/list RPC, upstreams never read
	// mcp.Client.roots directly; writing a constant trigger URI emits exactly one
	// notifications/roots/list_changed (honoring RootsV2.ListChanged) with O(1) state.
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
	u.client.AddRoots(&mcp.Root{URI: rootsChangedTriggerURI, Name: rootsChangedTriggerName})
}

// SetLoggingLevel sends a logging/setLevel RPC to the upstream without blocking on u.sem.
//
//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window for full protocol parity
func (u *Upstream) SetLoggingLevel(ctx context.Context, level mcp.LoggingLevel) error {
	if u == nil || u.session == nil || !u.Healthy() {
		return ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window for full protocol parity
	if err := u.session.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: level}); err != nil {
		return u.classifyCallError(ctx, err)
	}
	return nil
}
