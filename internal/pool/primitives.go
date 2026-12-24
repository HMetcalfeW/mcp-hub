package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	eventQueueSize  = 64
	eventCloseGrace = 100 * time.Millisecond
	emptyListWait   = time.Second

	// go-sdk uses -31001 internally for unsupported optional methods on some peers.
	codeUnsupportedMethod = -31001

	sep2575ProtocolVersion       = "2026-07-28"
	methodSubscriptionsListen    = "subscriptions/listen"
	notificationSubscriptionsAck = "notifications/subscriptions/acknowledged"
)

// ErrSubscriptionEnded is returned when a 2026-07-28 upstream terminates or
// declines a resource subscriptions/listen stream without a JSON-RPC error.
var ErrSubscriptionEnded = errors.New("upstream ended resource subscription")

// UpstreamEventCallbacks receives non-blocking notifications from live upstreams.
// sessionID is "" for ScopeShared upstreams and the owning sessionID for ScopeSession upstreams.
type UpstreamEventCallbacks struct {
	OnResourceUpdated func(poolKey, sessionID, rawURI string)
	// OnResourceSubscriptionEnded is invoked (non-blockingly via the upstream's
	// event dispatcher) when a 2026-07-28 upstream terminates or rejects a
	// resource subscriptions/listen stream unexpectedly (not client Unsubscribe/Close).
	OnResourceSubscriptionEnded func(serverName, ownerSessionID, rawURI string)
	OnResourceListChanged       func(poolKey, sessionID string)
	OnPromptListChanged         func(poolKey, sessionID string)
	OnToolListChanged           func(poolKey, sessionID string)
}

func (c UpstreamEventCallbacks) hasAny() bool {
	return c.OnResourceUpdated != nil ||
		c.OnResourceSubscriptionEnded != nil ||
		c.OnResourceListChanged != nil ||
		c.OnPromptListChanged != nil ||
		c.OnToolListChanged != nil
}

type upstreamEventKind string

const (
	eventResourceUpdated           upstreamEventKind = "resources/updated"
	eventResourceSubscriptionEnded upstreamEventKind = "subscriptions/ended"
	eventResourceListChanged       upstreamEventKind = "resources/list_changed"
	eventPromptListChanged         upstreamEventKind = "prompts/list_changed"
	eventToolListChanged           upstreamEventKind = "tools/list_changed"
)

type upstreamEvent struct {
	kind   upstreamEventKind
	rawURI string
}

// eventDispatcher decouples upstream JSON-RPC notifications from jsonrpc2's sequential
// read loop so slow or re-entrant callbacks cannot stall transport reads or deadlock.
type eventDispatcher struct {
	poolKey   string
	sessionID string
	callbacks UpstreamEventCallbacks
	logger    *slog.Logger

	ch chan upstreamEvent
	// tools holds a tools/list_changed notice not yet passed on. One is enough:
	// the read it asks for covers every notice before it, and none is dropped.
	tools    chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	hook     panicHook
}

func newEventDispatcher(
	poolKey, sessionID string,
	callbacks *UpstreamEventCallbacks,
	logger *slog.Logger,
) *eventDispatcher {
	if callbacks == nil || !callbacks.hasAny() {
		return nil
	}
	d := &eventDispatcher{
		poolKey:   poolKey,
		sessionID: sessionID,
		callbacks: *callbacks,
		logger:    logger,
		ch:        make(chan upstreamEvent, eventQueueSize),
		tools:     make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	goSafe(logger, poolKey, "event callback", d.hook.fire, d.run)
	return d
}

// configureClientOptions registers only the SDK handlers whose corresponding callback is
// non-nil. Leaving list_changed handlers nil prevents go-sdk from opening background
// subscriptions/listen streams on protocol version 2026-07-28 (e.g., during cold sync).
func (d *eventDispatcher) configureClientOptions(clientOpts *mcp.ClientOptions) {
	if d == nil || clientOpts == nil {
		return
	}
	if d.callbacks.OnResourceUpdated != nil {
		clientOpts.ResourceUpdatedHandler = d.handleResourceUpdated
	}
	if d.callbacks.OnResourceListChanged != nil {
		clientOpts.ResourceListChangedHandler = d.handleResourceListChanged
	}
	if d.callbacks.OnPromptListChanged != nil {
		clientOpts.PromptListChangedHandler = d.handlePromptListChanged
	}
	if d.callbacks.OnToolListChanged != nil {
		clientOpts.ToolListChangedHandler = d.handleToolListChanged
	}
}

func (d *eventDispatcher) handleResourceUpdated(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
	if req == nil || req.Params == nil || req.Params.URI == "" {
		return
	}
	d.enqueue(upstreamEvent{
		kind:   eventResourceUpdated,
		rawURI: req.Params.URI,
	})
}

func (d *eventDispatcher) notifyResourceSubscriptionEnded(rawURI string) {
	if d == nil || rawURI == "" || d.callbacks.OnResourceSubscriptionEnded == nil {
		return
	}
	d.enqueue(upstreamEvent{
		kind:   eventResourceSubscriptionEnded,
		rawURI: rawURI,
	})
}

func (d *eventDispatcher) handleResourceListChanged(_ context.Context, _ *mcp.ResourceListChangedRequest) {
	d.enqueue(upstreamEvent{kind: eventResourceListChanged})
}

func (d *eventDispatcher) handlePromptListChanged(_ context.Context, _ *mcp.PromptListChangedRequest) {
	d.enqueue(upstreamEvent{kind: eventPromptListChanged})
}

func (d *eventDispatcher) handleToolListChanged(_ context.Context, _ *mcp.ToolListChangedRequest) {
	select {
	case d.tools <- struct{}{}:
	default:
	}
}

func (d *eventDispatcher) enqueue(ev upstreamEvent) {
	if d == nil {
		return
	}
	select {
	case <-d.stop:
		return
	default:
	}
	select {
	case d.ch <- ev:
	case <-d.stop:
	default:
		if d.logger != nil {
			d.logger.Warn("dropped upstream event notification because callback queue is full",
				"func", "pool.eventDispatcher.enqueue",
				"server", d.poolKey,
				"session_id", d.sessionID,
				"event", string(ev.kind),
			)
		}
	}
}

// toolNoticePause is the least time between two tool list notices passed on,
// each of which costs a read of the list: a server may answer every read with
// another notice.
const toolNoticePause = time.Second

func (d *eventDispatcher) run() {
	defer close(d.done)
	var (
		next time.Time        // when a tool notice may be passed on again
		due  <-chan time.Time // set while one waits for that
	)
	passOn := func() {
		due, next = nil, time.Now().Add(toolNoticePause)
		select {
		case <-d.tools: // came before the read that is about to be asked for
		default:
		}
		d.dispatch(upstreamEvent{kind: eventToolListChanged})
	}
	for {
		select {
		case <-d.stop:
			return
		default:
		}
		notices := d.tools
		if due != nil {
			notices = nil
		}
		select {
		case <-d.stop:
			return
		case ev := <-d.ch:
			d.dispatch(ev)
		case <-notices:
			if wait := time.Until(next); wait > 0 {
				due = time.After(wait)
				continue
			}
			passOn()
		case <-due:
			passOn()
		}
	}
}

func (d *eventDispatcher) dispatch(ev upstreamEvent) {
	switch ev.kind {
	case eventResourceUpdated:
		if d.callbacks.OnResourceUpdated != nil {
			d.callbacks.OnResourceUpdated(d.poolKey, d.sessionID, ev.rawURI)
		}
	case eventResourceSubscriptionEnded:
		if d.callbacks.OnResourceSubscriptionEnded != nil {
			d.callbacks.OnResourceSubscriptionEnded(d.poolKey, d.sessionID, ev.rawURI)
		}
	case eventResourceListChanged:
		if d.callbacks.OnResourceListChanged != nil {
			d.callbacks.OnResourceListChanged(d.poolKey, d.sessionID)
		}
	case eventPromptListChanged:
		if d.callbacks.OnPromptListChanged != nil {
			d.callbacks.OnPromptListChanged(d.poolKey, d.sessionID)
		}
	case eventToolListChanged:
		if d.callbacks.OnToolListChanged != nil {
			d.callbacks.OnToolListChanged(d.poolKey, d.sessionID)
		}
	}
}

func (d *eventDispatcher) close() {
	if d == nil {
		return
	}
	d.stopOnce.Do(func() {
		close(d.stop)
	})
	// Bound teardown wait so a stalled or re-entrant callback calling Upstream.Close
	// cannot deadlock shutdown.
	timer := time.NewTimer(eventCloseGrace)
	defer timer.Stop()
	select {
	case <-d.done:
	case <-timer.C:
	}
}

type upstreamSnapshot struct {
	capabilities      *mcp.ServerCapabilities
	tools             []*mcp.Tool
	resources         []*mcp.Resource
	resourceTemplates []*mcp.ResourceTemplate
	prompts           []*mcp.Prompt
}

func introspectUpstream(
	ctx context.Context,
	session *mcp.ClientSession,
	serverName string,
	opts resolvedOptions,
) (upstreamSnapshot, string, error) {
	timeout, logger := opts.listToolsTimeout, opts.logger
	tools, err := listTools(ctx, session, timeout, opts.maxTools)
	if err != nil {
		return upstreamSnapshot{}, "list tools", err
	}
	if len(tools) == 0 && offersTools(sessionCapabilities(session)) && !knownEmpty(ctx) {
		var answered bool
		tools, answered, err = listToolsAgain(ctx, session, serverName, opts)
		if err != nil {
			return upstreamSnapshot{}, "list tools", err
		}
		if answered && len(tools) == 0 {
			rememberEmpty(ctx)
		}
	}
	if opts.toolsOnly {
		return upstreamSnapshot{capabilities: cloneServerCapabilities(sessionCapabilities(session)), tools: tools}, "", nil
	}
	resources, err := listResources(ctx, session, serverName, timeout, logger)
	if err != nil {
		return upstreamSnapshot{}, "list resources", err
	}
	templates, err := listResourceTemplates(ctx, session, serverName, timeout, logger)
	if err != nil {
		return upstreamSnapshot{}, "list resource templates", err
	}
	prompts, err := listPrompts(ctx, session, serverName, timeout, logger)
	if err != nil {
		return upstreamSnapshot{}, "list prompts", err
	}
	return upstreamSnapshot{
		capabilities:      cloneServerCapabilities(sessionCapabilities(session)),
		tools:             tools,
		resources:         resources,
		resourceTemplates: templates,
		prompts:           prompts,
	}, "", nil
}

// listToolsAgain covers a server that lists nothing while it is still starting.
// A second read that fails leaves the empty list, unanswered; only a done ctx is
// an error.
func listToolsAgain(
	ctx context.Context,
	session *mcp.ClientSession,
	serverName string,
	opts resolvedOptions,
) (tools []*mcp.Tool, answered bool, err error) {
	select {
	case <-time.After(emptyListWait):
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	tools, err = listTools(ctx, session, opts.listToolsTimeout, opts.maxTools)
	if err != nil {
		if logger := opts.logger; logger != nil {
			logger.Warn("upstream listed no tools and the second read failed",
				"func", "pool.listToolsAgain", "server", serverName, "error", err)
		}
		return []*mcp.Tool{}, false, ctx.Err()
	}
	return tools, true, nil
}

// emptyServers holds the servers that were still empty after a second read, so
// that connecting again soon does not wait again. It is shared by all pools: one
// program may connect through a short-lived pool first and then through another.
// An entry lasts emptyRemembered, and holds a RoundTripper weakly: the value can
// keep the whole of its owner in memory, and an address can be another's soon after.
var emptyServers sync.Map // emptyKey to time.Time

const emptyRemembered = time.Minute

type emptyKey struct {
	name, url, command string
	roundTripper       weak.Pointer[byte]
}

type emptyContextKey struct{}

func withEmptyKey(ctx context.Context, spec UpstreamSpec) context.Context {
	var transport weak.Pointer[byte]
	if spec.RoundTripper != nil {
		v := reflect.ValueOf(spec.RoundTripper)
		if v.Kind() != reflect.Pointer {
			return ctx // nothing to know it by
		}
		transport = weak.Make((*byte)(v.UnsafePointer()))
	}
	return context.WithValue(ctx, emptyContextKey{}, emptyKey{
		name: spec.Name, url: spec.URL, roundTripper: transport,
		command: strings.Join(append([]string{spec.Command}, spec.Args...), "\x00"),
	})
}

func knownEmpty(ctx context.Context) bool {
	at, ok := emptyServers.Load(ctx.Value(emptyContextKey{}))
	return ok && time.Since(at.(time.Time)) < emptyRemembered
}

func rememberEmpty(ctx context.Context) {
	key := ctx.Value(emptyContextKey{})
	if key == nil {
		return
	}
	emptyServers.Range(func(k, at any) bool {
		if time.Since(at.(time.Time)) >= emptyRemembered {
			emptyServers.Delete(k)
		}
		return true
	})
	emptyServers.Store(key, time.Now())
}

func offersTools(caps *mcp.ServerCapabilities) bool {
	return caps != nil && caps.Tools != nil
}

func sessionCapabilities(session *mcp.ClientSession) *mcp.ServerCapabilities {
	if session == nil {
		return nil
	}
	initRes := session.InitializeResult()
	if initRes == nil {
		return nil
	}
	return initRes.Capabilities
}

func isMethodUnsupportedError(err error) bool {
	var rpcErr *jsonrpc.Error
	if !errors.As(err, &rpcErr) {
		return false
	}
	return rpcErr.Code == jsonrpc.CodeMethodNotFound || rpcErr.Code == codeUnsupportedMethod
}

func logUnsupportedList(logger *slog.Logger, fn, serverName, method string, err error) {
	if logger == nil {
		return
	}
	logger.Debug("upstream does not implement optional list method; treating as empty",
		"func", fn,
		"server", serverName,
		"method", method,
		"error", err,
	)
}

func listResources(
	ctx context.Context,
	session *mcp.ClientSession,
	serverName string,
	timeout time.Duration,
	logger *slog.Logger,
) ([]*mcp.Resource, error) {
	caps := sessionCapabilities(session)
	if caps == nil || caps.Resources == nil {
		return []*mcp.Resource{}, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resources := make([]*mcp.Resource, 0)
	for res, err := range session.Resources(listCtx, nil) {
		if err != nil {
			if isMethodUnsupportedError(err) {
				logUnsupportedList(logger, "pool.listResources", serverName, "resources/list", err)
				return []*mcp.Resource{}, nil
			}
			return nil, err
		}
		resources = append(resources, res)
	}
	return resources, nil
}

func listResourceTemplates(
	ctx context.Context,
	session *mcp.ClientSession,
	serverName string,
	timeout time.Duration,
	logger *slog.Logger,
) ([]*mcp.ResourceTemplate, error) {
	caps := sessionCapabilities(session)
	if caps == nil || caps.Resources == nil {
		return []*mcp.ResourceTemplate{}, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	templates := make([]*mcp.ResourceTemplate, 0)
	for tmpl, err := range session.ResourceTemplates(listCtx, nil) {
		if err != nil {
			if isMethodUnsupportedError(err) {
				logUnsupportedList(logger, "pool.listResourceTemplates", serverName, "resources/templates/list", err)
				return []*mcp.ResourceTemplate{}, nil
			}
			return nil, err
		}
		templates = append(templates, tmpl)
	}
	return templates, nil
}

func listPrompts(
	ctx context.Context,
	session *mcp.ClientSession,
	serverName string,
	timeout time.Duration,
	logger *slog.Logger,
) ([]*mcp.Prompt, error) {
	caps := sessionCapabilities(session)
	if caps == nil || caps.Prompts == nil {
		return []*mcp.Prompt{}, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	prompts := make([]*mcp.Prompt, 0)
	for prompt, err := range session.Prompts(listCtx, nil) {
		if err != nil {
			if isMethodUnsupportedError(err) {
				logUnsupportedList(logger, "pool.listPrompts", serverName, "prompts/list", err)
				return []*mcp.Prompt{}, nil
			}
			return nil, err
		}
		prompts = append(prompts, prompt)
	}
	return prompts, nil
}

func (u *Upstream) acquireSlot(ctx context.Context) (func(), error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	select {
	case u.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-u.done:
		return nil, ErrUpstreamClosed
	case <-u.gate.draining():
		return nil, ErrPoolClosed
	}

	u.inflight.Add(1)
	release := func() {
		u.inflight.Add(-1)
		<-u.sem
	}
	if !u.Healthy() {
		release()
		return nil, ErrUpstreamClosed
	}
	return release, nil
}

// ServerCapabilities returns a defensive copy of the capabilities advertised by the upstream.
func (u *Upstream) ServerCapabilities() *mcp.ServerCapabilities {
	return cloneServerCapabilities(u.capabilities)
}

// Resources returns a defensive copy of the cached resource definitions for this upstream.
func (u *Upstream) Resources() []*mcp.Resource {
	u.resourcesMu.RLock()
	defer u.resourcesMu.RUnlock()
	return cloneResources(u.resources)
}

// ResourceTemplates returns a defensive copy of the cached resource template definitions.
func (u *Upstream) ResourceTemplates() []*mcp.ResourceTemplate {
	u.resourcesMu.RLock()
	defer u.resourcesMu.RUnlock()
	return cloneResourceTemplates(u.resourceTemplates)
}

// Prompts returns a defensive copy of the cached prompt definitions for this upstream.
func (u *Upstream) Prompts() []*mcp.Prompt {
	u.promptsMu.RLock()
	defer u.promptsMu.RUnlock()
	return clonePrompts(u.prompts)
}

// RefreshResources re-queries the upstream's paginated resources/list endpoint and updates the cache.
func (u *Upstream) RefreshResources(ctx context.Context) ([]*mcp.Resource, error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resources, err := listResources(ctx, u.session, u.spec.Name, u.listToolsTimeout, u.logger)
	if err != nil {
		err = u.classifyCallError(ctx, err)
		return nil, fmt.Errorf("refresh resources for upstream %q: %w", u.spec.Name, err)
	}
	u.resourcesMu.Lock()
	u.resources = resources
	u.resourcesMu.Unlock()
	return cloneResources(resources), nil
}

// RefreshResourceTemplates re-queries the upstream's paginated resources/templates/list endpoint
// and updates the cache.
func (u *Upstream) RefreshResourceTemplates(ctx context.Context) ([]*mcp.ResourceTemplate, error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	templates, err := listResourceTemplates(ctx, u.session, u.spec.Name, u.listToolsTimeout, u.logger)
	if err != nil {
		err = u.classifyCallError(ctx, err)
		return nil, fmt.Errorf("refresh resource templates for upstream %q: %w", u.spec.Name, err)
	}
	u.resourcesMu.Lock()
	u.resourceTemplates = templates
	u.resourcesMu.Unlock()
	return cloneResourceTemplates(templates), nil
}

// RefreshPrompts re-queries the upstream's paginated prompts/list endpoint and updates the cache.
func (u *Upstream) RefreshPrompts(ctx context.Context) ([]*mcp.Prompt, error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prompts, err := listPrompts(ctx, u.session, u.spec.Name, u.listToolsTimeout, u.logger)
	if err != nil {
		err = u.classifyCallError(ctx, err)
		return nil, fmt.Errorf("refresh prompts for upstream %q: %w", u.spec.Name, err)
	}
	u.promptsMu.Lock()
	u.prompts = prompts
	u.promptsMu.Unlock()
	return clonePrompts(prompts), nil
}

// ReadResource reads the resource identified by uri with bounded concurrency and zero retries.
// When sink is non-nil, a unique upstream progress token is minted and forwarded via a
// non-blocking per-call queue.
func (u *Upstream) ReadResource(
	ctx context.Context,
	uri string,
	sink ProgressSink,
) (*mcp.ReadResourceResult, error) {
	return u.ReadResourceWithOptions(ctx, uri, CallOptions{Progress: sink})
}

// ReadResourceWithOptions reads the resource identified by uri with bounded concurrency,
// zero automatic retries, and optional progress, MRTR continuation, and SEP-2575 log-level metadata.
func (u *Upstream) ReadResourceWithOptions(
	ctx context.Context,
	uri string,
	opts CallOptions,
) (*mcp.ReadResourceResult, error) {
	release, err := u.acquireSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	params := &mcp.ReadResourceParams{
		URI:            uri,
		InputResponses: maps.Clone(opts.InputResponses),
		RequestState:   opts.RequestState,
	}
	applyCallLogLevel(&params.Meta, opts)
	if opts.Progress != nil && u.progress != nil {
		tok, cleanup := u.progress.register(ctx, opts.Progress)
		params.SetProgressToken(tok)
		defer cleanup()
	}

	res, err := u.session.ReadResource(ctx, params)
	if err != nil {
		return nil, u.classifyCallError(ctx, err)
	}
	return res, nil
}

// GetPrompt retrieves prompt name with optional args using bounded concurrency and zero retries.
// When sink is non-nil, a unique upstream progress token is minted and forwarded via a
// non-blocking per-call queue.
func (u *Upstream) GetPrompt(
	ctx context.Context,
	name string,
	args map[string]string,
	sink ProgressSink,
) (*mcp.GetPromptResult, error) {
	return u.GetPromptWithOptions(ctx, name, args, CallOptions{Progress: sink})
}

// GetPromptWithOptions retrieves prompt name with optional args using bounded concurrency,
// zero automatic retries, and optional progress, MRTR continuation, and SEP-2575 log-level metadata.
func (u *Upstream) GetPromptWithOptions(
	ctx context.Context,
	name string,
	args map[string]string,
	opts CallOptions,
) (*mcp.GetPromptResult, error) {
	release, err := u.acquireSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	params := &mcp.GetPromptParams{
		Name:           name,
		Arguments:      maps.Clone(args),
		InputResponses: maps.Clone(opts.InputResponses),
		RequestState:   opts.RequestState,
	}
	applyCallLogLevel(&params.Meta, opts)
	if opts.Progress != nil && u.progress != nil {
		tok, cleanup := u.progress.register(ctx, opts.Progress)
		params.SetProgressToken(tok)
		defer cleanup()
	}

	res, err := u.session.GetPrompt(ctx, params)
	if err != nil {
		return nil, u.classifyCallError(ctx, err)
	}
	return res, nil
}

// Complete requests argument autocompletion suggestions with bounded concurrency.
func (u *Upstream) Complete(ctx context.Context, params *mcp.CompleteParams) (*mcp.CompleteResult, error) {
	release, err := u.acquireSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	res, err := u.session.Complete(ctx, params)
	if err != nil {
		return nil, u.classifyCallError(ctx, err)
	}
	return res, nil
}

type trackedResourceSub struct {
	gen     uint64
	acked   bool
	pending []chan error
}

// resourceSubTracker correlates 2026-07-28 (SEP-2575) subscriptions/listen
// streams with notifications/subscriptions/acknowledged so Upstream.Subscribe
// waits for acknowledgement or failure and unexpected stream termination fires
// OnResourceSubscriptionEnded.
type resourceSubTracker struct {
	mu       sync.Mutex
	upstream *Upstream
	closed   bool
	closeErr error
	nextGen  uint64
	subs     map[string]*trackedResourceSub
}

func newResourceSubTracker() *resourceSubTracker {
	return &resourceSubTracker{
		subs: make(map[string]*trackedResourceSub),
	}
}

func (t *resourceSubTracker) attachUpstream(u *Upstream) {
	t.mu.Lock()
	t.upstream = u
	t.mu.Unlock()
}

func (t *resourceSubTracker) getUpstream() *Upstream {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.upstream
}

func (t *resourceSubTracker) installMiddleware(client *mcp.Client) {
	client.AddReceivingMiddleware(t.receivingMiddleware())
	client.AddSendingMiddleware(t.sendingMiddleware())
}

func (t *resourceSubTracker) receivingMiddleware() mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err != nil || method != notificationSubscriptionsAck || !mcp.HasParams(req) {
				return res, err
			}
			if params, ok := req.GetParams().(*mcp.SubscriptionsAcknowledgedParams); ok && params != nil {
				t.markAcknowledged(params.Notifications.ResourceSubscriptions)
			}
			return res, err
		}
	}
}

func (t *resourceSubTracker) sendingMiddleware() mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(listenCtx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != methodSubscriptionsListen || !mcp.HasParams(req) {
				return next(listenCtx, method, req)
			}
			params, ok := req.GetParams().(*mcp.SubscriptionsListenParams)
			if !ok || params == nil || params.Notifications == nil || len(params.Notifications.ResourceSubscriptions) == 0 {
				return next(listenCtx, method, req)
			}
			if listenCtx.Err() != nil {
				return next(listenCtx, method, req)
			}

			uris := slices.Clone(params.Notifications.ResourceSubscriptions)
			streamGens := t.captureStreamGens(uris)
			res, err := next(listenCtx, method, req)
			if listenCtx.Err() != nil {
				return res, err
			}
			t.handleUnexpectedListenEnd(listenCtx, uris, streamGens, err)
			return res, err
		}
	}
}

func (t *resourceSubTracker) captureStreamGens(uris []string) map[string]uint64 {
	gens := make(map[string]uint64, len(uris))
	t.mu.Lock()
	for _, uri := range uris {
		if entry := t.subs[uri]; entry != nil {
			gens[uri] = entry.gen
		}
	}
	t.mu.Unlock()
	return gens
}

func (t *resourceSubTracker) markAcknowledged(uris []string) {
	if len(uris) == 0 {
		return
	}
	var waiters []chan error
	t.mu.Lock()
	for _, uri := range uris {
		entry := t.subs[uri]
		if entry == nil {
			continue
		}
		entry.acked = true
		waiters = append(waiters, entry.pending...)
		entry.pending = nil
	}
	t.mu.Unlock()

	for _, ch := range waiters {
		ch <- nil
	}
}

func (t *resourceSubTracker) handleUnexpectedListenEnd(
	listenCtx context.Context,
	uris []string,
	streamGens map[string]uint64,
	callErr error,
) {
	u := t.getUpstream()
	if u != nil && u.closed.Load() {
		return
	}

	var session *mcp.ClientSession
	if u != nil {
		session = u.session
	}
	waiters, endedURIs := t.finishStreamEnded(listenCtx, session, uris, streamGens)
	if len(waiters) == 0 && len(endedURIs) == 0 {
		return
	}

	waitErr := callErr
	if waitErr != nil && u != nil {
		// Use context.Background() because listenCtx was already verified non-cancelled
		// before finishStreamEnded cleared go-sdk's subscription map entry.
		waitErr = u.classifyCallError(context.Background(), waitErr)
	}
	if waitErr == nil {
		waitErr = ErrSubscriptionEnded
	}

	for _, ch := range waiters {
		ch <- waitErr
	}
	if u != nil && !u.closed.Load() {
		for _, uri := range endedURIs {
			u.events.notifyResourceSubscriptionEnded(uri)
		}
	}
}

func (t *resourceSubTracker) finishStreamEnded(
	listenCtx context.Context,
	session *mcp.ClientSession,
	uris []string,
	streamGens map[string]uint64,
) ([]chan error, []string) {
	var (
		waiters   []chan error
		endedURIs []string
	)
	t.mu.Lock()
	if listenCtx.Err() == nil && !t.closed {
		for _, uri := range uris {
			gen, tracked := streamGens[uri]
			entry := t.subs[uri]
			if !tracked || entry == nil || entry.gen != gen {
				continue
			}
			// Clear go-sdk's resourceSubs entry before resolving callers or firing
			// OnResourceSubscriptionEnded so an immediate re-Subscribe opens a fresh
			// listen stream rather than colliding with the dying goroutine's entry.
			if session != nil {
				_ = session.Unsubscribe(context.Background(), &mcp.UnsubscribeParams{URI: uri})
			}
			waiters = append(waiters, entry.pending...)
			delete(t.subs, uri)
			endedURIs = append(endedURIs, uri)
		}
	}
	t.mu.Unlock()
	return waiters, endedURIs
}

func (t *resourceSubTracker) beginSubscribe(
	ctx context.Context,
	session *mcp.ClientSession,
	uri string,
) (waitCh chan error, alreadyAcked bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil, false, t.closeErr
	}
	if entry := t.subs[uri]; entry != nil {
		if entry.acked {
			return nil, true, nil
		}
		ch := make(chan error, 1)
		entry.pending = append(entry.pending, ch)
		return ch, false, nil
	}

	ch := make(chan error, 1)
	t.nextGen++
	entry := &trackedResourceSub{
		gen:     t.nextGen,
		pending: []chan error{ch},
	}
	if err := session.Subscribe(ctx, &mcp.SubscribeParams{URI: uri}); err != nil {
		return nil, false, err
	}
	t.subs[uri] = entry
	return ch, false, nil
}

func (t *resourceSubTracker) cancelWaiter(
	session *mcp.ClientSession,
	uri string,
	ch chan error,
) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry := t.subs[uri]
	if entry == nil || !removePendingWaiter(entry, ch) {
		return false
	}
	if !entry.acked && len(entry.pending) == 0 {
		delete(t.subs, uri)
		if session != nil {
			_ = session.Unsubscribe(context.Background(), &mcp.UnsubscribeParams{URI: uri})
		}
	}
	return true
}

func (t *resourceSubTracker) unsubscribe(
	ctx context.Context,
	session *mcp.ClientSession,
	uri string,
) error {
	t.mu.Lock()
	var waiters []chan error
	if entry := t.subs[uri]; entry != nil {
		waiters = entry.pending
		delete(t.subs, uri)
	}
	err := session.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: uri})
	t.mu.Unlock()

	for _, ch := range waiters {
		ch <- context.Canceled
	}
	return err
}

func (t *resourceSubTracker) failAll(err error) {
	if err == nil {
		err = ErrUpstreamClosed
	}
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		t.closeErr = err
	}
	var waiters []chan error
	for _, entry := range t.subs {
		waiters = append(waiters, entry.pending...)
	}
	clear(t.subs)
	t.mu.Unlock()

	for _, ch := range waiters {
		ch <- err
	}
}

func removePendingWaiter(entry *trackedResourceSub, target chan error) bool {
	for i, ch := range entry.pending {
		if ch == target {
			entry.pending = slices.Delete(entry.pending, i, i+1)
			return true
		}
	}
	return false
}

func (u *Upstream) usesSEP2575() bool {
	return u.ProtocolVersion() >= sep2575ProtocolVersion
}

// Subscribe registers for upstream resource update notifications for uri without blocking on u.sem.
// On protocol version 2026-07-28, Subscribe waits for notifications/subscriptions/acknowledged
// (or stream rejection/termination) rather than returning before the listen stream is established.
func (u *Upstream) Subscribe(ctx context.Context, uri string) error {
	if !u.Healthy() {
		return ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !u.usesSEP2575() || u.subs == nil {
		if err := u.session.Subscribe(ctx, &mcp.SubscribeParams{URI: uri}); err != nil {
			return u.classifyCallError(ctx, err)
		}
		return nil
	}

	ch, alreadyAcked, err := u.subs.beginSubscribe(ctx, u.session, uri)
	if err != nil {
		return err
	}
	if alreadyAcked {
		return nil
	}

	select {
	case waitErr := <-ch:
		return waitErr
	case <-ctx.Done():
		if u.subs.cancelWaiter(u.session, uri, ch) {
			return ctx.Err()
		}
		return <-ch
	}
}

// Unsubscribe cancels upstream resource update notifications for uri without blocking on u.sem.
func (u *Upstream) Unsubscribe(ctx context.Context, uri string) error {
	if !u.Healthy() {
		return ErrUpstreamClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if u.usesSEP2575() && u.subs != nil {
		if err := u.subs.unsubscribe(ctx, u.session, uri); err != nil {
			return u.classifyCallError(ctx, err)
		}
		return nil
	}
	if err := u.session.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: uri}); err != nil {
		return u.classifyCallError(ctx, err)
	}
	return nil
}

func cloneServerCapabilities(caps *mcp.ServerCapabilities) *mcp.ServerCapabilities {
	if caps == nil {
		return nil
	}
	out := *caps
	out.Experimental = deepCloneMap(caps.Experimental)
	out.Extensions = deepCloneMap(caps.Extensions)
	out.Completions = clonePtr(caps.Completions)
	//nolint:staticcheck // SA1019: preserve upstream Logging capability during SEP-2577 deprecation window
	out.Logging = clonePtr(caps.Logging)
	out.Prompts = clonePtr(caps.Prompts)
	out.Resources = clonePtr(caps.Resources)
	out.Tools = clonePtr(caps.Tools)
	return &out
}

func cloneResources(in []*mcp.Resource) []*mcp.Resource {
	if len(in) == 0 {
		return []*mcp.Resource{}
	}
	out := make([]*mcp.Resource, len(in))
	for i, r := range in {
		out[i] = cloneResource(r)
	}
	return out
}

func cloneResource(r *mcp.Resource) *mcp.Resource {
	if r == nil {
		return nil
	}
	cp := *r
	cp.Meta = deepCloneMap(r.Meta)
	cp.Annotations = cloneAnnotations(r.Annotations)
	cp.Icons = cloneIcons(r.Icons)
	return &cp
}

func cloneResourceTemplates(in []*mcp.ResourceTemplate) []*mcp.ResourceTemplate {
	if len(in) == 0 {
		return []*mcp.ResourceTemplate{}
	}
	out := make([]*mcp.ResourceTemplate, len(in))
	for i, tmpl := range in {
		out[i] = cloneResourceTemplate(tmpl)
	}
	return out
}

func cloneResourceTemplate(tmpl *mcp.ResourceTemplate) *mcp.ResourceTemplate {
	if tmpl == nil {
		return nil
	}
	cp := *tmpl
	cp.Meta = deepCloneMap(tmpl.Meta)
	cp.Annotations = cloneAnnotations(tmpl.Annotations)
	cp.Icons = cloneIcons(tmpl.Icons)
	return &cp
}

func clonePrompts(in []*mcp.Prompt) []*mcp.Prompt {
	if len(in) == 0 {
		return []*mcp.Prompt{}
	}
	out := make([]*mcp.Prompt, len(in))
	for i, p := range in {
		out[i] = clonePrompt(p)
	}
	return out
}

func clonePrompt(p *mcp.Prompt) *mcp.Prompt {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Meta = deepCloneMap(p.Meta)
	if p.Arguments != nil {
		cp.Arguments = make([]*mcp.PromptArgument, len(p.Arguments))
		for i, arg := range p.Arguments {
			cp.Arguments[i] = clonePtr(arg)
		}
	}
	cp.Icons = cloneIcons(p.Icons)
	return &cp
}

func cloneAnnotations(a *mcp.Annotations) *mcp.Annotations {
	if a == nil {
		return nil
	}
	cp := *a
	cp.Audience = slices.Clone(a.Audience)
	return &cp
}

func cloneIcons(icons []mcp.Icon) []mcp.Icon {
	if icons == nil {
		return nil
	}
	out := make([]mcp.Icon, len(icons))
	for i, icon := range icons {
		icon.Sizes = slices.Clone(icon.Sizes)
		out[i] = icon
	}
	return out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

func deepCloneMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = deepCloneAny(v)
	}
	return out
}

func deepCloneAny(v any) any {
	switch val := v.(type) {
	case map[string]any:
		return deepCloneMap(val)
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = deepCloneAny(item)
		}
		return out
	default:
		return v
	}
}
