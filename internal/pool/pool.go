package pool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// Options configures Pool timeouts, logging, environment lookup, HTTP/OAuth clients, and stderr handling.
type Options struct {
	Logger            *slog.Logger
	ClientInfo        *mcp.Implementation               // default: {Name: "mcp-hub", Version: "dev"}
	ConnectTimeout    time.Duration                     // default: 15s
	ListToolsTimeout  time.Duration                     // default: 15s
	TerminateDuration time.Duration                     // default: 3s
	EnvLookup         func(string) (string, bool)       // default: os.LookupEnv
	StderrWriter      func(serverName string) io.Writer // optional override; default bounded slog line writer
	HTTPClient        *http.Client                      // optional base client (transport/TLS cloned; Timeout kept 0 for SSE)
	TokenStore        auth.Store
	Events            *UpstreamEventCallbacks // optional; leave nil during cold sync to avoid background subscriptions/listen
	// NeutralHints keeps this program's commands and config file out of
	// authentication errors, for a caller that is another program.
	NeutralHints bool

	// Tokens gives the source of the token for a server with auth "bearer" or
	// "oauth"; nil is DefaultTokens. The pool asks when it connects, and the
	// connection keeps the source.
	Tokens func(spec UpstreamSpec) auth.TokenSource

	// Fresh is how old a list may be before FreshTools, RereadTools and
	// FreshLists read it again. Zero is DefaultFresh. A negative value keeps the
	// first list and asks for no tools/list_changed notices.
	Fresh time.Duration
	// RetryMax is the longest pause after failed connects to a shared server.
	// <= 0 is DefaultRetryMax.
	RetryMax time.Duration
	// CloseGrace is DefaultCloseGrace when zero.
	CloseGrace time.Duration
	Now        func() time.Time // default: time.Now

	// ToolsOnly connects without reading resources and prompts.
	ToolsOnly bool
	// MaxTools is the most tools taken from one server; the list is read no
	// further. Zero takes them all.
	MaxTools int
	// NoInputRounds returns a server's request for input to the caller as the
	// result, and sends nothing again.
	NoInputRounds bool
}

// DefaultFresh is Options.Fresh when that is zero.
const DefaultFresh = 10 * time.Minute

type resolvedOptions struct {
	logger            *slog.Logger
	clientInfo        *mcp.Implementation
	connectTimeout    time.Duration
	listToolsTimeout  time.Duration
	terminateDuration time.Duration
	envLookup         func(string) (string, bool)
	stderrWriter      func(serverName string) io.Writer
	httpClient        *http.Client
	tokens            func(spec UpstreamSpec) auth.TokenSource
	events            *UpstreamEventCallbacks
	subTracker        *resourceSubTracker
	bridge            *SessionBridge
	neutralHints      bool
	fresh             time.Duration
	retryMax          time.Duration
	closeGrace        time.Duration
	now               func() time.Time
	marks             *listMarks
	countPanic        func(server string) int
	toolsOnly         bool
	maxTools          int
	noInputRounds     bool
	abort             context.Context // ends to cut requests and processes
	closing           context.Context // ends when the pool begins to close
	asking            context.Context // ends what a server has asked the client
}

// DefaultTokens is the source of spec's token where Options.Tokens gives none:
// the stored sign-in for "oauth", and otherwise the variable that auth_env names.
func (o Options) DefaultTokens(spec UpstreamSpec) auth.TokenSource {
	if spec.Auth == AuthOAuth {
		return auth.NewStoredTokens(auth.StoredTokensOptions{
			Server: spec.label(), Key: spec.Name, Endpoint: spec.URL,
			Store: o.TokenStore, HTTPClient: o.HTTPClient, Logger: o.Logger,
		})
	}
	return auth.EnvTokens{Server: spec.label(), Endpoint: spec.URL, Variable: spec.AuthEnv, Lookup: o.EnvLookup}
}

func resolveOptions(opts Options) resolvedOptions {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	var clientInfo *mcp.Implementation
	if opts.ClientInfo != nil {
		cp := *opts.ClientInfo
		clientInfo = &cp
	} else {
		clientInfo = &mcp.Implementation{Name: "mcp-hub", Version: "dev"}
	}
	connectTimeout := opts.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = defaultConnectTimeout
	}
	listToolsTimeout := opts.ListToolsTimeout
	if listToolsTimeout <= 0 {
		listToolsTimeout = defaultListToolsTimeout
	}
	terminateDuration := opts.TerminateDuration
	if terminateDuration <= 0 {
		terminateDuration = defaultTerminateDuration
	}
	envLookup := opts.EnvLookup
	if envLookup == nil {
		envLookup = os.LookupEnv
	}
	tokens := opts.Tokens
	if tokens == nil {
		opts.Logger, opts.EnvLookup = logger, envLookup
		tokens = opts.DefaultTokens
	}
	var events *UpstreamEventCallbacks
	if opts.Events != nil {
		cp := *opts.Events
		if cp.hasAny() {
			events = &cp
		}
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return resolvedOptions{
		logger:            logger,
		clientInfo:        clientInfo,
		connectTimeout:    connectTimeout,
		listToolsTimeout:  listToolsTimeout,
		terminateDuration: terminateDuration,
		envLookup:         envLookup,
		stderrWriter:      opts.StderrWriter,
		httpClient:        opts.HTTPClient,
		tokens:            tokens,
		events:            events,
		neutralHints:      opts.NeutralHints,
		toolsOnly:         opts.ToolsOnly,
		maxTools:          opts.MaxTools,
		noInputRounds:     opts.NoInputRounds,
		fresh:             cmp.Or(opts.Fresh, DefaultFresh),
		retryMax:          cmp.Or(max(opts.RetryMax, 0), DefaultRetryMax),
		closeGrace:        cmp.Or(opts.CloseGrace, DefaultCloseGrace),
		abort:             context.Background(),
		closing:           context.Background(),
		asking:            context.Background(),
		now:               now,
	}
}

// UpstreamStatus summarizes the live state of an upstream managed by the pool.
type UpstreamStatus struct {
	Name      string
	Scope     string
	State     string
	ToolCount int
	Inflight  int
	LastError string
}

type pendingStart struct {
	spec    UpstreamSpec
	done    chan struct{}
	cancel  context.CancelFunc
	evicted bool
	hint    *retryHint
	u       *Upstream
	err     error
}

type pendingSessionStart struct {
	spec     UpstreamSpec
	done     chan struct{}
	cancel   context.CancelFunc
	released bool
	waiting  int  // the calls that wait for it, the one that made it too
	givenUp  bool // the last of them gave up, which ended it
	u        *Upstream
	err      error
}

// Pool manages session-scoped and shared-scoped stdio MCP upstream processes.
type Pool struct {
	opts resolvedOptions

	poolCtx    context.Context
	poolCancel context.CancelFunc
	startWG    sync.WaitGroup
	// abort cuts every request and child process, for what did not close in time.
	abort context.CancelFunc

	mu             sync.Mutex
	closed         bool
	shared         map[string]*Upstream
	starting       map[string]*pendingStart
	sessions       map[string]map[string]*Upstream
	sessionStarts  map[string]map[*pendingSessionStart]struct{}
	sessionBridges map[string]*SessionBridge
	backoffs       map[string]*backoff
	tracked        []*Upstream // all that may still have a goroutine

	closeDone chan struct{} // closed once the first Close has its result
	closeErr  error

	panicMu sync.Mutex
	panics  map[string]int
}

// New constructs a Pool with the provided options and defaults.
func New(opts Options) *Pool {
	poolCtx, poolCancel := context.WithCancel(context.Background())
	abortCtx, abort := context.WithCancel(context.Background())
	p := &Pool{
		abort:          abort,
		opts:           resolveOptions(opts),
		poolCtx:        poolCtx,
		poolCancel:     poolCancel,
		shared:         make(map[string]*Upstream),
		starting:       make(map[string]*pendingStart),
		sessions:       make(map[string]map[string]*Upstream),
		sessionStarts:  make(map[string]map[*pendingSessionStart]struct{}),
		sessionBridges: make(map[string]*SessionBridge),
		backoffs:       make(map[string]*backoff),
		closeDone:      make(chan struct{}),
		panics:         make(map[string]int),
	}
	p.opts.countPanic = p.countPanic
	p.opts.abort, p.opts.closing = abortCtx, poolCtx
	return p
}

func (p *Pool) countPanic(server string) (earlier int) {
	p.panicMu.Lock()
	defer p.panicMu.Unlock()
	earlier = p.panics[server]
	p.panics[server]++
	return earlier
}

// SetSessionBridge registers or clears the bidirectional SessionBridge used for
// newly acquired ScopeSession upstreams belonging to sessionID. Passing nil deletes
// any existing bridge for sessionID. ScopeShared upstreams never receive a bridge.
func (p *Pool) SetSessionBridge(sessionID string, bridge *SessionBridge) {
	if sessionID == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if bridge == nil {
		delete(p.sessionBridges, sessionID)
		return
	}
	cp := *bridge
	p.sessionBridges[sessionID] = &cp
}

// SessionUpstreams returns a snapshot of the currently tracked live ScopeSession
// upstreams associated with sessionID, sorted deterministically by server name.
func (p *Pool) SessionUpstreams(sessionID string) []*Upstream {
	if sessionID == "" {
		return nil
	}
	p.mu.Lock()
	sessMap := p.sessions[sessionID]
	var out []*Upstream
	if len(sessMap) > 0 {
		out = make([]*Upstream, 0, len(sessMap))
		for _, u := range sessMap {
			if u != nil && u.Healthy() {
				out = append(out, u)
			}
		}
	}
	p.mu.Unlock()

	slices.SortFunc(out, func(a, b *Upstream) int {
		return cmp.Compare(a.Name(), b.Name())
	})
	return out
}

// Acquire returns a healthy upstream for spec, spawning one if needed.
// Shared upstreams are deduplicated across callers via singleflight; session
// upstreams require a non-empty sessionID and are bound to that session and cwd.
func (p *Pool) Acquire(ctx context.Context, sessionID, cwd string, spec UpstreamSpec) (*Upstream, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	spec = spec.Normalized()
	if spec.Scope == ScopeShared {
		return p.acquireShared(ctx, spec)
	}
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: sessionID is required for session scope", ErrInvalidSpec)
	}
	return p.acquireSession(ctx, sessionID, cwd, spec)
}

func (p *Pool) acquireShared(ctx context.Context, spec UpstreamSpec) (*Upstream, error) {
	for {
		now := p.backoffClock()
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}

		var stale *Upstream
		if existing, ok := p.shared[spec.Name]; ok {
			if existing.Healthy() && existing.SpecEqual(spec) {
				p.mu.Unlock()
				return existing, nil
			}
			delete(p.shared, spec.Name)
			stale = existing
		}

		if pending, ok := p.starting[spec.Name]; ok {
			p.mu.Unlock()
			if stale != nil {
				stale.retire()
			}
			u, retry, err := waitPendingShared(ctx, pending, spec)
			if retry {
				continue
			}
			return u, err
		}

		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			if stale != nil {
				stale.retire()
			}
			return nil, err
		}

		if wait, last := p.backingOffLocked(spec, now); wait > 0 {
			p.mu.Unlock()
			if stale != nil {
				stale.retire()
			}
			// Formatting last runs its Error method, so not under the lock.
			return nil, fmt.Errorf("%w, not tried again for %s: %w", ErrBackingOff, max(wait.Round(time.Second), time.Second), last)
		}

		// Derive shared startCtx from p.poolCtx so a short deadline on one caller
		// does not abort a shared start for healthy concurrent waiters.
		startCtx, cancel := context.WithCancel(p.poolCtx)
		pending := &pendingStart{
			spec:   spec,
			done:   make(chan struct{}),
			cancel: cancel,
		}
		pending.hint = &retryHint{}
		startCtx = context.WithValue(startCtx, retryHintKey{}, pending.hint)
		p.starting[spec.Name] = pending
		p.startWG.Add(1)
		p.mu.Unlock()

		panicked := func() int { return p.countPanic(spec.Name) }
		goSafe(p.opts.logger, spec.Name, "connect", panicked, func() {
			p.runSharedStart(startCtx, cancel, spec, pending, stale)
		})

		u, retry, err := waitPendingShared(ctx, pending, spec)
		if retry {
			continue
		}
		return u, err
	}
}

func waitPendingShared(ctx context.Context, pending *pendingStart, spec UpstreamSpec) (u *Upstream, retry bool, err error) {
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-pending.done:
		if !pending.spec.Equal(spec) {
			return nil, true, nil
		}
		if pending.err != nil {
			return nil, false, pending.err
		}
		return pending.u, false, nil
	}
}

func (p *Pool) runSharedStart(
	startCtx context.Context,
	cancel context.CancelFunc,
	spec UpstreamSpec,
	pending *pendingStart,
	stale *Upstream,
) {
	defer p.startWG.Done()
	defer cancel()
	finished := false
	defer func() {
		// Only a panic gets here unfinished; the waiters still need an answer.
		if !finished {
			p.finishSharedStart(spec.Name, pending, nil, errPanicked)
		}
	}()

	if stale != nil {
		stale.retire()
	}

	opts := p.opts
	// Shared upstreams must never attach a per-session SessionBridge.
	opts.bridge = nil
	u, err := connectUpstreamWithSession(startCtx, spec, "", "", opts)
	finished = true
	p.finishSharedStart(spec.Name, pending, u, err)
}

func (p *Pool) finishSharedStart(
	serverName string,
	pending *pendingStart,
	u *Upstream,
	connectErr error,
) {
	failure := p.describeFailure(connectErr)
	var logWait func()
	p.mu.Lock()
	if p.starting[serverName] == pending {
		delete(p.starting, serverName)
	}

	var closeAfter *Upstream
	err := connectErr
	switch {
	case p.closed:
		err = ErrPoolClosed
		closeAfter = u
	case pending.evicted:
		err = ErrUpstreamClosed
		closeAfter = u
	case err != nil:
		logWait = p.connectFailedLocked(pending, failure)
	default:
		delete(p.backoffs, serverName)
		p.shared[serverName] = u
		p.trackLocked(u)
		u.startMonitor(p.onSharedExit)
		pending.u = u
	}
	pending.err = err
	if closeAfter == nil {
		close(pending.done)
	}
	p.mu.Unlock()

	if closeAfter != nil {
		_ = closeAfter.Close()
		close(pending.done)
	}
	if logWait != nil {
		logWait()
	}
	if err != nil {
		return
	}
	p.opts.logger.Info("started shared upstream",
		"func", "pool.Pool.acquireShared",
		"server", serverName,
		"tools", u.toolCount(),
	)
}

// acquireSession starts spec for the session, or waits for the start that another
// call of the session has made, so that calls that arrive together start one server.
func (p *Pool) acquireSession(ctx context.Context, sessionID, cwd string, spec UpstreamSpec) (*Upstream, error) {
	for {
		existing, stale, ps, err := p.joinSessionStart(ctx, sessionID, cwd, spec)
		if stale != nil {
			stale.retire()
		}
		if err != nil || existing != nil {
			return existing, err
		}
		if err := waitPending(ctx, ps.done); err != nil {
			p.leaveSessionStart(ps)
			return nil, err
		}
		if ps.err != nil && ps.givenUp && !ps.released {
			continue // the start was ending for want of a call as this one came
		}
		return ps.u, ps.err
	}
}

// joinSessionStart returns the connection of the session, or the start to wait
// for, which it makes if there is none. The caller retires toRetire.
func (p *Pool) joinSessionStart(
	ctx context.Context,
	sessionID, cwd string,
	spec UpstreamSpec,
) (existing, toRetire *Upstream, start *pendingSessionStart, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, nil, nil, ErrPoolClosed
	}
	var stale *Upstream
	if cur := p.sessions[sessionID][spec.Name]; cur != nil {
		if cur.Healthy() && cur.SpecEqual(spec) {
			return cur, nil, nil, nil
		}
		delete(p.sessions[sessionID], spec.Name)
		stale = cur
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, stale, nil, ctxErr
	}
	for ps := range p.sessionStarts[sessionID] {
		if !ps.released && ps.u == nil && ps.spec.Equal(spec) {
			ps.waiting++
			return nil, stale, ps, nil
		}
	}

	// The start is not the caller's alone, so it does not end with ctx.
	startCtx, cancel := p.withPoolCancel(context.WithoutCancel(ctx))
	ps := &pendingSessionStart{spec: spec, done: make(chan struct{}), cancel: cancel, waiting: 1}
	if p.sessionStarts[sessionID] == nil {
		p.sessionStarts[sessionID] = make(map[*pendingSessionStart]struct{})
	}
	p.sessionStarts[sessionID][ps] = struct{}{}
	p.startWG.Add(1)
	opts := p.opts
	opts.bridge = p.sessionBridges[sessionID]
	panicked := func() int { return p.countPanic(spec.Name) }
	goSafe(p.opts.logger, spec.Name, "connect", panicked, func() {
		p.runSessionStart(startCtx, sessionID, cwd, ps, stale, opts)
	})
	return nil, nil, ps, nil
}

// leaveSessionStart is for a call that gives up. The last one ends the start, and
// returns once its process is gone.
func (p *Pool) leaveSessionStart(ps *pendingSessionStart) {
	p.mu.Lock()
	ps.waiting--
	last := ps.waiting == 0
	if last {
		ps.givenUp = true
		ps.cancel()
	}
	p.mu.Unlock()
	if last {
		<-ps.done
	}
}

func (p *Pool) runSessionStart(
	ctx context.Context,
	sessionID, cwd string,
	ps *pendingSessionStart,
	stale *Upstream,
	opts resolvedOptions,
) {
	defer p.startWG.Done()
	defer ps.cancel()
	// What the server asks the client ends with a start that is given up, whose
	// connection cannot close before. It outlives a start that goes well.
	asking, endAsking := context.WithCancel(context.Background())
	defer context.AfterFunc(ctx, endAsking)()
	opts.asking = asking
	var u *Upstream
	err := errPanicked // unless the connect returns
	defer func() { p.finishSessionStart(sessionID, ps, u, err) }()

	if stale != nil {
		stale.retire()
	}
	u, err = connectUpstreamWithSession(ctx, ps.spec, sessionID, cwd, opts)
}

func (p *Pool) finishSessionStart(sessionID string, ps *pendingSessionStart, u *Upstream, err error) {
	toClose := u
	p.mu.Lock()
	switch {
	case p.closed:
		err = ErrPoolClosed
	case ps.released:
		err = ErrUpstreamClosed
	case err != nil:
	case ps.waiting == 0:
		err = context.Canceled
	default:
		ps.u = u
		toClose = p.storeSessionUpstreamLocked(sessionID, ps.spec, u)
	}
	ps.err = err
	p.mu.Unlock()

	// The start lasts until toClose is closed: see retire.
	defer func() {
		p.mu.Lock()
		delete(p.sessionStarts[sessionID], ps)
		if len(p.sessionStarts[sessionID]) == 0 {
			delete(p.sessionStarts, sessionID)
		}
		p.mu.Unlock()
		close(ps.done)
	}()
	if toClose != nil {
		toClose.retire()
	}
	if err == nil {
		p.opts.logger.Info("started session upstream",
			"func", "pool.Pool.acquireSession",
			"session_id", sessionID,
			"server", ps.spec.Name,
			"tools", u.toolCount(),
		)
	}
}

// storeSessionUpstreamLocked returns the connection that u replaces, if any.
func (p *Pool) storeSessionUpstreamLocked(sessionID string, spec UpstreamSpec, u *Upstream) (replaced *Upstream) {
	sessMap := p.sessions[sessionID]
	if sessMap == nil {
		sessMap = make(map[string]*Upstream)
		p.sessions[sessionID] = sessMap
	}
	replaced = sessMap[spec.Name]
	sessMap[spec.Name] = u
	p.trackLocked(u)
	u.startMonitor(func(dead *Upstream) {
		p.onSessionExit(sessionID, dead)
	})
	return replaced
}

func (p *Pool) onSharedExit(u *Upstream) {
	p.mu.Lock()
	if p.shared[u.spec.Name] == u {
		delete(p.shared, u.spec.Name)
	}
	p.mu.Unlock()
}

func (p *Pool) onSessionExit(sessionID string, u *Upstream) {
	p.mu.Lock()
	if sessMap := p.sessions[sessionID]; sessMap != nil && sessMap[u.spec.Name] == u {
		delete(sessMap, u.spec.Name)
		if len(sessMap) == 0 {
			delete(p.sessions, sessionID)
		}
	}
	p.mu.Unlock()
}

func (p *Pool) withPoolCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	derived, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.poolCtx, cancel)
	return derived, func() {
		stop()
		cancel()
	}
}

// ReleaseSession removes and concurrently closes all session-scoped upstreams
// associated with sessionID, cancels any in-flight session starts, and waits
// for their teardown while leaving shared upstreams untouched.
func (p *Pool) ReleaseSession(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	p.mu.Lock()
	upstreams, dones := p.detachSessionLocked(sessionID)
	p.mu.Unlock()

	closeErr := closeUpstreams(ctx, upstreams)
	waitErr := waitPending(ctx, dones...)
	return errors.Join(closeErr, waitErr)
}

func (p *Pool) detachSessionLocked(sessionID string) ([]*Upstream, []<-chan struct{}) {
	delete(p.sessionBridges, sessionID)
	var upstreams []*Upstream
	if sessMap, ok := p.sessions[sessionID]; ok {
		delete(p.sessions, sessionID)
		upstreams = make([]*Upstream, 0, len(sessMap))
		for _, u := range sessMap {
			upstreams = append(upstreams, u)
		}
	}
	var dones []<-chan struct{}
	if starts := p.sessionStarts[sessionID]; len(starts) > 0 {
		dones = make([]<-chan struct{}, 0, len(starts))
		for ps := range starts {
			ps.released = true
			ps.cancel()
			dones = append(dones, ps.done)
		}
	}
	return upstreams, dones
}

// EvictShared is Evict for the named shared upstream.
func (p *Pool) EvictShared(ctx context.Context, serverName string) error {
	return p.Evict(ctx, func(s UpstreamSpec) bool { return s.Scope == ScopeShared && s.Name == serverName })
}

// EvictSharedIfSpec is EvictShared for one that runs or starts as oldSpec says.
// A replacement with a different spec (v2 during a reload) is untouched.
func (p *Pool) EvictSharedIfSpec(ctx context.Context, serverName string, oldSpec UpstreamSpec) error {
	return p.Evict(ctx, func(s UpstreamSpec) bool {
		return s.Scope == ScopeShared && s.Name == serverName && s.Equal(oldSpec)
	})
}

// Evict removes and closes every upstream that match accepts, shared and of any
// session, ends those that are starting, and waits for them until ctx ends. The
// calls that wait for an ended start get ErrUpstreamClosed. match runs under the
// pool's lock.
func (p *Pool) Evict(ctx context.Context, match func(UpstreamSpec) bool) error {
	var (
		upstreams []*Upstream
		dones     []<-chan struct{}
	)
	p.mu.Lock()
	for name, u := range p.shared {
		if match(u.spec) {
			delete(p.shared, name)
			upstreams = append(upstreams, u)
		}
	}
	for _, pending := range p.starting {
		if match(pending.spec) {
			pending.evicted = true
			pending.cancel()
			dones = append(dones, pending.done)
		}
	}
	for _, byName := range p.sessions {
		for _, u := range byName {
			if match(u.spec) {
				// It leaves the list as its process ends, so that a session which
				// starts the server again meanwhile waits for that: see retire.
				u.closed.Store(true)
				upstreams = append(upstreams, u)
			}
		}
	}
	for _, starts := range p.sessionStarts {
		for ps := range starts {
			if match(ps.spec) {
				ps.released = true
				ps.cancel()
				dones = append(dones, ps.done)
			}
		}
	}
	p.mu.Unlock()
	return errors.Join(closeUpstreams(ctx, upstreams), waitPending(ctx, dones...))
}

func waitPending(ctx context.Context, dones ...<-chan struct{}) error {
	for _, ch := range dones {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (p *Pool) collectAllLocked() []*Upstream {
	upstreams := make([]*Upstream, 0, len(p.shared))
	for _, u := range p.shared {
		upstreams = append(upstreams, u)
	}
	for _, sessMap := range p.sessions {
		for _, u := range sessMap {
			upstreams = append(upstreams, u)
		}
	}
	return upstreams
}

// Status returns a deterministic snapshot of all currently tracked upstreams.
func (p *Pool) Status() []UpstreamStatus {
	p.mu.Lock()
	upstreams := p.collectAllLocked()
	p.mu.Unlock()

	out := make([]UpstreamStatus, 0, len(upstreams))
	for _, u := range upstreams {
		state := StateRunning
		if u.closed.Load() {
			state = StateStopped
		} else if !u.Healthy() {
			state = StateError
		}
		out = append(out, UpstreamStatus{
			Name:      u.Name(),
			Scope:     u.Scope(),
			State:     state,
			ToolCount: u.toolCount(),
			Inflight:  u.Inflight(),
			LastError: u.lastError(),
		})
	}
	slices.SortFunc(out, func(a, b UpstreamStatus) int {
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return cmp.Compare(a.Scope, b.Scope)
	})
	return out
}
