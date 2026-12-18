package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// Upstream wraps a live stdio or HTTP/SSE MCP client session, its optional process group,
// cached tool definitions, progress router, and a bounded concurrency semaphore for CallTool.
type Upstream struct {
	spec              UpstreamSpec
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

	sem      chan struct{}
	inflight atomic.Int64

	toolsMu sync.RWMutex
	tools   []*mcp.Tool

	lastErrMu sync.RWMutex
	lastErr   string

	healthy atomic.Bool
	closed  atomic.Bool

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
	spec = spec.Normalized()
	if spec.Transport == TransportHTTP {
		return connectHTTP(ctx, spec, opts)
	}
	return connectStdio(ctx, spec, cwd, opts)
}

func connectStdio(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
) (*Upstream, error) {
	tracker := newProgressTracker(spec.Name, opts.logger)
	session, pgid, stderrCol, err := connectWithFallback(ctx, spec, cwd, opts, tracker)
	if err != nil {
		return nil, err
	}

	tools, err := listTools(ctx, session, opts.listToolsTimeout)
	if err != nil {
		_ = closeSessionAndGroup(session, pgid, opts.terminateDuration, opts.logger, func() {
			killProcessGroup(pgid, opts.terminateDuration, opts.logger)
		})
		stderrCol.Flush()
		return nil, wrapWithStderr("list tools for upstream "+spec.Name, err, stderrCol)
	}

	u := &Upstream{
		spec:              spec,
		session:           session,
		pgid:              pgid,
		terminateDuration: opts.terminateDuration,
		listToolsTimeout:  opts.listToolsTimeout,
		logger:            opts.logger,
		stderr:            stderrCol,
		progress:          tracker,
		sem:               make(chan struct{}, spec.MaxInflight),
		tools:             tools,
		done:              make(chan struct{}),
	}
	u.healthy.Store(true)
	return u, nil
}

func connectWithFallback(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
	tracker *progressTracker,
) (*mcp.ClientSession, int, *stderrCollector, error) {
	connectCtx, cancel := context.WithTimeout(ctx, opts.connectTimeout)
	defer cancel()

	session, pgid, stderrCol, started, err := connectOnce(connectCtx, spec, cwd, opts, tracker, nil)
	if err == nil {
		return session, pgid, stderrCol, nil
	}
	if !started {
		stderrCol.Flush()
		return nil, 0, nil, wrapWithStderr("start upstream "+spec.Name, err, stderrCol)
	}
	killProcessGroup(pgid, opts.terminateDuration, opts.logger)
	stderrCol.Flush()
	if connectCtx.Err() != nil {
		return nil, 0, nil, wrapWithStderr("connect upstream "+spec.Name, err, stderrCol)
	}

	opts.logger.Warn("upstream handshake failed; retrying with legacy protocol version",
		"func", "pool.connectUpstream",
		"server", spec.Name,
		"protocol_version", LegacyProtocolVersion,
		"error", err,
	)
	legacyOpts := &mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion}
	session, pgid, stderrCol, started, err = connectOnce(connectCtx, spec, cwd, opts, tracker, legacyOpts)
	if err != nil {
		if started {
			killProcessGroup(pgid, opts.terminateDuration, opts.logger)
		}
		stderrCol.Flush()
		return nil, 0, nil, wrapWithStderr("connect upstream "+spec.Name+" (legacy fallback)", err, stderrCol)
	}
	return session, pgid, stderrCol, nil
}

func connectOnce(
	ctx context.Context,
	spec UpstreamSpec,
	cwd string,
	opts resolvedOptions,
	tracker *progressTracker,
	sessionOpts *mcp.ClientSessionOptions,
) (session *mcp.ClientSession, pgid int, stderrCol *stderrCollector, started bool, err error) {
	var extra io.Writer
	if opts.stderrWriter != nil {
		extra = opts.stderrWriter(spec.Name)
	}
	stderrCol = newStderrCollector(spec.Name, opts.logger, extra)
	cmd := newCommand(spec, cwd, opts.envLookup, stderrCol)

	client := newMCPClient(opts, tracker)
	transport := &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: opts.terminateDuration,
	}

	session, err = client.Connect(ctx, transport, sessionOpts)
	if cmd.Process != nil {
		started = true
		pgid = cmd.Process.Pid
	}
	if err != nil {
		return nil, pgid, stderrCol, started, err
	}
	return session, pgid, stderrCol, started, nil
}

func newMCPClient(opts resolvedOptions, tracker *progressTracker) *mcp.Client {
	clientOpts := &mcp.ClientOptions{
		Logger: opts.logger,
		// Explicitly pass empty capabilities so go-sdk does not advertise roots by default.
		Capabilities: &mcp.ClientCapabilities{},
	}
	if tracker != nil {
		clientOpts.ProgressNotificationHandler = tracker.handleNotification
	}
	return mcp.NewClient(opts.clientInfo, clientOpts)
}

func listTools(ctx context.Context, session *mcp.ClientSession, timeout time.Duration) ([]*mcp.Tool, error) {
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
	go u.monitor()
}

func (u *Upstream) monitor() {
	defer close(u.monDone)

	err := u.session.Wait()
	u.healthy.Store(false)
	u.closeDone()

	if !u.closed.Load() {
		if u.lastError() == "" {
			switch {
			case err != nil:
				u.setLastError(err.Error())
			case u.spec.Transport == TransportHTTP:
				u.setLastError("upstream HTTP session closed")
			default:
				u.setLastError("upstream process exited")
			}
		}
		u.logger.Warn("upstream exited unexpectedly",
			"func", "pool.Upstream.monitor",
			"server", u.spec.Name,
			"scope", u.spec.Scope,
			"error", err,
		)
	}

	// Evict before reaping any surviving grandchildren so subsequent Acquire calls
	// can spawn a replacement without waiting on process-group teardown.
	if u.onExit != nil {
		u.onExit(u)
	}
	if !u.closed.Load() {
		u.killProcessGroupOnce()
		u.closeHTTPIdleOnce()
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

func (u *Upstream) lastError() string {
	u.lastErrMu.RLock()
	defer u.lastErrMu.RUnlock()
	return u.lastErr
}

func (u *Upstream) toolCount() int {
	u.toolsMu.RLock()
	defer u.toolsMu.RUnlock()
	return len(u.tools)
}

// Name returns the configured upstream server name.
func (u *Upstream) Name() string {
	return u.spec.Name
}

// Scope returns the normalized upstream scope ("session" or "shared").
func (u *Upstream) Scope() string {
	return u.spec.Scope
}

// Tools returns a shallow copy of the cached tool definitions for this upstream.
func (u *Upstream) Tools() []*mcp.Tool {
	u.toolsMu.RLock()
	defer u.toolsMu.RUnlock()
	return slices.Clone(u.tools)
}

// RefreshTools re-queries the upstream's paginated tools/list endpoint and updates the cache.
func (u *Upstream) RefreshTools(ctx context.Context) ([]*mcp.Tool, error) {
	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}
	tools, err := listTools(ctx, u.session, u.listToolsTimeout)
	if err != nil {
		err = u.classifyCallError(ctx, err)
		return nil, fmt.Errorf("refresh tools for upstream %q: %w", u.spec.Name, err)
	}
	u.toolsMu.Lock()
	u.tools = tools
	u.toolsMu.Unlock()
	return slices.Clone(tools), nil
}

// CallTool invokes toolName once with bounded concurrency and zero automatic retries.
func (u *Upstream) CallTool(ctx context.Context, toolName string, rawArgs json.RawMessage) (*mcp.CallToolResult, error) {
	return u.CallToolWithProgress(ctx, toolName, rawArgs, nil)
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
	}
	u.inflight.Add(1)
	defer func() {
		u.inflight.Add(-1)
		<-u.sem
	}()

	if !u.Healthy() {
		return nil, ErrUpstreamClosed
	}

	params := &mcp.CallToolParams{
		Name:      toolName,
		Arguments: normalizeToolArgs(rawArgs),
	}
	if sink != nil && u.progress != nil {
		tok, cleanup := u.progress.register(ctx, sink)
		params.SetProgressToken(tok)
		defer cleanup()
	}

	res, err := u.session.CallTool(ctx, params)
	if err != nil {
		return nil, u.classifyCallError(ctx, err)
	}
	return res, nil
}

func (u *Upstream) classifyCallError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return err
	}
	if errors.Is(err, mcp.ErrSessionMissing) || (u.httpObserver != nil && u.httpObserver.SessionReset()) {
		u.markSessionReset()
		return fmt.Errorf("%w: %w", ErrSessionReset, err)
	}
	if errors.Is(err, auth.ErrAuthRequired) {
		u.setLastError(err.Error())
		return err
	}
	if errors.Is(err, mcp.ErrConnectionClosed) {
		u.healthy.Store(false)
		u.closeDone()
	}
	return err
}

func (u *Upstream) markSessionReset() {
	u.healthy.Store(false)
	u.setLastError(ErrSessionReset.Error())
	u.closeDone()
	if u.session != nil {
		_ = u.session.Close()
	}
}

// SpecEqual reports whether this upstream was created from a spec equivalent to spec.
func (u *Upstream) SpecEqual(spec UpstreamSpec) bool {
	return u.spec.Equal(spec)
}

// Inflight returns the number of currently executing CallTool requests.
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
		u.closed.Store(true)
		u.healthy.Store(false)
		u.closeDone()

		u.closeErr = closeSessionAndGroup(u.session, u.pgid, u.terminateDuration, u.logger, u.killProcessGroupOnce)
		if u.monDone != nil {
			<-u.monDone
		}
		u.closeHTTPIdleOnce()
		if u.stderr != nil {
			u.stderr.Flush()
		}
	})
	return u.closeErr
}
