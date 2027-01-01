package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const sessionTeardownTimeout = 5 * time.Second

type passthroughParams struct {
	profile string
	cwd     string
}

type passthroughServerHandle struct {
	serverName string
	isRepo     bool
	repoPath   string
	cwd        string
	profile    string
	sessionID  string

	mu       sync.Mutex
	upstream *pool.Upstream

	toolsMu sync.Mutex
	listed  []*mcp.Tool       // the server's list, as last read
	shown   map[string]string // what the client is offered: name to definition hash
}

func (h *passthroughServerHandle) clearIfSame(u *pool.Upstream) {
	h.mu.Lock()
	if h.upstream == u {
		h.upstream = nil
	}
	h.mu.Unlock()
}

func (h *passthroughServerHandle) closeLocalSessionUpstream() {
	h.mu.Lock()
	old := h.upstream
	h.upstream = nil
	h.mu.Unlock()
	if old != nil && old.Scope() == pool.ScopeSession {
		_ = old.Close()
	}
}

func (d *Daemon) buildPassthroughMCPServer(
	upstreams []*passthroughServerHandle,
	getSessionID func() string,
) (*mcp.Server, int) {
	var (
		sessionID string
		params    passthroughParams
	)
	if len(upstreams) > 0 && upstreams[0] != nil {
		sessionID = upstreams[0].sessionID
		params = passthroughParams{
			profile: upstreams[0].profile,
			cwd:     upstreams[0].cwd,
		}
	}
	if sessionID == "" && getSessionID != nil {
		sessionID = getSessionID()
	}
	return d.buildPassthroughMCPServerForSession(sessionID, params, upstreams, getSessionID)
}

func (d *Daemon) buildPassthroughMCPServerForSession(
	sessionID string,
	params passthroughParams,
	upstreams []*passthroughServerHandle,
	getSessionID func() string,
) (*mcp.Server, int) {
	sess := newMCPSessionHandle(sessionID, ModePassthrough, params, upstreams)
	mcpServer := mcp.NewServer(
		&mcp.Implementation{Name: "mcp-hub", Version: d.version},
		// A change of only_tools or hide_tools changes the list of an open session.
		d.bridgeServerOptions(sess, "", &mcp.ToolCapabilities{ListChanged: true}, getSessionID),
	)
	sess.mcpServer = mcpServer
	d.bridges.ensure(sessionID)
	d.subHub.registerSessionHandle(sess)

	// Install protocolBridgeMiddleware BEFORE addShutdownCancelMiddleware so
	// daemon shutdown cancels callCtx outermost (go-sdk wraps right-to-left).
	d.attachProtocolBridge(mcpServer, sess)
	d.logPassthroughCalls(mcpServer)
	addShutdownCancelMiddleware(d.sessionCtx, mcpServer)

	toolCount := 0
	maxErrorBytes := func() int { return d.configSnapshot().Policy.MaxErrorBytes }
	for _, handle := range upstreams {
		toolCount += d.registerUpstreamTools(mcpServer, handle, maxErrorBytes)
	}
	return mcpServer, toolCount
}

func (d *Daemon) runPassthroughSession(
	sessionCtx context.Context,
	conn net.Conn,
	br *bufio.Reader,
	params passthroughParams,
) {
	sessionID := d.nextSessionID("sess")
	defer d.releaseSessionUpstreams(sessionID)

	peek, replayBR, peekClosed := peekInitialUDSFrame(sessionCtx, conn, br)
	if peekClosed || sessionCtx.Err() != nil {
		_ = conn.Close()
		d.logger.Info("client disconnected before passthrough MCP session started",
			"func", "daemon.runPassthroughSession",
			"session_id", sessionID,
			"profile", params.profile,
		)
		return
	}

	bridge := d.bridges.ensure(sessionID)
	if peek.hasInit {
		bridge.seedInitialCapabilities(peek.caps, peek.protocolVersion)
	} else {
		bridge.enablePassthroughFallback()
	}

	view := d.resolveEffectiveView(params.cwd)

	acquireCtx, cancelAcquire := context.WithCancel(sessionCtx)
	watcher := startEarlyDisconnectWatcher(conn, replayBR, cancelAcquire)
	defer func() {
		cancelAcquire()
		watcher.Stop()
	}()

	upstreams := d.acquireSessionUpstreams(acquireCtx, sessionID, view, params)
	cancelAcquire()

	transport, closedEarly := watcher.StopAndBuildTransport()
	if closedEarly || sessionCtx.Err() != nil {
		_ = conn.Close()
		d.logger.Info("client disconnected before passthrough MCP session started",
			"func", "daemon.runPassthroughSession",
			"session_id", sessionID,
			"profile", params.profile,
		)
		return
	}

	mcpServer, toolCount := d.buildPassthroughMCPServerForSession(sessionID, params, upstreams, nil)

	d.logger.Info("starting passthrough MCP session",
		"func", "daemon.runPassthroughSession",
		"session_id", sessionID,
		"profile", params.profile,
		"upstreams", len(upstreams),
		"tools", toolCount,
	)

	err := mcpServer.Run(sessionCtx, transport)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		d.logger.Debug("passthrough MCP session ended with error",
			"func", "daemon.runPassthroughSession",
			"session_id", sessionID,
			"error", err,
		)
	}
}

func (d *Daemon) releaseSessionUpstreams(sessionID string) {
	bridge := d.bridges.detach(sessionID)
	d.subHub.unregisterSession(sessionID)

	// Use a fresh background context so session subprocess teardown always completes
	// even when the parent session context was canceled.
	teardownCtx, cancel := context.WithTimeout(context.Background(), sessionTeardownTimeout)
	defer cancel()

	if err := d.pool.ReleaseSession(teardownCtx, sessionID); err != nil {
		d.logger.Warn("failed to release session upstreams",
			"func", "daemon.releaseSessionUpstreams",
			"session_id", sessionID,
			"error", err,
		)
	}
	if bridge != nil {
		bridge.waitClosed()
	}
}

// relistPassthrough reads old lists again before a session's tools are listed.
// It connects nothing, and leaves out a server whose settings have changed.
func (d *Daemon) relistPassthrough(ctx context.Context, sess *mcpSessionHandle) {
	view := d.resolveEffectiveView(sess.cwd)
	var live []liveServer
	for name, handle := range sess.passthroughHandles {
		handle.mu.Lock()
		u := handle.upstream
		handle.mu.Unlock()
		if u == nil || !u.Healthy() || !d.isPassthroughHandleValid(view, sess.profile, handle) {
			continue
		}
		if cfg := view.cfg.Servers[name]; u.SpecEqual(serverConfigToSpec(poolServerKey(view, name), cfg)) {
			live = append(live, liveServer{name: name, cfg: cfg, u: u})
		}
	}
	d.relistForListing(ctx, view, live, toolList(0))
}

func (d *Daemon) acquireSessionUpstreams(
	ctx context.Context,
	sessionID string,
	view effectiveView,
	params passthroughParams,
) []*passthroughServerHandle {
	names := matchingServerNames(view.cfg, params.profile)
	if len(names) == 0 {
		return nil
	}

	results := make([]*pool.Upstream, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		srvCfg := view.cfg.Servers[name]
		wg.Add(1)
		go func(idx int, serverName string, cfg config.ServerConfig) {
			defer wg.Done()
			asked := time.Now()
			// A session keeps the servers it starts with, so it asks for another try.
			d.pool.RetryNow(poolServerKey(view, serverName))
			// A starting session makes no request yet, so it does not wait.
			u, _, err := d.startUpstream(ctx, view, sessionID, params.cwd, serverName, cfg)
			if err != nil {
				d.logger.Warn("failed to acquire upstream for session",
					"func", "daemon.acquireSessionUpstreams",
					"session_id", sessionID,
					"server", serverName,
					"error", err,
				)
				return
			}
			d.relistForListing(ctx, view, []liveServer{{name: serverName, cfg: cfg, u: u}}, toolList(pool.SessionListAge))
			d.keepSessionTools(view, serverName, cfg, u, asked)
			results[idx] = u
		}(i, name, srvCfg)
	}
	wg.Wait()

	out := make([]*passthroughServerHandle, 0, len(names))
	for i, u := range results {
		if u != nil {
			name := names[i]
			out = append(out, &passthroughServerHandle{
				serverName: name,
				isRepo:     view.isRepoServer(name),
				repoPath:   view.repoPath,
				cwd:        params.cwd,
				profile:    params.profile,
				sessionID:  sessionID,
				upstream:   u,
			})
		}
	}
	return out
}

// keepSessionTools gives a server's tools to the catalog where its lists could
// not be read and a session that asked for it at asked has read its tools since.
func (d *Daemon) keepSessionTools(view effectiveView, name string, srvCfg config.ServerConfig, u *pool.Upstream, asked time.Time) {
	// A connection that listed before says nothing about the failure.
	if u.Lists().ToolsReadAt().Before(asked) || !listFailed(d.catalogForView(view), name, srvCfg) {
		return
	}
	d.updateServerCatalogTools(view, name, srvCfg, u.Tools())
}

func matchingServerNames(cfg *config.Config, profile string) []string {
	if cfg == nil {
		return nil
	}
	allNames := cfg.SortedServerNames()
	matched := make([]string, 0, len(allNames))
	for _, name := range allNames {
		if cfg.Servers[name].MatchesProfile(profile) {
			matched = append(matched, name)
		}
	}
	return matched
}

// resolveForUse is resolvePassthroughUpstream for a request to the server,
// which must not go out where a change of tools may be missing. errMsg is what
// the caller is told, and err what caused it, if a request did; err alone means
// the call's context ended.
func (d *Daemon) resolveForUse(
	callCtx context.Context,
	handle *passthroughServerHandle,
) (view effectiveView, srvCfg config.ServerConfig, u *pool.Upstream, errMsg string, err error) {
	u, err = d.connectAndRelist(callCtx, handle.serverName, func() (effectiveView, config.ServerConfig, *pool.Upstream, error) {
		view, srvCfg, u, errMsg, err = d.resolvePassthroughUpstream(callCtx, handle)
		return view, srvCfg, u, err
	})
	switch {
	case u == nil:
		return view, srvCfg, nil, errMsg, err
	case err == nil:
		return view, srvCfg, u, "", nil
	case callCtx.Err() != nil:
		return view, srvCfg, nil, "", callCtx.Err()
	}
	// The list could not be read again, so the request is not sent.
	lead := fmt.Sprintf("server %q: ", handle.serverName)
	return view, srvCfg, nil, failureWords(handle.serverName, srvCfg, lead, lead, false, err).msg, err
}

// resolvePassthroughUpstream is a session's connection to one server, made again
// where it must be. Its callers read the lists again themselves.
func (d *Daemon) resolvePassthroughUpstream(
	callCtx context.Context,
	handle *passthroughServerHandle,
) (view effectiveView, srvCfg config.ServerConfig, u *pool.Upstream, errMsg string, err error) {
	if handle.isRepo {
		curView := d.resolveEffectiveView(handle.cwd)
		curSrv, ok := curView.cfg.Servers[handle.serverName]
		if curView.repoPath != handle.repoPath ||
			!curView.isRepoServer(handle.serverName) ||
			!ok ||
			!curSrv.MatchesProfile(handle.profile) ||
			!d.isRepoServerCurrent(curView.repoPath, curView.repoHash, handle.serverName, curSrv) {
			handle.closeLocalSessionUpstream()
			d.subHub.removeLiveUpstreamForSession(handle.sessionID, TokenStoreKey(handle.repoPath, handle.serverName))
			if curView.isUntrustedServer(handle.serverName) {
				return effectiveView{}, config.ServerConfig{}, nil, UntrustedServerMessage(handle.serverName, curView.trustStatus), nil
			}
			return effectiveView{}, config.ServerConfig{}, nil, fmt.Sprintf("repo server %q is no longer trusted or configured", handle.serverName), nil
		}
		view = curView
		srvCfg = curSrv
	} else {
		curCfg := d.configSnapshot()
		curSrv, ok := curCfg.Servers[handle.serverName]
		if !ok || !curSrv.MatchesProfile(handle.profile) {
			handle.closeLocalSessionUpstream()
			d.subHub.removeLiveUpstreamForSession(handle.sessionID, handle.serverName)
			return effectiveView{}, config.ServerConfig{}, nil, fmt.Sprintf("server %q is no longer configured or active for this profile", handle.serverName), nil
		}
		view = effectiveView{
			cfg:              curCfg,
			repoServers:      map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{},
		}
		srvCfg = curSrv
	}

	poolKey := poolServerKey(view, handle.serverName)
	wantSpec := serverConfigToSpec(poolKey, srvCfg)

	handle.mu.Lock()
	cur := handle.upstream
	handle.mu.Unlock()

	if cur != nil && cur.Healthy() && cur.SpecEqual(wantSpec) {
		return view, srvCfg, cur, "", nil
	}

	fresh, err := d.connectUpstream(callCtx, view, handle.sessionID, handle.cwd, handle.serverName, srvCfg)
	if err != nil {
		if callCtx.Err() != nil {
			return view, srvCfg, nil, "", callCtx.Err()
		}
		lead := fmt.Sprintf("failed to reconnect to server %q: ", handle.serverName)
		return view, srvCfg, nil, failureWords(handle.serverName, srvCfg, lead, lead, false, err).msg, err
	}

	handle.mu.Lock()
	handle.upstream = fresh
	handle.mu.Unlock()
	d.offerListed(fresh) // the server may have been started again with other tools
	return view, srvCfg, fresh, "", nil
}

func (d *Daemon) registerUpstreamTools(
	mcpServer *mcp.Server,
	handle *passthroughServerHandle,
	maxErrorBytes func() int,
) int {
	handle.mu.Lock()
	upstream := handle.upstream
	handle.mu.Unlock()
	handle.readTools(upstream)
	return d.offerTools(mcpServer, handle, maxErrorBytes)
}

// readTools takes the list upstream holds. It is read under the lock, so that
// the last of two readers has the newer one.
func (h *passthroughServerHandle) readTools(upstream *pool.Upstream) {
	h.toolsMu.Lock()
	defer h.toolsMu.Unlock()
	h.listed = upstream.Tools()
}

// offerTools makes the session's tools of one server those of its list that its
// only_tools and hide_tools settings leave, and returns how many it added.
func (d *Daemon) offerTools(
	mcpServer *mcp.Server,
	handle *passthroughServerHandle,
	maxErrorBytes func() int,
) int {
	handle.toolsMu.Lock()
	defer handle.toolsMu.Unlock()

	// Read under the lock, so that the last of two changes wins.
	filter, ok := d.handleFilter(handle)
	if !ok {
		return 0 // calls to a server that is gone are refused as they are
	}
	want := map[string]*mcp.Tool{}
	for _, orig := range handle.listed {
		if orig != nil && orig.Name != "" && filter.Hidden(orig.Name) == "" {
			want[handle.serverName+"__"+orig.Name] = orig
		}
	}
	for name := range handle.shown {
		if want[name] == nil {
			mcpServer.RemoveTools(name)
			delete(handle.shown, name)
		}
	}
	if handle.shown == nil {
		handle.shown = map[string]string{}
	}
	added := 0
	for _, name := range slices.Sorted(maps.Keys(want)) {
		orig := want[name]
		// A definition that cannot be hashed is offered anew each time.
		hash, err := catalog.DefinitionHash(orig)
		if held, ok := handle.shown[name]; ok && err == nil && held == hash {
			continue
		}
		proxied := buildProxiedTool(handle.serverName, orig)
		origName := orig.Name
		hasOutputSchema := proxied.OutputSchema != nil
		handler := func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return d.execPassthroughToolCall(callCtx, req, handle, origName, name, hasOutputSchema, maxErrorBytes)
		}
		if safeAddTool(mcpServer, proxied, handler, d.logger) {
			handle.shown[name] = hash
			added++
		}
	}
	return added
}

// offerListed gives the passthrough sessions that use upstream the list it now
// holds, which their clients hear of as tools/list_changed.
func (d *Daemon) offerListed(upstream *pool.Upstream) {
	maxErrorBytes := func() int { return d.configSnapshot().Policy.MaxErrorBytes }
	for _, sess := range d.subHub.passthroughSessions() {
		for _, handle := range sess.passthroughHandles {
			handle.mu.Lock()
			uses := handle.upstream == upstream
			handle.mu.Unlock()
			if uses {
				handle.readTools(upstream)
				d.offerTools(sess.mcpServer, handle, maxErrorBytes)
			}
		}
	}
}

// handleFilter is the current tool filter of a session's server, and false when
// the server is no longer configured.
func (d *Daemon) handleFilter(handle *passthroughServerHandle) (config.ToolFilter, bool) {
	return d.currentFilter(handle.isRepo, handle.cwd, handle.serverName)
}

// currentFilter is the tool filter a server has now.
func (d *Daemon) currentFilter(isRepo bool, cwd, serverName string) (config.ToolFilter, bool) {
	srv, _, ok := d.currentServer(isRepo, cwd, serverName)
	return srv.ToolFilter(), ok
}

// currentServer is a server's settings now, and the configuration that has them;
// a repository's are read for cwd.
func (d *Daemon) currentServer(isRepo bool, cwd, serverName string) (config.ServerConfig, *config.Config, bool) {
	cfg := d.configSnapshot()
	if isRepo {
		cfg = d.resolveEffectiveView(cwd).cfg
	}
	srv, ok := cfg.Servers[serverName]
	return srv, cfg, ok
}

// offerChangedTools applies changed only_tools and hide_tools settings to the open
// passthrough sessions, which their clients hear of as tools/list_changed.
func (d *Daemon) offerChangedTools() {
	maxErrorBytes := func() int { return d.configSnapshot().Policy.MaxErrorBytes }
	for _, sess := range d.subHub.passthroughSessions() {
		for _, handle := range sess.passthroughHandles {
			d.offerTools(sess.mcpServer, handle, maxErrorBytes)
		}
	}
}

type callRecordKey struct{}

// logPassthroughCalls writes the line for every tools/call of a passthrough
// session, those of a tool the session does not have among them.
func (d *Daemon) logPassthroughCalls(mcpServer *mcp.Server) {
	mcpServer.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			call, ok := req.(*mcp.CallToolRequest)
			if !ok || call.Params == nil {
				return next(ctx, method, req)
			}
			ctx, rec := newCallRecord(ctx, doorPassthrough, call.Params.Name, call.Params.Arguments)
			rec.server, rec.tool, _ = strings.Cut(rec.tool, "__")
			defer d.logCall(rec)
			res, err := next(context.WithValue(ctx, callRecordKey{}, rec), method, req)
			switch out, _ := res.(*mcp.CallToolResult); {
			case rec.outcome != "":
			case err != nil:
				rec.refuse("the session has no such tool")
			default:
				rec.result(out, false)
			}
			if out, ok := res.(*mcp.CallToolResult); ok {
				rec.resultBytes = resultSize(out)
			}
			return res, err
		}
	})
}

func (d *Daemon) execPassthroughToolCall(
	callCtx context.Context,
	req *mcp.CallToolRequest,
	handle *passthroughServerHandle,
	origName, toolID string,
	hasOutputSchema bool,
	maxErrorBytes func() int,
) (*mcp.CallToolResult, error) {
	var rawArgs json.RawMessage
	if req != nil && req.Params != nil {
		rawArgs = req.Params.Arguments
	}
	reqState, inResp := extractCallToolMRTRParams(req)
	abortMRTR := func() {
		if bridge := d.bridges.get(handle.sessionID); bridge != nil && isMRTRToken(reqState) {
			bridge.mrtr.abortByToken(reqState)
		}
	}

	rec, _ := callCtx.Value(callRecordKey{}).(*callRecord)
	if rec == nil { // called without the server's middleware
		callCtx, rec = newCallRecord(callCtx, doorPassthrough, toolID, rawArgs)
	}
	rec.named(handle.serverName, origName)
	// A client of an older protocol answers a question within its one call, so
	// what the first round recorded must not stand for the second.
	rec.outcome, rec.reason = "", ""
	curView, curSrvCfg, upstream, errMsg, err := d.resolveForUse(callCtx, handle)
	if errMsg == "" && err != nil {
		rec.failed(callCtx, err, true)
		abortMRTR()
		return nil, err
	}
	if errMsg != "" {
		rec.failed(callCtx, err, true)
		if curView.cfg == nil {
			rec.refuse("the server is no longer configured or trusted")
		}
		abortMRTR()
		return toolErrorResult(errMsg), nil
	}

	poolKey := poolServerKey(curView, handle.serverName)
	meta := mrtrCallMeta{
		method:     mcpMethodCallTool,
		poolKey:    poolKey,
		serverName: handle.serverName,
		targetKey:  toolID,
		argsHash:   canonicalJSONHash(rawArgs),
	}
	sink := progressSinkForRequest(req, d.logger)
	metaLogLevel, _ := extractAndValidateMetaLogLevel(req)
	var clientCaps *mcp.ClientCapabilities
	if req != nil {
		clientCaps = req.ClientCapabilities()
	}

	// What the call is decided on, by the written rules here or by the client's own.
	tools := upstream.Tools()
	approved, reply, err := d.applyWrittenPolicy(rec, req, handle.sessionID, curView, curSrvCfg, tools,
		origName, &meta, rawArgs, reqState, inResp)
	if err != nil {
		return nil, err
	}
	if reply != nil {
		abortMRTR()
		return reply, nil
	}
	if approved && !isMRTRToken(reqState) {
		reqState, inResp = "", nil // the approval was the hub's: the server has none of it
	}

	rec.stdio = curSrvCfg.Transport != config.TransportHTTP
	host := &daemonHost{d: d, view: curView, cwd: handle.cwd, srvCfg: curSrvCfg, rec: rec}
	target := serverTarget(curView.cfg, curSrvCfg, toolID, handle.serverName, origName)
	allowed := core.AllowedAs(target, tools)
	// Through the handle, which then keeps the new connection and offers the
	// session its tools.
	reconnect := func(ctx context.Context, _ *pool.Upstream) *pool.Upstream {
		_, _, fresh, errMsg, err := d.resolveForUse(ctx, handle)
		if errMsg != "" || err != nil {
			return nil
		}
		return fresh
	}
	res, needsInput, err := host.send(callCtx, upstream, reqState != "" || len(inResp) > 0, reconnect,
		func(traced context.Context, u *pool.Upstream) (*mcp.CallToolResult, bool, error) {
			return d.execToolCallWithMRTRConfirmed(
				traced, handle.sessionID, u, meta, approved, origName, rawArgs,
				reqState, inResp, sink, metaLogLevel, clientCaps,
				host.beforeSend(callCtx, target, u, allowed),
			)
		})
	if err != nil {
		rec.engineError(callCtx, err)
		return d.handlePassthroughToolError(curView, curSrvCfg, handle, upstream, rec.wasSent(), err)
	}
	d.clearServerError(poolKey)
	rec.result(res, needsInput)
	if needsInput {
		return res, nil
	}
	res = rewriteToolResultResourceURIs(handle.serverName, res)
	if res == nil || !res.IsError {
		return res, nil
	}
	// Cap oversized upstream tool errors without mutating schema-backed StructuredContent.
	guarded, _ := guard.GuardResult(res, guard.OutputOptions{
		Mode:            ModePassthrough,
		ToolID:          toolID,
		MaxErrorBytes:   maxErrorBytes(),
		HasOutputSchema: hasOutputSchema,
	})
	return guarded, nil
}

func (d *Daemon) handlePassthroughToolError(
	curView effectiveView,
	curSrvCfg config.ServerConfig,
	handle *passthroughServerHandle,
	upstream *pool.Upstream,
	sent bool,
	err error,
) (*mcp.CallToolResult, error) {
	var (
		refusal *core.Refusal
		unread  *core.Failure
	)
	if errors.As(err, &refusal) { // changed while the call waited for its slot
		return toolErrorResult(refusal.Reason), nil
	}
	if mrtrRPC, ok := unwrapMRTRProtocolError(err); ok {
		return nil, mrtrRPC
	}
	err = sanitizeRepoKeyError(err, poolServerKey(curView, handle.serverName), handle.serverName)
	if sanitized, isURLElicit := sanitizeURLElicitationRequiredError(handle.serverName, err); isURLElicit {
		return nil, sanitized
	}
	if errors.Is(err, pool.ErrSessionReset) || errors.Is(err, pool.ErrUpstreamClosed) {
		handle.clearIfSame(upstream)
	}
	server := fmt.Sprintf("server %q", handle.serverName)
	// A proxy passes the server's own error on as it is, so such a call has no lead.
	var lead string
	if errors.As(err, &unread) { // the list could not be read again: not sent
		lead = server + ": "
	}
	out := failureWords(handle.serverName, curSrvCfg, lead, server+" refused the call: ", sent, err)
	if out == nil {
		return nil, err
	}
	if cause, _ := failure.CauseOf(err, nil, 0); cause == "sign_in" {
		d.recordAuthRequired(curView, handle.serverName, curSrvCfg, out.msg)
	}
	return toolErrorResult(out.msg), nil
}

func normalizeProgressToken(raw any) (any, bool) {
	switch v := raw.(type) {
	case string:
		if v == "" {
			return nil, false
		}
		return v, true
	case int, int32, int64:
		return v, true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return nil, false
		}
		if v < math.MinInt64 || v >= float64(1<<63) {
			return nil, false
		}
		return int64(v), true
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i, true
		}
		f, err := v.Float64()
		if err != nil {
			return nil, false
		}
		return normalizeProgressToken(f)
	default:
		return nil, false
	}
}

func progressSinkForRequest(req *mcp.CallToolRequest, logger *slog.Logger) pool.ProgressSink {
	if req == nil || req.Params == nil || req.Session == nil {
		return nil
	}
	return progressSinkForParams(req.Session, req.Params, logger)
}

func buildProxiedTool(serverName string, orig *mcp.Tool) *mcp.Tool {
	return &mcp.Tool{
		Name:         serverName + "__" + orig.Name,
		Title:        orig.Title,
		Description:  orig.Description,
		Icons:        slices.Clone(orig.Icons),
		Meta:         orig.Meta,
		InputSchema:  normalizeInputSchema(orig.InputSchema),
		OutputSchema: sanitizeOutputSchema(orig.OutputSchema),
		Annotations:  orig.Annotations,
	}
}

func safeAddTool(srv *mcp.Server, tool *mcp.Tool, handler mcp.ToolHandler, logger *slog.Logger) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			logger.Warn("skipping upstream tool that panicked during registration",
				"func", "daemon.safeAddTool",
				"tool", tool.Name,
				"panic", r,
			)
			ok = false
		}
	}()
	// Server.AddTool (non-generic) preserves raw arguments and results without SDK validation rewrites.
	srv.AddTool(tool, handler)
	return true
}

func normalizeInputSchema(schema any) map[string]any {
	fallback := map[string]any{"type": "object"}
	if isNilSchemaValue(schema) {
		return fallback
	}

	raw, err := json.Marshal(schema)
	if err != nil {
		return fallback
	}

	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return fallback
	}

	if typ, ok := obj["type"].(string); !ok || typ != "object" {
		obj["type"] = "object"
	}
	return obj
}

func sanitizeOutputSchema(schema any) any {
	if isNilSchemaValue(schema) {
		return nil
	}

	raw, err := json.Marshal(schema)
	if err != nil {
		return nil
	}

	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded == nil {
		return nil
	}
	return schema
}

func isNilSchemaValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func buildHijackedTransport(conn net.Conn, br *bufio.Reader) *mcp.IOTransport {
	var reader io.Reader = conn
	if br != nil {
		if n := br.Buffered(); n > 0 {
			reader = io.MultiReader(io.LimitReader(br, int64(n)), conn)
		}
	}
	// Wrap Reader in io.NopCloser so IOTransport.Close only closes conn once via Writer.
	return &mcp.IOTransport{
		Reader: io.NopCloser(reader),
		Writer: conn,
	}
}

func serverConfigToSpec(poolName string, srv config.ServerConfig) pool.UpstreamSpec {
	return pool.UpstreamSpec{
		Name:        poolName,
		Label:       logicalServerName(poolName),
		Transport:   srv.Transport,
		Command:     srv.Command,
		Args:        srv.Args,
		URL:         srv.URL,
		Auth:        srv.Auth,
		AuthEnv:     srv.AuthEnv,
		Scope:       srv.Scope,
		Env:         srv.Env,
		MaxInflight: srv.MaxInflight,
	}
}
