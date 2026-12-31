package daemon

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	mcpMethodListTools             = "tools/list"
	mcpMethodListResources         = "resources/list"
	mcpMethodListResourceTemplates = "resources/templates/list"
	mcpMethodReadResource          = "resources/read"
	mcpMethodListPrompts           = "prompts/list"
	mcpMethodGetPrompt             = "prompts/get"

	defaultBridgePageSize = mcp.DefaultPageSize
	modernProtocolVersion = "2026-07-28"
	codeUnsupportedMethod = -31001
)

type bridgeCursorToken struct {
	After string `json:"a"`
}

type authorizedBridgeServer struct {
	view     effectiveView
	srvName  string
	srvCfg   config.ServerConfig
	poolKey  string
	handle   *passthroughServerHandle
	upstream *pool.Upstream
}

func bridgeServerCapabilities(toolsCaps *mcp.ToolCapabilities) *mcp.ServerCapabilities {
	return &mcp.ServerCapabilities{
		Tools:       toolsCaps,
		Resources:   &mcp.ResourceCapabilities{Subscribe: true, ListChanged: true},
		Prompts:     &mcp.PromptCapabilities{ListChanged: true},
		Completions: &mcp.CompletionCapabilities{},
		//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window for full protocol parity
		Logging: &mcp.LoggingCapabilities{},
	}
}

func (d *Daemon) bridgeServerOptions(
	sess *mcpSessionHandle,
	instructions string,
	toolsCaps *mcp.ToolCapabilities,
	getSessionID func() string,
) *mcp.ServerOptions {
	return &mcp.ServerOptions{
		Instructions: instructions,
		Logger:       d.logger,
		GetSessionID: getSessionID,
		Capabilities: bridgeServerCapabilities(toolsCaps),
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window for full protocol parity
		RootsListChangedHandler: func(ctx context.Context, req *mcp.RootsListChangedRequest) {
			d.handleBridgeRootsListChanged(ctx, sess, req)
		},
		CompletionHandler: func(ctx context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
			return d.handleBridgeComplete(ctx, sess, req)
		},
		SubscribeHandler: func(ctx context.Context, req *mcp.SubscribeRequest) error {
			return d.handleBridgeSubscribe(ctx, sess, req)
		},
		UnsubscribeHandler: func(ctx context.Context, req *mcp.UnsubscribeRequest) error {
			return d.handleBridgeUnsubscribe(ctx, sess, req)
		},
	}
}

// attachProtocolBridge installs the receiving middleware for resources/*, prompts/*,
// logging/setLevel validation, SEP-2575 _meta.logLevel validation, and session-bridge observation.
// Callers MUST invoke this BEFORE addShutdownCancelMiddleware because go-sdk wraps
// receiving middleware right-to-left (later-added runs outermost).
func (d *Daemon) attachProtocolBridge(mcpServer *mcp.Server, sess *mcpSessionHandle) {
	if mcpServer == nil || sess == nil {
		return
	}
	mcpServer.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			return d.dispatchProtocolBridge(ctx, sess, method, req, next)
		}
	})
}

func (d *Daemon) dispatchProtocolBridge(
	ctx context.Context,
	sess *mcpSessionHandle,
	method string,
	req mcp.Request,
	next mcp.MethodHandler,
) (mcp.Result, error) {
	bridge := d.bridges.get(sess.sessionID)
	if method == mcpMethodInitialize {
		res, err := next(ctx, method, req)
		if err == nil {
			bridge.observeInitialize(req, res)
		}
		return res, err
	}
	bridge.observeRequest(req)

	if _, err := extractAndValidateMetaLogLevel(req); err != nil {
		d.logRejectedCall(ctx, req)
		return nil, err
	}

	switch method {
	case mcpMethodDiscover:
		res, err := next(ctx, method, req)
		if err == nil {
			bridge.observeRequest(req)
		}
		return res, err
	case mcpMethodListTools:
		if sess.mode == ModePassthrough {
			d.relistPassthrough(ctx, sess)
		}
	case mcpMethodSetLevel:
		return d.handleBridgeSetLevelMiddleware(ctx, sess, req, next)
	case mcpMethodListResources:
		r, _ := req.(*mcp.ListResourcesRequest)
		return d.handleBridgeListResources(ctx, sess, r)
	case mcpMethodListResourceTemplates:
		r, _ := req.(*mcp.ListResourceTemplatesRequest)
		return d.handleBridgeListResourceTemplates(ctx, sess, r)
	case mcpMethodReadResource:
		r, _ := req.(*mcp.ReadResourceRequest)
		return d.handleBridgeReadResource(ctx, sess, r)
	case mcpMethodListPrompts:
		r, _ := req.(*mcp.ListPromptsRequest)
		return d.handleBridgeListPrompts(ctx, sess, r)
	case mcpMethodGetPrompt:
		r, _ := req.(*mcp.GetPromptRequest)
		return d.handleBridgeGetPrompt(ctx, sess, r)
	}
	return next(ctx, method, req)
}

func (d *Daemon) handleBridgeSetLevelMiddleware(
	ctx context.Context,
	sess *mcpSessionHandle,
	req mcp.Request,
	next mcp.MethodHandler,
) (mcp.Result, error) {
	//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
	var params *mcp.SetLoggingLevelParams
	if !isNilSchemaValue(req) && mcp.HasParams(req) {
		//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
		params, _ = req.GetParams().(*mcp.SetLoggingLevelParams)
	}
	if params == nil || !isValidMCPLogLevel(params.Level) {
		level := ""
		if params != nil {
			level = string(params.Level)
		}
		return nil, invalidParamsError(fmt.Sprintf(
			"invalid logging level %q (must be one of: debug, info, notice, warning, error, critical, alert, emergency)",
			level,
		))
	}
	res, err := next(ctx, mcpMethodSetLevel, req)
	if err != nil {
		return nil, err
	}
	d.handleBridgeSetLoggingLevel(ctx, sess, params.Level)
	return res, nil
}

func (d *Daemon) effectiveBridgePageSize() int {
	if d.bridgePageSize > 0 {
		return d.bridgePageSize
	}
	return defaultBridgePageSize
}

func (d *Daemon) handleBridgeListResources(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.ListResourcesRequest,
) (*mcp.ListResourcesResult, error) {
	cursor := ""
	if req != nil && req.Params != nil {
		cursor = req.Params.Cursor
	}
	after, hasCursor, err := decodeBridgeCursor(cursor)
	if err != nil {
		return nil, err
	}

	items, err := d.collectSessionResources(ctx, sess)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(items, func(a, b *mcp.Resource) int {
		return cmp.Compare(a.URI, b.URI)
	})
	page, nextCursor := paginateBridgeSlice(items, func(r *mcp.Resource) string { return r.URI }, after, hasCursor, d.effectiveBridgePageSize())
	return &mcp.ListResourcesResult{
		Resources:  page,
		NextCursor: nextCursor,
	}, nil
}

func (d *Daemon) handleBridgeListResourceTemplates(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.ListResourceTemplatesRequest,
) (*mcp.ListResourceTemplatesResult, error) {
	cursor := ""
	if req != nil && req.Params != nil {
		cursor = req.Params.Cursor
	}
	after, hasCursor, err := decodeBridgeCursor(cursor)
	if err != nil {
		return nil, err
	}

	items, err := d.collectSessionResourceTemplates(ctx, sess)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(items, func(a, b *mcp.ResourceTemplate) int {
		return cmp.Compare(a.URITemplate, b.URITemplate)
	})
	page, nextCursor := paginateBridgeSlice(items, func(rt *mcp.ResourceTemplate) string { return rt.URITemplate }, after, hasCursor, d.effectiveBridgePageSize())
	return &mcp.ListResourceTemplatesResult{
		ResourceTemplates: page,
		NextCursor:        nextCursor,
	}, nil
}

func (d *Daemon) handleBridgeListPrompts(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.ListPromptsRequest,
) (*mcp.ListPromptsResult, error) {
	cursor := ""
	if req != nil && req.Params != nil {
		cursor = req.Params.Cursor
	}
	after, hasCursor, err := decodeBridgeCursor(cursor)
	if err != nil {
		return nil, err
	}

	items, err := d.collectSessionPrompts(ctx, sess)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(items, func(a, b *mcp.Prompt) int {
		return cmp.Compare(a.Name, b.Name)
	})
	page, nextCursor := paginateBridgeSlice(items, func(p *mcp.Prompt) string { return p.Name }, after, hasCursor, d.effectiveBridgePageSize())
	return &mcp.ListPromptsResult{
		Prompts:    page,
		NextCursor: nextCursor,
	}, nil
}

type listSource struct {
	serverName string
	live       *pool.Upstream
	entry      *catalog.ServerEntry
}

func (d *Daemon) resolveSessionListSources(ctx context.Context, sess *mcpSessionHandle) ([]listSource, error) {
	view := d.resolveEffectiveView(sess.cwd)
	if sess.mode == ModePassthrough {
		return d.passthroughListSources(ctx, view, sess)
	}
	return d.metaListSources(ctx, view, sess)
}

func (d *Daemon) passthroughListSources(
	ctx context.Context,
	view effectiveView,
	sess *mcpSessionHandle,
) ([]listSource, error) {
	names := sortedPassthroughHandleNames(sess.passthroughHandles)
	found := make([]*pool.Upstream, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		handle := sess.passthroughHandles[name]
		if handle == nil {
			continue
		}
		if !d.isPassthroughHandleValid(view, sess.profile, handle) {
			handle.closeLocalSessionUpstream()
			evictKey := handle.serverName
			if handle.isRepo {
				evictKey = TokenStoreKey(handle.repoPath, handle.serverName)
			}
			sessionID := handle.sessionID
			if sessionID == "" {
				sessionID = sess.sessionID
			}
			d.subHub.removeLiveUpstreamForSession(sessionID, evictKey)
			continue
		}
		// Always route through resolvePassthroughUpstream so spec-changed ScopeSession
		// upstreams roll over immediately while unchanged healthy specs hit its fast path.
		// All at once, and a server that cannot be connected to is left out.
		wg.Go(func() {
			_, srvCfg, u, errMsg, err := d.resolvePassthroughUpstream(ctx, handle)
			if err != nil {
				d.warnUnusable(ctx, "listing without a server that cannot be connected to", name, err, errMsg)
				return
			}
			if u == nil || !u.Healthy() {
				return
			}
			d.relistForListing(ctx, view, []liveServer{{name: name, cfg: srvCfg, u: u}}, everyList)
			found[i] = u
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sources := make([]listSource, 0, len(names))
	for i, u := range found {
		if u != nil {
			sources = append(sources, listSource{serverName: names[i], live: u})
		}
	}
	return sources, nil
}

func (d *Daemon) metaListSources(
	ctx context.Context,
	view effectiveView,
	sess *mcpSessionHandle,
) ([]listSource, error) {
	names := matchingServerNames(view.cfg, sess.profile)
	if len(names) == 0 {
		return nil, nil
	}

	cat := d.catalogForView(view)
	liveByServer := make(map[string]*pool.Upstream, len(names))
	var needSync []string
	var connected []liveServer

	for _, name := range names {
		srvCfg := view.cfg.Servers[name]
		poolKey := poolServerKey(view, name)
		wantSpec := serverConfigToSpec(poolKey, srvCfg)
		if live := d.subHub.liveUpstream(poolKey, sess.sessionID, wantSpec); live != nil {
			connected = append(connected, liveServer{name: name, cfg: srvCfg, u: live})
			liveByServer[name] = live
			continue
		}
		if d.needsServerSync(view, cat, name, srvCfg, true) {
			needSync = append(needSync, name)
		}
	}

	// At the same time, so that a listing waits once for the servers that failed.
	var relisted sync.WaitGroup
	relisted.Go(func() { d.relistForListing(ctx, view, connected, everyList) })
	if len(needSync) > 0 {
		cat = d.ensureServersIndexedForCapabilities(ctx, view, needSync, sess.cwd)
	}
	relisted.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sources := make([]listSource, 0, len(names))
	for _, name := range names {
		if live := liveByServer[name]; live != nil {
			sources = append(sources, listSource{serverName: name, live: live})
			continue
		}
		srvCfg := view.cfg.Servers[name]
		status, entry := catalog.ServerIndexStatus(cat, name, srvCfg)
		if status == catalog.StatusIndexed && entry != nil {
			sources = append(sources, listSource{serverName: name, entry: entry})
		}
	}
	return sources, nil
}

func (d *Daemon) collectSessionResources(ctx context.Context, sess *mcpSessionHandle) ([]*mcp.Resource, error) {
	sources, err := d.resolveSessionListSources(ctx, sess)
	if err != nil {
		return nil, err
	}
	out := make([]*mcp.Resource, 0)
	for _, src := range sources {
		var raw []*mcp.Resource
		if src.live != nil {
			raw = src.live.Resources()
		} else if src.entry != nil {
			raw = src.entry.Resources
		}
		for _, r := range raw {
			if r == nil {
				continue
			}
			hubURI, encErr := catalog.EncodeResourceURI(src.serverName, r.URI)
			if encErr != nil {
				d.logger.Debug("skipping resource with invalid URI during list aggregation",
					"func", "daemon.collectSessionResources",
					"server", src.serverName,
					"error", encErr,
				)
				continue
			}
			cp := catalog.CloneResource(r)
			cp.URI = hubURI
			out = append(out, cp)
		}
	}
	return out, nil
}

func (d *Daemon) collectSessionResourceTemplates(
	ctx context.Context,
	sess *mcpSessionHandle,
) ([]*mcp.ResourceTemplate, error) {
	sources, err := d.resolveSessionListSources(ctx, sess)
	if err != nil {
		return nil, err
	}
	out := make([]*mcp.ResourceTemplate, 0)
	for _, src := range sources {
		var raw []*mcp.ResourceTemplate
		if src.live != nil {
			raw = src.live.ResourceTemplates()
		} else if src.entry != nil {
			raw = src.entry.ResourceTemplates
		}
		for _, rt := range raw {
			if rt == nil {
				continue
			}
			hubURI, encErr := catalog.EncodeResourceURI(src.serverName, rt.URITemplate)
			if encErr != nil {
				d.logger.Debug("skipping resource template with invalid URI template during list aggregation",
					"func", "daemon.collectSessionResourceTemplates",
					"server", src.serverName,
					"error", encErr,
				)
				continue
			}
			cp := catalog.CloneResourceTemplate(rt)
			cp.URITemplate = hubURI
			out = append(out, cp)
		}
	}
	return out, nil
}

func (d *Daemon) collectSessionPrompts(ctx context.Context, sess *mcpSessionHandle) ([]*mcp.Prompt, error) {
	sources, err := d.resolveSessionListSources(ctx, sess)
	if err != nil {
		return nil, err
	}
	out := make([]*mcp.Prompt, 0)
	for _, src := range sources {
		var raw []*mcp.Prompt
		if src.live != nil {
			raw = src.live.Prompts()
		} else if src.entry != nil {
			raw = src.entry.Prompts
		}
		for _, p := range raw {
			if p == nil {
				continue
			}
			canonicalID := catalog.CanonicalPromptID(src.serverName, p.Name)
			if _, _, err := catalog.ResolvePromptID(canonicalID); err != nil {
				d.logger.Debug("skipping prompt with invalid name during list aggregation",
					"func", "daemon.collectSessionPrompts",
					"server", src.serverName,
					"error", err,
				)
				continue
			}
			cp := catalog.ClonePrompt(p)
			cp.Name = canonicalID
			out = append(out, cp)
		}
	}
	return out, nil
}

func (d *Daemon) handleBridgeReadResource(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.ReadResourceRequest,
) (*mcp.ReadResourceResult, error) {
	if req == nil || req.Params == nil || req.Params.URI == "" {
		return nil, invalidParamsError("resource URI is required")
	}
	hubURI := req.Params.URI
	reqState := req.Params.RequestState
	abortToken := func() {
		if bridge := d.bridges.get(sess.sessionID); bridge != nil && isMRTRToken(reqState) {
			bridge.mrtr.abortByToken(reqState)
		}
	}

	srvName, rawURI, err := catalog.DecodeResourceURI(hubURI)
	if err != nil {
		abortToken()
		return nil, invalidParamsError(err.Error())
	}

	target, err := d.authorizeAndAcquireBridgeServer(ctx, sess, srvName)
	if err != nil {
		abortToken()
		return nil, err
	}

	sink := progressSinkForParams(req.Session, req.Params, d.logger)
	metaLogLevel, _ := extractAndValidateMetaLogLevel(req)
	meta := mrtrCallMeta{
		method:     mcpMethodReadResource,
		poolKey:    target.poolKey,
		serverName: target.srvName,
		targetKey:  hubURI,
	}
	res, needsInput, err := d.execBridgeResourceRead(
		ctx, sess.sessionID, target.upstream, meta, rawURI,
		reqState, req.Params.InputResponses, sink, metaLogLevel, req.ClientCapabilities(),
	)
	if err != nil {
		return nil, d.handleBridgeUpstreamError(ctx, sess, target, err)
	}
	d.clearServerError(target.poolKey)
	if needsInput {
		return res, nil
	}

	rewritten := catalog.RewriteReadResourceResultURIs(target.srvName, hubURI, res, slog.Default())
	if rewritten == nil {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{}}, nil
	}
	if rewritten.Contents == nil {
		cp := *rewritten
		cp.Contents = []*mcp.ResourceContents{}
		return &cp, nil
	}
	return rewritten, nil
}

func (d *Daemon) handleBridgeGetPrompt(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.GetPromptRequest,
) (*mcp.GetPromptResult, error) {
	if req == nil || req.Params == nil || req.Params.Name == "" {
		return nil, invalidParamsError("prompt name is required")
	}
	reqState := req.Params.RequestState
	abortToken := func() {
		if bridge := d.bridges.get(sess.sessionID); bridge != nil && isMRTRToken(reqState) {
			bridge.mrtr.abortByToken(reqState)
		}
	}

	srvName, promptName, err := catalog.ResolvePromptID(req.Params.Name)
	if err != nil {
		abortToken()
		return nil, invalidParamsError(err.Error())
	}

	target, err := d.authorizeAndAcquireBridgeServer(ctx, sess, srvName)
	if err != nil {
		abortToken()
		return nil, err
	}

	sink := progressSinkForParams(req.Session, req.Params, d.logger)
	metaLogLevel, _ := extractAndValidateMetaLogLevel(req)
	meta := mrtrCallMeta{
		method:     mcpMethodGetPrompt,
		poolKey:    target.poolKey,
		serverName: target.srvName,
		targetKey:  req.Params.Name,
		argsHash:   canonicalStringMapHash(req.Params.Arguments),
	}
	res, needsInput, err := d.execBridgeGetPrompt(
		ctx, sess.sessionID, target.upstream, meta, promptName, req.Params.Arguments,
		reqState, req.Params.InputResponses, sink, metaLogLevel, req.ClientCapabilities(),
	)
	if err != nil {
		return nil, d.handleBridgeUpstreamError(ctx, sess, target, err)
	}
	d.clearServerError(target.poolKey)
	if needsInput {
		return res, nil
	}

	if res == nil {
		return &mcp.GetPromptResult{Messages: []*mcp.PromptMessage{}}, nil
	}
	out := *res
	out.Messages = catalog.RewritePromptMessageResourceURIs(target.srvName, res.Messages, slog.Default())
	if out.Messages == nil {
		out.Messages = []*mcp.PromptMessage{}
	}
	return &out, nil
}

func (d *Daemon) handleBridgeComplete(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.CompleteRequest,
) (*mcp.CompleteResult, error) {
	if req == nil || req.Params == nil || req.Params.Ref == nil {
		return nil, invalidParamsError("completion ref is required")
	}
	srvName, upstreamRef, err := decodeCompletionRef(req.Params.Ref)
	if err != nil {
		return nil, invalidParamsError(err.Error())
	}

	authz, err := d.authorizeBridgeServer(sess, srvName)
	if err != nil {
		return nil, err
	}
	if caps, known := d.coldCatalogCapabilities(sess, authz); known && !caps.Completions {
		return emptyCompleteResult(), nil
	}

	target, err := d.acquireAuthorizedBridgeServer(ctx, sess, authz)
	if err != nil {
		return nil, err
	}
	caps := target.upstream.ServerCapabilities()
	if caps == nil || caps.Completions == nil {
		return emptyCompleteResult(), nil
	}

	upstreamParams := buildUpstreamCompleteParams(upstreamRef, req.Params)
	res, err := target.upstream.Complete(ctx, upstreamParams)
	if err != nil {
		if isUnsupportedCompleteError(err) {
			return emptyCompleteResult(), nil
		}
		return nil, d.handleBridgeUpstreamError(ctx, sess, target, err)
	}
	d.clearServerError(target.poolKey)

	if res == nil {
		return emptyCompleteResult(), nil
	}
	if res.Completion.Values == nil {
		cp := *res
		cp.Completion.Values = []string{}
		return &cp, nil
	}
	return res, nil
}

func (d *Daemon) handleBridgeSubscribe(
	ctx context.Context,
	sess *mcpSessionHandle,
	req *mcp.SubscribeRequest,
) error {
	if req == nil || req.Params == nil || req.Params.URI == "" {
		return invalidParamsError("resource URI is required")
	}
	srvName, rawURI, err := catalog.DecodeResourceURI(req.Params.URI)
	if err != nil {
		return invalidParamsError(err.Error())
	}

	authz, err := d.authorizeBridgeServer(sess, srvName)
	if err != nil {
		return err
	}
	if caps, known := d.coldCatalogCapabilities(sess, authz); known && !caps.ResourcesSubscribe {
		return invalidParamsError(fmt.Sprintf("server %q does not support resource subscriptions", authz.srvName))
	}

	target, err := d.acquireAuthorizedBridgeServer(ctx, sess, authz)
	if err != nil {
		return err
	}
	if !upstreamSupportsResourceSubscribe(target.upstream) {
		return invalidParamsError(fmt.Sprintf("server %q does not support resource subscriptions", target.srvName))
	}

	ownerSessionID := ""
	if target.upstream.Scope() == pool.ScopeSession {
		ownerSessionID = sess.sessionID
	}
	legacy := isLegacySubscriptionRequest(req)
	if err := d.subHub.subscribe(ctx, sess.sessionID, target.poolKey, ownerSessionID, target.srvName, rawURI, target.upstream, legacy); err != nil {
		return d.handleBridgeUpstreamError(ctx, sess, target, err)
	}
	d.clearServerError(target.poolKey)
	return nil
}

func (d *Daemon) handleBridgeUnsubscribe(
	_ context.Context,
	sess *mcpSessionHandle,
	req *mcp.UnsubscribeRequest,
) error {
	if req == nil || req.Params == nil || req.Params.URI == "" {
		return invalidParamsError("resource URI is required")
	}
	srvName, rawURI, err := catalog.DecodeResourceURI(req.Params.URI)
	if err != nil {
		return invalidParamsError(err.Error())
	}
	legacy := isLegacySubscriptionRequest(req)
	d.subHub.unsubscribe(sess.sessionID, srvName, rawURI, legacy)
	return nil
}

func (d *Daemon) authorizeBridgeServer(sess *mcpSessionHandle, srvName string) (authorizedBridgeServer, error) {
	if err := config.ValidateServerName(srvName); err != nil {
		return authorizedBridgeServer{}, invalidParamsError(err.Error())
	}
	view := d.resolveEffectiveView(sess.cwd)

	if untrustedSrv, isUntrusted := view.untrustedServers[srvName]; isUntrusted {
		if !untrustedSrv.MatchesProfile(sess.profile) {
			return authorizedBridgeServer{}, invalidParamsError(
				fmt.Sprintf("server %q is not available in the active profile", srvName),
			)
		}
		return authorizedBridgeServer{}, invalidParamsError(UntrustedServerMessage(srvName, view.trustStatus))
	}

	srvCfg, ok := view.cfg.Servers[srvName]
	if !ok || !srvCfg.MatchesProfile(sess.profile) {
		return authorizedBridgeServer{}, invalidParamsError(
			fmt.Sprintf("server %q is not available in the active profile", srvName),
		)
	}
	if view.isRepoServer(srvName) && !d.isRepoServerCurrent(view.repoPath, view.repoHash, srvName, srvCfg) {
		return authorizedBridgeServer{}, invalidParamsError(
			UntrustedServerMessage(srvName, config.TrustStatusUntrusted),
		)
	}

	var handle *passthroughServerHandle
	if sess.mode == ModePassthrough {
		handle = sess.passthroughHandles[srvName]
	}
	return authorizedBridgeServer{
		view:    view,
		srvName: srvName,
		srvCfg:  srvCfg,
		poolKey: poolServerKey(view, srvName),
		handle:  handle,
	}, nil
}

func (d *Daemon) acquireAuthorizedBridgeServer(
	ctx context.Context,
	sess *mcpSessionHandle,
	authz authorizedBridgeServer,
) (authorizedBridgeServer, error) {
	if authz.handle != nil {
		curView, curSrvCfg, u, errMsg, err := d.resolveForUse(ctx, authz.handle)
		switch {
		case ctx.Err() != nil:
			return authorizedBridgeServer{}, ctx.Err()
		case err != nil:
			return authorizedBridgeServer{}, d.unsentRPCError(ctx, err, authz.srvName, errMsg)
		case errMsg != "":
			return authorizedBridgeServer{}, invalidParamsError(errMsg)
		}
		authz.view = curView
		authz.srvCfg = curSrvCfg
		authz.poolKey = poolServerKey(curView, authz.srvName)
		authz.upstream = u
		return authz, nil
	}

	u, err := d.connectUpstream(ctx, authz.view, sess.sessionID, sess.cwd, authz.srvName, authz.srvCfg)
	doing := "connect to"
	if err == nil {
		doing, err = "refresh tools for", d.relist(ctx, authz.view, authz.srvName, authz.srvCfg, u, toolList(0))
	}
	if err != nil {
		if ctx.Err() != nil {
			return authorizedBridgeServer{}, ctx.Err()
		}
		lead := fmt.Sprintf("failed to %s server %q: ", doing, authz.srvName)
		out := failureWords(authz.srvName, authz.srvCfg, lead, lead, false, err)
		return authorizedBridgeServer{}, d.unsentRPCError(ctx, err, authz.srvName, out.msg)
	}
	authz.upstream = u
	return authz, nil
}

func (d *Daemon) authorizeAndAcquireBridgeServer(
	ctx context.Context,
	sess *mcpSessionHandle,
	srvName string,
) (authorizedBridgeServer, error) {
	authz, err := d.authorizeBridgeServer(sess, srvName)
	if err != nil {
		return authorizedBridgeServer{}, err
	}
	return d.acquireAuthorizedBridgeServer(ctx, sess, authz)
}

func (d *Daemon) coldCatalogCapabilities(
	sess *mcpSessionHandle,
	authz authorizedBridgeServer,
) (catalog.ServerCapabilitiesSummary, bool) {
	if sess.mode != ModeMeta {
		return catalog.ServerCapabilitiesSummary{}, false
	}
	wantSpec := serverConfigToSpec(authz.poolKey, authz.srvCfg)
	if d.subHub.liveUpstream(authz.poolKey, sess.sessionID, wantSpec) != nil {
		return catalog.ServerCapabilitiesSummary{}, false
	}
	status, entry := catalog.ServerIndexStatus(d.catalogForView(authz.view), authz.srvName, authz.srvCfg)
	if status != catalog.StatusIndexed || entry == nil || !entry.CapabilitiesKnown || entry.ToolsStale {
		return catalog.ServerCapabilitiesSummary{}, false
	}
	return entry.Capabilities, true
}

func (d *Daemon) handleBridgeUpstreamError(
	ctx context.Context,
	sess *mcpSessionHandle,
	target authorizedBridgeServer,
	err error,
) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	err = sanitizeRepoKeyError(err, target.poolKey, target.srvName)
	if errors.Is(err, auth.ErrAuthRequired) {
		msg := formatAuthRequiredMessage(target.srvName, target.srvCfg, err)
		d.recordAuthRequired(target.view, target.srvName, target.srvCfg, msg)
	} else if errors.Is(err, pool.ErrSessionReset) || errors.Is(err, pool.ErrUpstreamClosed) {
		if target.handle != nil {
			target.handle.clearIfSame(target.upstream)
		}
		owner := ""
		if target.upstream != nil && target.upstream.Scope() == pool.ScopeSession {
			owner = sess.sessionID
		}
		d.subHub.removeLiveUpstreamIfSame(target.poolKey, owner, target.upstream)
	}
	return sanitizeBridgeRPCError(err, target.poolKey, target.srvName, target.srvCfg)
}

// unsentRPCError is the error for a resource or prompt request that was not sent,
// because its server could not be used, in msg's words. What answered the connect
// did not answer the request, so its code is not passed on; a page to open is.
func (d *Daemon) unsentRPCError(ctx context.Context, err error, srvName, msg string) error {
	d.warnUnusable(ctx, "resource or prompt request could not use the server", srvName, err, msg)
	if page, ok := sanitizeURLElicitationRequiredError(srvName, err); ok {
		return page
	}
	return failedRPCError(err, msg)
}

// warnUnusable logs why a request could not use its server. One made in the pause
// between two tries has nothing new to say.
func (d *Daemon) warnUnusable(ctx context.Context, what, srvName string, err error, msg string) {
	if ctx.Err() == nil && !errors.Is(err, pool.ErrBackingOff) {
		d.logger.Warn(what, "func", "daemon.warnUnusable", "server", srvName, "error", msg)
	}
}

// failedRPCError is msg as the error of a request, which unlike a tool call has no
// result to say it in.
func failedRPCError(err error, msg string) error {
	if errors.Is(err, errRepoUntrusted) {
		return invalidParamsError(msg)
	}
	code := int64(jsonrpc.CodeInternalError)
	if cause, _ := failure.CauseOf(err, nil, 0); cause == "sign_in" {
		code = jsonrpc.CodeInvalidRequest
	}
	return &jsonrpc.Error{Code: code, Message: msg}
}

func sanitizeBridgeRPCError(err error, poolKey, srvName string, srvCfg config.ServerConfig) error {
	err = sanitizeRepoKeyError(err, poolKey, srvName)
	if sanitized, isURLElicit := sanitizeURLElicitationRequiredError(srvName, err); isURLElicit {
		return sanitized
	}
	// Nothing is recorded of a resource or a prompt. Both are reads, so asking
	// again does no harm.
	if out := failureWords(srvName, srvCfg, "", "", false, err); out != nil {
		return failedRPCError(err, out.msg)
	}
	var rpcErr *jsonrpc.Error
	if errors.As(err, &rpcErr) && rpcErr != nil && rpcErr.Code != pool.RejectedCode {
		return &jsonrpc.Error{
			Code:    rpcErr.Code,
			Message: redactServerErrorText(sanitizeRepoKeyMessage(rpcErr.Message, poolKey, srvName), srvCfg.URL),
			Data:    sanitizeBridgeRPCErrorData(rpcErr.Data, poolKey, srvName, srvCfg.URL),
		}
	}
	return &jsonrpc.Error{
		Code:    jsonrpc.CodeInternalError,
		Message: fmt.Sprintf("server %q: %s", srvName, redactServerError(err, srvCfg.URL)),
	}
}

func sanitizeBridgeRPCErrorData(data json.RawMessage, poolKey, srvName, rawURL string) json.RawMessage {
	if len(data) == 0 {
		return nil
	}
	trimmedURL := strings.TrimSpace(rawURL)
	needURL := trimmedURL != "" && config.RedactURL(trimmedURL) != trimmedURL
	needPoolKey := poolKey != "" && poolKey != srvName
	if !needURL && !needPoolKey {
		return data
	}

	sanitize := func(s string) string {
		return redactServerErrorText(sanitizeRepoKeyMessage(s, poolKey, srvName), trimmedURL)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return sanitizeRawRPCErrorData(data, sanitize)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return sanitizeRawRPCErrorData(data, sanitize)
	}

	sanitized, changed := sanitizeJSONValue(decoded, sanitize)
	if !changed {
		return data
	}
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		return nil
	}
	return json.RawMessage(encoded)
}

func sanitizeRawRPCErrorData(data json.RawMessage, sanitize func(string) string) json.RawMessage {
	cleaned := []byte(sanitize(string(data)))
	if !json.Valid(cleaned) {
		return nil
	}
	return json.RawMessage(cleaned)
}

func sanitizeJSONValue(v any, sanitize func(string) string) (any, bool) {
	switch val := v.(type) {
	case string:
		cleaned := sanitize(val)
		return cleaned, cleaned != val
	case []any:
		changed := false
		for i, item := range val {
			cleaned, itemChanged := sanitizeJSONValue(item, sanitize)
			if itemChanged {
				val[i] = cleaned
				changed = true
			}
		}
		return val, changed
	case map[string]any:
		changed := false
		out := make(map[string]any, len(val))
		for k, item := range val {
			cleanKey := sanitize(k)
			cleanVal, valChanged := sanitizeJSONValue(item, sanitize)
			if cleanKey != k || valChanged {
				changed = true
			}
			out[cleanKey] = cleanVal
		}
		if !changed {
			return val, false
		}
		return out, true
	default:
		return v, false
	}
}

func invalidParamsError(msg string) error {
	return &jsonrpc.Error{
		Code:    jsonrpc.CodeInvalidParams,
		Message: msg,
	}
}

func decodeCompletionRef(ref *mcp.CompleteReference) (string, *mcp.CompleteReference, error) {
	switch ref.Type {
	case "ref/prompt":
		srvName, promptName, err := catalog.ResolvePromptID(ref.Name)
		if err != nil {
			return "", nil, err
		}
		return srvName, &mcp.CompleteReference{Type: "ref/prompt", Name: promptName}, nil
	case "ref/resource":
		srvName, rawURI, err := catalog.DecodeResourceURI(ref.URI)
		if err != nil {
			return "", nil, err
		}
		return srvName, &mcp.CompleteReference{Type: "ref/resource", URI: rawURI}, nil
	default:
		return "", nil, fmt.Errorf("unsupported completion reference type %q", ref.Type)
	}
}

func buildUpstreamCompleteParams(ref *mcp.CompleteReference, in *mcp.CompleteParams) *mcp.CompleteParams {
	params := &mcp.CompleteParams{
		Ref:      ref,
		Argument: in.Argument,
	}
	if in.Context != nil {
		params.Context = &mcp.CompleteContext{
			Arguments: maps.Clone(in.Context.Arguments),
		}
	}
	return params
}

func emptyCompleteResult() *mcp.CompleteResult {
	return &mcp.CompleteResult{
		Completion: mcp.CompletionResultDetails{
			Values: []string{},
		},
	}
}

func isUnsupportedCompleteError(err error) bool {
	var rpcErr *jsonrpc.Error
	if !errors.As(err, &rpcErr) || rpcErr == nil {
		return false
	}
	return rpcErr.Code == jsonrpc.CodeMethodNotFound || rpcErr.Code == codeUnsupportedMethod
}

func isLegacySubscriptionRequest(req mcp.Request) bool {
	if isNilSchemaValue(req) || !mcp.HasParams(req) {
		return true
	}
	meta := req.GetParams().GetMeta()
	if v, ok := meta[mcp.MetaKeyProtocolVersion].(string); ok && v >= modernProtocolVersion {
		return false
	}
	return true
}

func (d *Daemon) isPassthroughHandleValid(view effectiveView, profile string, handle *passthroughServerHandle) bool {
	if handle == nil {
		return false
	}
	srvCfg, ok := view.cfg.Servers[handle.serverName]
	if !ok || !srvCfg.MatchesProfile(profile) {
		return false
	}
	if handle.isRepo {
		return view.repoPath == handle.repoPath &&
			view.isRepoServer(handle.serverName) &&
			d.isRepoServerCurrent(view.repoPath, view.repoHash, handle.serverName, srvCfg)
	}
	return !view.isRepoServer(handle.serverName)
}

func sortedPassthroughHandleNames(handles map[string]*passthroughServerHandle) []string {
	if len(handles) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(handles))
}

func encodeBridgeCursor(after string) string {
	raw, _ := json.Marshal(bridgeCursorToken{After: after})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeBridgeCursor(cursor string) (after string, hasCursor bool, err error) {
	if cursor == "" {
		return "", false, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", false, invalidParamsError("invalid pagination cursor")
	}
	var tok bridgeCursorToken
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tok); err != nil {
		return "", false, invalidParamsError("invalid pagination cursor")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) || tok.After == "" {
		return "", false, invalidParamsError("invalid pagination cursor")
	}
	return tok.After, true, nil
}

func paginateBridgeSlice[T any](
	sortedItems []T,
	keyFn func(T) string,
	after string,
	hasCursor bool,
	pageSize int,
) (page []T, nextCursor string) {
	if pageSize <= 0 {
		pageSize = defaultBridgePageSize
	}
	start := 0
	if hasCursor {
		start = len(sortedItems)
		for i, item := range sortedItems {
			if keyFn(item) > after {
				start = i
				break
			}
		}
	}
	remaining := sortedItems[start:]
	if len(remaining) == 0 {
		return []T{}, ""
	}
	if len(remaining) <= pageSize {
		return slices.Clone(remaining), ""
	}
	page = slices.Clone(remaining[:pageSize])
	return page, encodeBridgeCursor(keyFn(page[len(page)-1]))
}

func rewriteToolResultResourceURIs(serverName string, res *mcp.CallToolResult) *mcp.CallToolResult {
	if res == nil || len(res.Content) == 0 {
		return res
	}
	rewritten := catalog.RewriteContentResourceURIs(serverName, res.Content, slog.Default())
	if len(rewritten) == len(res.Content) && &rewritten[0] == &res.Content[0] {
		return res
	}
	cp := *res
	cp.Content = rewritten
	return &cp
}

type progressTokenProvider interface {
	GetProgressToken() any
}

func progressSinkForParams(session *mcp.ServerSession, params progressTokenProvider, logger *slog.Logger) pool.ProgressSink {
	if session == nil || isNilSchemaValue(params) {
		return nil
	}
	rawTok := params.GetProgressToken()
	if rawTok == nil {
		return nil
	}
	tok, ok := normalizeProgressToken(rawTok)
	if !ok {
		if logger != nil {
			logger.Debug("ignoring unsupported downstream progressToken type",
				"func", "daemon.progressSinkForParams",
				"token_type", fmt.Sprintf("%T", rawTok),
			)
		}
		return nil
	}

	return func(fwdCtx context.Context, update pool.ProgressUpdate) {
		if err := session.NotifyProgress(fwdCtx, &mcp.ProgressNotificationParams{
			ProgressToken: tok,
			Progress:      update.Progress,
			Total:         update.Total,
			Message:       update.Message,
		}); err != nil && fwdCtx.Err() == nil && logger != nil {
			logger.Debug("failed to forward progress notification downstream",
				"func", "daemon.progressSinkForParams",
				"error", err,
			)
		}
	}
}
