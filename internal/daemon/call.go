package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

func (d *Daemon) execMetaToolCall(
	callCtx context.Context,
	req *mcp.CallToolRequest,
	sessionID string,
	params passthroughParams,
	calledTier guard.Tier,
	in metaCallInput,
) (*mcp.CallToolResult, error) {
	reqState, inResp := extractCallToolMRTRParams(req)
	abortMRTR := func() {
		if bridge := d.bridges.get(sessionID); bridge != nil && isMRTRToken(reqState) {
			bridge.mrtr.abortByToken(reqState)
		}
	}

	rawArgs, callErr := validateCallInput(in.ID, in.Args, in.MaxBytes)
	if callErr != nil {
		abortMRTR()
		return toolErrorResult(callErr.msg), nil
	}

	view := d.resolveEffectiveView(params.cwd)
	rt, callErr := d.resolveCatalogTool(callCtx, view, sessionID, params.profile, params.cwd, strings.TrimSpace(in.ID))
	if callErr != nil {
		abortMRTR()
		return toolErrorResult(callErr.msg), nil
	}

	actualTier, cachedHash, dec, coercedArgs, callErr := d.classifyAndPrepareCall(view.cfg, rt, rawArgs, calledTier, true)
	if callErr != nil {
		abortMRTR()
		return toolErrorResult(callErr.msg), nil
	}

	mrtrMeta := mrtrCallMeta{
		method:     mcpMethodCallTool,
		poolKey:    poolServerKey(view, rt.srvName),
		serverName: rt.srvName,
		targetKey:  rt.canonicalID,
		argsHash:   canonicalJSONHash(coercedArgs),
	}
	confirmedViaAsk, confirmRes, protoErr := d.checkMetaToolConfirmation(
		req, sessionID, calledTier, dec, rt, coercedArgs, mrtrMeta, reqState, inResp,
	)
	if protoErr != nil {
		return nil, protoErr
	}
	if confirmRes != nil {
		return confirmRes, nil
	}

	u, _, finalArgs, callErr := d.acquireAndCheckRugPull(
		callCtx, view, sessionID, params.cwd, rt,
		actualTier, cachedHash, rawArgs, coercedArgs, calledTier, true, confirmedViaAsk,
	)
	if callErr != nil {
		abortMRTR()
		return toolErrorResult(callErr.msg), nil
	}
	mrtrMeta.argsHash = canonicalJSONHash(finalArgs)

	mrtrState, mrtrResp := "", mcp.InputResponseMap(nil)
	if isMRTRToken(reqState) {
		mrtrState = reqState
		mrtrResp = inResp
	}

	sink := progressSinkForRequest(req, d.logger)
	metaLogLevel, _ := extractAndValidateMetaLogLevel(req)
	var clientCaps *mcp.ClientCapabilities
	if req != nil {
		clientCaps = req.ClientCapabilities()
	}
	guarded, _, invokeErr, ctxErr := d.invokeUpstreamAndGuardWithMRTR(
		callCtx, sessionID, view, u, rt, mrtrMeta, confirmedViaAsk, finalArgs, in.MaxBytes,
		sink, mrtrState, mrtrResp, metaLogLevel, clientCaps,
	)
	if ctxErr != nil {
		return nil, ctxErr
	}
	if invokeErr != nil {
		return toolErrorResult(invokeErr.msg), nil
	}
	return guarded, nil
}

func extractCallToolMRTRParams(req *mcp.CallToolRequest) (string, mcp.InputResponseMap) {
	if req == nil || req.Params == nil {
		return "", nil
	}
	return req.Params.RequestState, req.Params.InputResponses
}

func (d *Daemon) checkMetaToolConfirmation(
	req *mcp.CallToolRequest,
	sessionID string,
	calledTier guard.Tier,
	dec guard.Decision,
	rt *resolvedCatalogTool,
	coercedArgs json.RawMessage,
	mrtrMeta mrtrCallMeta,
	reqState string,
	inResp mcp.InputResponseMap,
) (confirmedViaAsk bool, earlyRes *mcp.CallToolResult, protoErr error) {
	if dec.Action == guard.ActionAsk {
		if isMRTRToken(reqState) {
			bridge := d.bridges.get(sessionID)
			if bridge == nil || bridge.mrtr == nil {
				return false, nil, invalidParamsError("invalid MRTR continuation: session bridge unavailable")
			}
			confirmed, err := bridge.mrtr.verifyTokenForConfirmBypass(reqState, mrtrMeta)
			if err != nil {
				return false, nil, invalidParamsError("invalid MRTR continuation: " + err.Error())
			}
			if !confirmed {
				// Policy tightened (e.g. allow -> ask) after this MRTR call began without
				// hub confirmation: abort the pending continuation and fail closed.
				bridge.mrtr.abortByToken(reqState)
				return false, toolErrorResult(fmt.Sprintf(
					"tool %q (%s) requires user confirmation under current policy; unconfirmed continuation aborted — retry to confirm",
					rt.canonicalID, calledTier,
				)), nil
			}
			return true, nil, nil
		}
		outcome := d.confirmer.CheckOrPrompt(req, calledTier, rt.canonicalID, coercedArgs)
		switch outcome.Status {
		case guard.ConfirmNeedsInput, guard.ConfirmDenied:
			return false, outcome.Result, nil
		case guard.ConfirmApproved:
			return true, nil, nil
		}
		return false, nil, nil
	}
	if reqState != "" || len(inResp) > 0 {
		if !isMRTRToken(reqState) {
			return false, nil, invalidParamsError("invalid MRTR continuation state")
		}
		bridge := d.bridges.get(sessionID)
		if bridge == nil || bridge.mrtr == nil {
			return false, nil, invalidParamsError("invalid MRTR continuation: session bridge unavailable")
		}
		confirmed, err := bridge.mrtr.verifyTokenForConfirmBypass(reqState, mrtrMeta)
		if err != nil {
			return false, nil, invalidParamsError("invalid MRTR continuation: " + err.Error())
		}
		return confirmed, nil, nil
	}
	return false, nil, nil
}
func (d *Daemon) resolveCatalogTool(
	ctx context.Context,
	view effectiveView,
	sessionID, profile, cwd, rawID string,
) (*resolvedCatalogTool, *toolCallError) {
	srvName, toolName, canonicalID, srvCfg, callErr := lookupServerForTool(view, profile, rawID)
	if callErr != nil {
		return nil, callErr
	}
	cached, callErr := d.lookupCachedCatalogTool(ctx, view, cwd, srvName, toolName, canonicalID, srvCfg)
	if cached != nil || callErr != nil {
		return cached, callErr
	}
	return d.refreshAndResolveCatalogTool(ctx, view, sessionID, cwd, srvName, toolName, canonicalID, srvCfg)
}

func lookupServerForTool(
	view effectiveView,
	profile, rawID string,
) (srvName, toolName, canonicalID string, srvCfg config.ServerConfig, callErr *toolCallError) {
	knownNames := knownServerNamesForProfile(view, profile)
	srvName, toolName, canonicalID, err := catalog.ResolveToolID(rawID, knownNames)
	if err != nil {
		return "", "", "", config.ServerConfig{}, &toolCallError{status: http.StatusBadRequest, msg: err.Error()}
	}

	if untrustedSrv, isUntrusted := view.untrustedServers[srvName]; isUntrusted {
		if !untrustedSrv.MatchesProfile(profile) {
			return "", "", "", config.ServerConfig{}, &toolCallError{
				status: http.StatusNotFound,
				msg:    fmt.Sprintf("server %q is not available in the active profile", srvName),
			}
		}
		return "", "", "", config.ServerConfig{}, &toolCallError{
			status: http.StatusForbidden,
			msg:    UntrustedServerMessage(srvName, view.trustStatus),
		}
	}

	srvCfg, ok := view.cfg.Servers[srvName]
	if !ok || !srvCfg.MatchesProfile(profile) {
		return "", "", "", config.ServerConfig{}, &toolCallError{
			status: http.StatusNotFound,
			msg:    fmt.Sprintf("server %q is not available in the active profile", srvName),
		}
	}
	return srvName, toolName, canonicalID, srvCfg, nil
}

func (d *Daemon) lookupCachedCatalogTool(
	ctx context.Context,
	view effectiveView,
	cwd, srvName, toolName, canonicalID string,
	srvCfg config.ServerConfig,
) (*resolvedCatalogTool, *toolCallError) {
	status, entry := catalog.ServerIndexStatus(d.catalogForView(view), srvName, srvCfg)
	justSynced := false
	if status == catalog.StatusUnindexed {
		_ = d.syncServerSingleflight(ctx, view, srvName, cwd)
		justSynced = true
		status, entry = catalog.ServerIndexStatus(d.catalogForView(view), srvName, srvCfg)
	}

	if justSynced && status == catalog.StatusAuthRequired {
		return nil, &toolCallError{
			status: http.StatusUnauthorized,
			msg:    authRequiredMessageFromEntry(srvName, srvCfg, entry),
		}
	}

	if status == catalog.StatusIndexed && entry != nil {
		if te, found := findCatalogTool(entry.Tools, toolName); found {
			return &resolvedCatalogTool{
				srvName:     srvName,
				toolName:    toolName,
				canonicalID: canonicalID,
				srvCfg:      srvCfg,
				entry:       te,
			}, nil
		}
	}
	return nil, nil
}

func (d *Daemon) refreshAndResolveCatalogTool(
	ctx context.Context,
	view effectiveView,
	sessionID, cwd, srvName, toolName, canonicalID string,
	srvCfg config.ServerConfig,
) (*resolvedCatalogTool, *toolCallError) {
	// Unknown tool ID (or stale auth_required/error entry): acquire upstream and refresh tools/list ONCE.
	u, acqErr := d.acquireUpstream(ctx, view, sessionID, cwd, srvName, srvCfg)
	if acqErr != nil {
		return nil, mapUpstreamCallError(srvName, srvCfg, "failed to connect to server", acqErr)
	}
	tools, refErr := u.RefreshTools(ctx)
	if refErr != nil {
		refErr = sanitizeRepoKeyError(refErr, poolServerKey(view, srvName), srvName)
		if errors.Is(refErr, auth.ErrAuthRequired) && ctx.Err() == nil {
			d.recordAuthRequired(view, srvName, srvCfg, formatAuthRequiredMessage(srvName, srvCfg, refErr))
		}
		return nil, mapUpstreamCallError(srvName, srvCfg, "failed to refresh tools for server", refErr)
	}

	refreshedEntry := d.updateServerCatalogSnapshot(view, srvName, srvCfg, u, tools)
	te, found := findCatalogTool(refreshedEntry.Tools, toolName)
	if !found {
		return nil, &toolCallError{
			status: http.StatusNotFound,
			msg:    fmt.Sprintf("tool %q not found on server %q", toolName, srvName),
		}
	}
	return &resolvedCatalogTool{
		srvName:     srvName,
		toolName:    toolName,
		canonicalID: canonicalID,
		srvCfg:      srvCfg,
		entry:       te,
		upstream:    u,
	}, nil
}

func knownServerNamesForProfile(view effectiveView, profile string) []string {
	active := matchingServerNames(view.cfg, profile)
	if len(view.untrustedServers) == 0 {
		return active
	}
	known := make([]string, 0, len(active)+len(view.untrustedServers))
	known = append(known, active...)
	for _, name := range sortedServerMapNames(view.untrustedServers) {
		if view.untrustedServers[name].MatchesProfile(profile) {
			known = append(known, name)
		}
	}
	slices.Sort(known)
	return known
}

func authRequiredMessageFromEntry(serverName string, srvCfg config.ServerConfig, entry *catalog.ServerEntry) string {
	reason := ""
	if entry != nil {
		reason = strings.TrimSpace(entry.LastError)
	}
	redactedURL := config.RedactURL(srvCfg.URL)
	reason = redactServerErrorText(reason, srvCfg.URL)
	hint := actionableAuthHint(serverName, srvCfg)
	if reason != "" {
		if strings.Contains(reason, hint) {
			return reason
		}
		if strings.Contains(reason, auth.ErrAuthRequired.Error()) {
			if strings.Contains(reason, "; ") {
				return reason
			}
			return reason + "; " + hint
		}
	}
	return auth.NewAuthRequiredError(serverName, redactedURL, hint, reason).Error()
}

func mapUpstreamCallError(serverName string, srvCfg config.ServerConfig, prefix string, err error) *toolCallError {
	switch {
	case errors.Is(err, errRepoUntrusted):
		return &toolCallError{
			status: http.StatusForbidden,
			msg:    err.Error(),
		}
	case errors.Is(err, auth.ErrAuthRequired):
		return &toolCallError{
			status: http.StatusUnauthorized,
			msg:    formatAuthRequiredMessage(serverName, srvCfg, err),
		}
	case errors.Is(err, auth.ErrForbidden):
		return &toolCallError{
			status: http.StatusForbidden,
			msg:    fmt.Sprintf("%s %q: %s", prefix, serverName, redactServerError(err, srvCfg.URL)),
		}
	case errors.Is(err, pool.ErrSessionReset):
		return &toolCallError{
			status: http.StatusBadGateway,
			msg:    redactServerErrorText(formatSessionResetMessage(serverName, err), srvCfg.URL),
		}
	default:
		return &toolCallError{
			status: http.StatusBadGateway,
			msg:    fmt.Sprintf("%s %q: %s", prefix, serverName, redactServerError(err, srvCfg.URL)),
		}
	}
}

func (d *Daemon) classifyAndPrepareCall(
	cfg *config.Config,
	rt *resolvedCatalogTool,
	rawArgs json.RawMessage,
	calledTier guard.Tier,
	explicitTier bool,
) (actualTier guard.Tier, cachedHash string, dec guard.Decision, coercedArgs json.RawMessage, callErr *toolCallError) {
	actualTier, cachedHash, _, overrideStale, err := catalog.ClassifyTool(
		rt.entry.Tool,
		cfg.Policy.EffectiveStrictDestructive(rt.srvName),
		rt.srvCfg.ReadOnlyOverrides,
	)
	if err != nil {
		return "", "", guard.Decision{}, nil, &toolCallError{
			status: http.StatusInternalServerError,
			msg:    fmt.Sprintf("failed to classify tool %q: %v", rt.canonicalID, err),
		}
	}
	if overrideStale {
		d.logger.Warn("read_only_override hash mismatch; falling back to fail-safe classification",
			"func", "daemon.classifyAndPrepareCall",
			"tool_id", rt.canonicalID,
			"tier", actualTier,
		)
	}

	effectiveCalledTier := calledTier
	if !explicitTier {
		effectiveCalledTier = actualTier
	}

	dec = configPolicyToGuard(cfg.Policy).Evaluate(rt.canonicalID, rt.srvName, actualTier, effectiveCalledTier)
	if dec.TierMismatch {
		return "", "", dec, nil, &toolCallError{status: http.StatusBadRequest, msg: dec.Reason}
	}
	if dec.Action == guard.ActionDeny {
		return "", "", dec, nil, &toolCallError{status: http.StatusForbidden, msg: dec.Reason}
	}

	coercedArgs, err = guard.CoerceArgs(rawArgs, rt.entry.Tool.InputSchema)
	if err != nil {
		return "", "", dec, nil, &toolCallError{
			status: http.StatusBadRequest,
			msg:    fmt.Sprintf("failed to coerce arguments for %q: %v", rt.canonicalID, err),
		}
	}
	return actualTier, cachedHash, dec, coercedArgs, nil
}

func (d *Daemon) acquireAndCheckRugPull(
	ctx context.Context,
	view effectiveView,
	sessionID, cwd string,
	rt *resolvedCatalogTool,
	actualTier guard.Tier,
	cachedHash string,
	rawArgs, coercedArgs json.RawMessage,
	calledTier guard.Tier,
	explicitTier, confirmedViaAsk bool,
) (*pool.Upstream, guard.Tier, json.RawMessage, *toolCallError) {
	u := rt.upstream
	if u == nil {
		var err error
		u, err = d.acquireUpstream(ctx, view, sessionID, cwd, rt.srvName, rt.srvCfg)
		if err != nil {
			return nil, "", nil, mapUpstreamCallError(rt.srvName, rt.srvCfg, "failed to connect to server", err)
		}
	} else if view.isRepoServer(rt.srvName) && !d.isRepoServerCurrent(view.repoPath, view.repoHash, rt.srvName, rt.srvCfg) {
		poolKey := poolServerKey(view, rt.srvName)
		d.discardUntrustedUpstream(view, rt.srvName, rt.srvCfg, poolKey, serverConfigToSpec(poolKey, rt.srvCfg), u)
		return nil, "", nil, &toolCallError{
			status: http.StatusForbidden,
			msg:    UntrustedServerMessage(rt.srvName, config.TrustStatusUntrusted),
		}
	}

	liveTools := u.Tools()
	liveTool := findLiveTool(liveTools, rt.toolName)
	if liveTool == nil {
		d.updateServerCatalogSnapshot(view, rt.srvName, rt.srvCfg, u, liveTools)
		return nil, "", nil, &toolCallError{
			status: http.StatusNotFound,
			msg:    fmt.Sprintf("tool %q is no longer advertised by server %q", rt.toolName, rt.srvName),
		}
	}

	liveHash, err := catalog.DefinitionHash(liveTool)
	if err != nil {
		return nil, "", nil, &toolCallError{
			status: http.StatusInternalServerError,
			msg:    fmt.Sprintf("failed to hash live tool %q: %v", rt.canonicalID, err),
		}
	}
	if liveHash == cachedHash {
		return u, actualTier, coercedArgs, nil
	}

	return d.handleLiveToolDrift(view, u, rt, liveTools, liveTool, cachedHash, liveHash, rawArgs, calledTier, explicitTier, confirmedViaAsk)
}

func (d *Daemon) handleLiveToolDrift(
	view effectiveView,
	u *pool.Upstream,
	rt *resolvedCatalogTool,
	liveTools []*mcp.Tool,
	liveTool *mcp.Tool,
	cachedHash, liveHash string,
	rawArgs json.RawMessage,
	calledTier guard.Tier,
	explicitTier, confirmedViaAsk bool,
) (*pool.Upstream, guard.Tier, json.RawMessage, *toolCallError) {
	d.logger.Warn("detected call-time tool definition drift; refreshing catalog and re-evaluating policy",
		"func", "daemon.handleLiveToolDrift",
		"tool_id", rt.canonicalID,
		"old_hash", cachedHash,
		"new_hash", liveHash,
	)
	d.updateServerCatalogSnapshot(view, rt.srvName, rt.srvCfg, u, liveTools)

	liveTier, _, _, liveStale, err := catalog.ClassifyTool(liveTool, view.cfg.Policy.EffectiveStrictDestructive(rt.srvName), rt.srvCfg.ReadOnlyOverrides)
	if err != nil {
		return nil, "", nil, &toolCallError{
			status: http.StatusInternalServerError,
			msg:    fmt.Sprintf("failed to re-classify live tool %q: %v", rt.canonicalID, err),
		}
	}

	effectiveCalledTier := calledTier
	if !explicitTier {
		effectiveCalledTier = liveTier
	}
	liveDec := configPolicyToGuard(view.cfg.Policy).Evaluate(rt.canonicalID, rt.srvName, liveTier, effectiveCalledTier)
	if liveDec.TierMismatch {
		prefix := "tool definition changed on upstream"
		if liveStale {
			prefix = "tool definition changed on upstream and invalidated pinned read_only_override"
		}
		return nil, "", nil, &toolCallError{
			status: http.StatusBadRequest,
			msg:    fmt.Sprintf("%s: %s", prefix, liveDec.Reason),
		}
	}
	if liveDec.Action == guard.ActionDeny {
		return nil, "", nil, &toolCallError{
			status: http.StatusForbidden,
			msg:    "tool definition changed on upstream: " + liveDec.Reason,
		}
	}
	if liveDec.Action == guard.ActionAsk || confirmedViaAsk {
		return nil, "", nil, &toolCallError{
			status: http.StatusForbidden,
			msg:    fmt.Sprintf("tool %q definition changed on upstream; inspect updated schema and retry", rt.canonicalID),
		}
	}

	reCoerced, err := guard.CoerceArgs(rawArgs, liveTool.InputSchema)
	if err != nil {
		return nil, "", nil, &toolCallError{
			status: http.StatusBadRequest,
			msg:    fmt.Sprintf("failed to coerce arguments after tool drift for %q: %v", rt.canonicalID, err),
		}
	}
	return u, liveTier, reCoerced, nil
}

func (d *Daemon) invokeUpstreamAndGuard(
	ctx context.Context,
	view effectiveView,
	u *pool.Upstream,
	rt *resolvedCatalogTool,
	coercedArgs json.RawMessage,
	reqMaxBytes int,
	sink pool.ProgressSink,
) (guarded *mcp.CallToolResult, resultID string, callErr *toolCallError, ctxErr error) {
	meta := mrtrCallMeta{
		method:     mcpMethodCallTool,
		poolKey:    poolServerKey(view, rt.srvName),
		serverName: rt.srvName,
		targetKey:  rt.canonicalID,
		argsHash:   canonicalJSONHash(coercedArgs),
	}
	return d.invokeUpstreamAndGuardWithMRTR(ctx, "", view, u, rt, meta, false, coercedArgs, reqMaxBytes, sink, "", nil, "", nil)
}

func (d *Daemon) invokeUpstreamAndGuardWithMRTR(
	ctx context.Context,
	sessionID string,
	view effectiveView,
	u *pool.Upstream,
	rt *resolvedCatalogTool,
	meta mrtrCallMeta,
	hubConfirmed bool,
	coercedArgs json.RawMessage,
	reqMaxBytes int,
	sink pool.ProgressSink,
	reqState string,
	inResp mcp.InputResponseMap,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
	clientCaps *mcp.ClientCapabilities,
) (guarded *mcp.CallToolResult, resultID string, callErr *toolCallError, ctxErr error) {
	res, needsInput, err := d.execToolCallWithMRTRConfirmed(
		ctx, sessionID, u, meta, hubConfirmed, rt.toolName, coercedArgs, reqState, inResp, sink, metaLogLevel, clientCaps,
	)
	if err != nil {
		if mrtrRPC, ok := unwrapMRTRProtocolError(err); ok {
			return nil, "", nil, mrtrRPC
		}
		err = sanitizeRepoKeyError(err, poolServerKey(view, rt.srvName), rt.srvName)
		if sanitized, isURLElicit := sanitizeURLElicitationRequiredError(rt.srvName, err); isURLElicit {
			return nil, "", nil, sanitized
		}
		var rpcErr *jsonrpc.Error
		if errors.As(err, &rpcErr) && rpcErr.Code == jsonrpc.CodeInvalidParams {
			refreshed := d.handleInvalidParamsRefresh(ctx, view, u, rt.srvName, rt.srvCfg, view.cfg.Policy, rt.toolName, rt.canonicalID, rpcErr)
			return refreshed, "", nil, nil
		}
		if errors.Is(err, auth.ErrAuthRequired) {
			msg := formatAuthRequiredMessage(rt.srvName, rt.srvCfg, err)
			if ctx.Err() == nil {
				d.recordAuthRequired(view, rt.srvName, rt.srvCfg, msg)
			}
			return nil, "", &toolCallError{status: http.StatusUnauthorized, msg: msg}, nil
		}
		if errors.Is(err, auth.ErrForbidden) {
			return nil, "", &toolCallError{
				status: http.StatusForbidden,
				msg:    fmt.Sprintf("upstream tool call %q forbidden: %s", rt.canonicalID, redactServerError(err, rt.srvCfg.URL)),
			}, nil
		}
		if errors.Is(err, pool.ErrSessionReset) {
			return nil, "", &toolCallError{
				status: http.StatusBadGateway,
				msg:    redactServerErrorText(formatSessionResetMessage(rt.srvName, err), rt.srvCfg.URL),
			}, nil
		}
		if ctx.Err() != nil {
			return nil, "", nil, ctx.Err()
		}
		return nil, "", &toolCallError{
			status: http.StatusBadGateway,
			msg:    fmt.Sprintf("upstream tool call %q failed: %s", rt.canonicalID, redactServerError(err, rt.srvCfg.URL)),
		}, nil
	}

	d.clearServerError(poolServerKey(view, rt.srvName))
	if needsInput {
		return res, "", nil, nil
	}
	res = rewriteToolResultResourceURIs(rt.srvName, res)

	guarded, resultID = guard.GuardResult(res, guard.OutputOptions{
		Mode:           ModeMeta,
		ToolID:         rt.canonicalID,
		MaxOutputBytes: resolveMaxOutputBytes(reqMaxBytes, view.cfg.Policy.MaxOutputBytes),
		MaxErrorBytes:  view.cfg.Policy.MaxErrorBytes,
		Cache:          d.resultCache,
	})
	return guarded, resultID, nil, nil
}

func (d *Daemon) handleInvalidParamsRefresh(
	ctx context.Context,
	view effectiveView,
	u *pool.Upstream,
	srvName string,
	srvCfg config.ServerConfig,
	policy config.PolicyConfig,
	toolName, canonicalID string,
	rpcErr *jsonrpc.Error,
) *mcp.CallToolResult {
	tools, refErr := u.RefreshTools(ctx)
	if refErr != nil {
		refErr = sanitizeRepoKeyError(refErr, poolServerKey(view, srvName), srvName)
		if errors.Is(refErr, auth.ErrAuthRequired) && ctx.Err() == nil {
			d.recordAuthRequired(view, srvName, srvCfg, formatAuthRequiredMessage(srvName, srvCfg, refErr))
		}
		d.logger.Warn("failed to refresh tools after -32602 invalid params",
			"func", "daemon.handleInvalidParamsRefresh",
			"tool_id", canonicalID,
			"error", refErr,
		)
		return toolErrorResult(fmt.Sprintf(
			"invalid params (-32602) for %q: %s (tool schema refresh also failed: %s)",
			canonicalID, rpcErr.Message, redactServerError(refErr, srvCfg.URL),
		))
	}

	d.updateServerCatalogSnapshot(view, srvName, srvCfg, u, tools)
	liveTool := findLiveTool(tools, toolName)
	if liveTool == nil {
		return toolErrorResult(fmt.Sprintf(
			"invalid params (-32602) for %q: %s; refreshed tools/list shows this tool is no longer advertised",
			canonicalID, rpcErr.Message,
		))
	}

	tier, _, _, _, err := catalog.ClassifyTool(liveTool, policy.EffectiveStrictDestructive(srvName), srvCfg.ReadOnlyOverrides)
	if err != nil {
		tier = guard.TierWrite
	}
	sig := catalog.FormatSignature(canonicalID, liveTool, tier)

	var b strings.Builder
	fmt.Fprintf(&b, "invalid params (-32602) for %q: %s\n", canonicalID, rpcErr.Message)
	fmt.Fprintf(&b, "Refreshed signature: %s\n", sig)
	if liveTool.InputSchema != nil {
		if rawSchema, mErr := json.Marshal(liveTool.InputSchema); mErr == nil {
			fmt.Fprintf(&b, "Refreshed input_schema: %s\n", string(rawSchema))
		}
	}
	b.WriteString("Retry with arguments matching the refreshed schema.")
	return toolErrorResult(b.String())
}
