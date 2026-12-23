package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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

const (
	metaToolDiscover        = "discover_tools"
	metaToolCallRead        = "call_read"
	metaToolCallWrite       = "call_write"
	metaToolCallDestructive = "call_destructive"
)

type discoverToolInput struct {
	Query  string   `json:"query"`
	Server string   `json:"server"`
	IDs    []string `json:"ids"`
	Limit  int      `json:"limit"`
}

type callReadInput struct {
	ID       string          `json:"id"`
	Args     json.RawMessage `json:"args"`
	ResultID string          `json:"result_id"`
	Select   string          `json:"select"`
	Offset   int             `json:"offset"`
	MaxBytes int             `json:"max_bytes"`
}

type metaCallInput struct {
	ID       string          `json:"id"`
	Args     json.RawMessage `json:"args"`
	MaxBytes int             `json:"max_bytes"`
}

type resolvedCatalogTool struct {
	srvName     string
	toolName    string
	canonicalID string
	srvCfg      config.ServerConfig
	entry       catalog.ToolEntry
	upstream    *pool.Upstream
}

type toolCallError struct {
	status int
	msg    string
}

func (d *Daemon) buildMetaMCPServer(
	sessionID string,
	params passthroughParams,
	getSessionID func() string,
) *mcp.Server {
	view := d.resolveEffectiveView(params.cwd)
	cat := d.catalogForView(view)
	manifest := catalog.FormatManifestWithUntrusted(d.manifestCatalog(view, cat), view.cfg, view.untrustedServers, params.profile)
	sess := newMCPSessionHandle(sessionID, ModeMeta, params, nil)

	// Non-nil Tools with ListChanged: false hard-suppresses tools/list_changed
	// notifications so client LLM prompt prefixes stay cache-stable.
	mcpServer := mcp.NewServer(
		&mcp.Implementation{Name: "mcp-hub", Version: d.version},
		d.bridgeServerOptions(sess, manifest, &mcp.ToolCapabilities{ListChanged: false}, getSessionID),
	)
	sess.mcpServer = mcpServer
	d.bridges.ensure(sessionID)
	d.subHub.registerSessionHandle(sess)

	// Install protocolBridgeMiddleware BEFORE addShutdownCancelMiddleware so
	// daemon shutdown cancels callCtx outermost (go-sdk wraps right-to-left).
	d.attachProtocolBridge(mcpServer, sess)
	addShutdownCancelMiddleware(d.sessionCtx, mcpServer)
	d.registerMetaTools(mcpServer, sessionID, params, manifest)
	return mcpServer
}

func (d *Daemon) runMetaSession(
	sessionCtx context.Context,
	conn net.Conn,
	br *bufio.Reader,
	params passthroughParams,
) {
	sessionID := d.nextSessionID("meta")
	defer d.releaseSessionUpstreams(sessionID)

	mcpServer := d.buildMetaMCPServer(sessionID, params, nil)

	d.logger.Info("starting meta MCP session",
		"func", "daemon.runMetaSession",
		"session_id", sessionID,
		"profile", params.profile,
	)

	transport := buildHijackedTransport(conn, br)
	err := mcpServer.Run(sessionCtx, transport)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		d.logger.Debug("meta MCP session ended with error",
			"func", "daemon.runMetaSession",
			"session_id", sessionID,
			"error", err,
		)
	}
}

func (d *Daemon) registerMetaTools(
	mcpServer *mcp.Server,
	sessionID string,
	params passthroughParams,
	manifest string,
) {
	d.registerDiscoverTool(mcpServer, params, manifest)
	d.registerCallReadTool(mcpServer, sessionID, params)
	d.registerCallTierTool(mcpServer, sessionID, params, metaToolCallWrite, guard.TierWrite,
		"Execute a write-tier (non-destructive state-mutating) upstream tool by id.", false)
	d.registerCallTierTool(mcpServer, sessionID, params, metaToolCallDestructive, guard.TierDestructive,
		"Execute a destructive upstream tool by id (subject to policy and confirmation).", true)
}

func (d *Daemon) registerDiscoverTool(mcpServer *mcp.Server, params passthroughParams, manifest string) {
	tool := &mcp.Tool{
		Name: metaToolDiscover,
		Description: "Search indexed upstream MCP tools, list servers (server=\"*\"), " +
			"or inspect full tool schemas by ID (ids=[...]).\n" + manifest,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"description": "Identifier-aware keyword query across tool names, servers, tags, parameter names, and descriptions.",
				},
				"server": map[string]any{
					"type":        "string",
					"description": "Filter by server name, or \"*\" to list configured servers and their index status.",
				},
				"ids": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "Tool IDs (<server>__<tool> or unambiguous <server>.<tool>) to expand with full schemas and annotations.",
				},
				"limit": map[string]any{
					"type":        "integer",
					"description": "Maximum number of search matches to return (default 6, max 50).",
				},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: new(false),
			OpenWorldHint:   new(false),
		},
	}

	mcpServer.AddTool(tool, func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return d.handleMetaDiscover(callCtx, req, params)
	})
}

func (d *Daemon) registerCallReadTool(mcpServer *mcp.Server, sessionID string, params passthroughParams) {
	tool := &mcp.Tool{
		Name: metaToolCallRead,
		Description: "Execute a read-only upstream tool by id, OR inspect a cached oversized output " +
			"by result_id using optional select (jq) and byte offset/max_bytes.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"id": map[string]any{
					"type":        "string",
					"description": "Tool ID (<server>__<tool> or unambiguous <server>.<tool>). Mutually exclusive with result_id.",
				},
				"args": map[string]any{
					"type":        "object",
					"description": "JSON arguments object for the upstream tool.",
				},
				"result_id": map[string]any{
					"type":        "string",
					"description": "Cached overflow result_id to slice without re-calling any upstream tool. Mutually exclusive with id.",
				},
				"select": map[string]any{
					"type":        "string",
					"description": "Optional jq filter expression when slicing a cached JSON result_id.",
				},
				"offset": map[string]any{
					"type":        "integer",
					"description": "Byte offset for slicing a cached result_id (default 0).",
				},
				"max_bytes": map[string]any{
					"type":        "integer",
					"description": "Maximum output bytes (capped by policy max_output_bytes).",
				},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: new(false),
		},
	}

	mcpServer.AddTool(tool, func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return d.handleMetaCallRead(callCtx, req, sessionID, params)
	})
}

func (d *Daemon) registerCallTierTool(
	mcpServer *mcp.Server,
	sessionID string,
	params passthroughParams,
	name string,
	tier guard.Tier,
	description string,
	destructive bool,
) {
	tool := &mcp.Tool{
		Name:        name,
		Description: description,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"id": map[string]any{
					"type":        "string",
					"description": "Tool ID (<server>__<tool> or unambiguous <server>.<tool>).",
				},
				"args": map[string]any{
					"type":        "object",
					"description": "JSON arguments object for the upstream tool.",
				},
				"max_bytes": map[string]any{
					"type":        "integer",
					"description": "Maximum output bytes (capped by policy max_output_bytes).",
				},
			},
			"required": []string{"id"},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: new(destructive),
		},
	}

	mcpServer.AddTool(tool, func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return d.handleMetaCallTier(callCtx, req, sessionID, params, tier)
	})
}

func (d *Daemon) handleMetaDiscover(
	callCtx context.Context,
	req *mcp.CallToolRequest,
	params passthroughParams,
) (*mcp.CallToolResult, error) {
	var in discoverToolInput
	if err := decodeToolArguments(req, &in, true); err != nil {
		return toolErrorResult(err.Error()), nil
	}

	resp := d.discoverTools(callCtx, DiscoverRequest{
		Query:   in.Query,
		Server:  in.Server,
		IDs:     in.IDs,
		Limit:   in.Limit,
		Profile: params.profile,
		Cwd:     params.cwd,
	})
	return jsonTextResult(resp)
}

func (d *Daemon) handleMetaCallRead(
	callCtx context.Context,
	req *mcp.CallToolRequest,
	sessionID string,
	params passthroughParams,
) (*mcp.CallToolResult, error) {
	var in callReadInput
	if err := decodeToolArguments(req, &in, false); err != nil {
		return toolErrorResult(err.Error()), nil
	}

	id := strings.TrimSpace(in.ID)
	resultID := strings.TrimSpace(in.ResultID)
	if id != "" && resultID != "" {
		return toolErrorResult("call_read accepts either id or result_id, not both"), nil
	}
	if id == "" && resultID == "" {
		return toolErrorResult("call_read requires either id or result_id"), nil
	}

	if resultID != "" {
		return d.handleMetaResultSlice(callCtx, resultID, in.Select, in.Offset, in.MaxBytes)
	}
	if in.Select != "" || in.Offset != 0 {
		return toolErrorResult("select and offset are only supported when slicing a result_id"), nil
	}
	return d.execMetaToolCall(callCtx, req, sessionID, params, guard.TierRead, metaCallInput{
		ID:       id,
		Args:     in.Args,
		MaxBytes: in.MaxBytes,
	})
}

func (d *Daemon) handleMetaResultSlice(
	callCtx context.Context,
	resultID, selectExpr string,
	offset, maxBytes int,
) (*mcp.CallToolResult, error) {
	effectiveMax := maxBytes
	if effectiveMax >= 0 {
		effectiveMax = resolveMaxOutputBytes(maxBytes, d.configSnapshot().Policy.MaxOutputBytes)
	}
	sliceRes, err := d.resultCache.Slice(callCtx, resultID, selectExpr, offset, effectiveMax)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	return jsonTextResult(sliceRes)
}

func (d *Daemon) handleMetaCallTier(
	callCtx context.Context,
	req *mcp.CallToolRequest,
	sessionID string,
	params passthroughParams,
	tier guard.Tier,
) (*mcp.CallToolResult, error) {
	var in metaCallInput
	if err := decodeToolArguments(req, &in, false); err != nil {
		return toolErrorResult(err.Error()), nil
	}
	return d.execMetaToolCall(callCtx, req, sessionID, params, tier, in)
}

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

func (d *Daemon) execHTTPToolCall(ctx context.Context, req ToolCallRequest) (*ToolCallResponse, int, string) {
	rawArgs, callErr := validateCallInput(req.ID, req.Args, req.MaxBytes)
	if callErr != nil {
		return nil, callErr.status, callErr.msg
	}

	calledTier, explicitTier, tierErr := parseOptionalTier(req.Tier)
	if tierErr != nil {
		return nil, http.StatusBadRequest, tierErr.Error()
	}

	sessionID := d.nextSessionID("http")
	defer d.releaseSessionUpstreams(sessionID)

	cwd := strings.TrimSpace(req.Cwd)
	profile := strings.TrimSpace(req.Profile)
	view := d.resolveEffectiveView(cwd)
	rt, callErr := d.resolveCatalogTool(ctx, view, sessionID, profile, cwd, strings.TrimSpace(req.ID))
	if callErr != nil {
		return nil, callErr.status, callErr.msg
	}

	actualTier, cachedHash, dec, coercedArgs, callErr := d.classifyAndPrepareCall(view.cfg, rt, rawArgs, calledTier, explicitTier)
	if callErr != nil {
		return nil, callErr.status, callErr.msg
	}
	if dec.Action == guard.ActionAsk {
		msg := fmt.Sprintf(
			"%s; HTTP /v1/tools/call has no interactive confirmation channel (use MCP meta-mode or set %q = \"allow\" under [policy.tools])",
			dec.Reason, rt.canonicalID,
		)
		return nil, http.StatusForbidden, msg
	}

	u, finalTier, finalArgs, callErr := d.acquireAndCheckRugPull(
		ctx, view, sessionID, cwd, rt,
		actualTier, cachedHash, rawArgs, coercedArgs, calledTier, explicitTier, false,
	)
	if callErr != nil {
		return nil, callErr.status, callErr.msg
	}

	guarded, resultID, invokeErr, ctxErr := d.invokeUpstreamAndGuard(ctx, view, u, rt, finalArgs, req.MaxBytes, nil)
	if ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return nil, http.StatusGatewayTimeout, ctxErr.Error()
		}
		return nil, http.StatusBadGateway, ctxErr.Error()
	}
	if invokeErr != nil {
		return nil, invokeErr.status, invokeErr.msg
	}

	return &ToolCallResponse{
		ToolID:            rt.canonicalID,
		Tier:              string(finalTier),
		IsError:           guarded.IsError,
		Content:           encodeMCPContent(guarded.Content),
		StructuredContent: guarded.StructuredContent,
		ResultID:          resultID,
	}, http.StatusOK, ""
}

func validateCallInput(id string, rawArgs json.RawMessage, maxBytes int) (json.RawMessage, *toolCallError) {
	if strings.TrimSpace(id) == "" {
		return nil, &toolCallError{status: http.StatusBadRequest, msg: "tool id is required"}
	}
	if maxBytes < 0 {
		return nil, &toolCallError{status: http.StatusBadRequest, msg: "max_bytes must be >= 0"}
	}
	unwrapped, err := unwrapOuterArgs(rawArgs)
	if err != nil {
		return nil, &toolCallError{status: http.StatusBadRequest, msg: err.Error()}
	}
	return unwrapped, nil
}

func parseOptionalTier(raw string) (guard.Tier, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false, nil
	}
	t := guard.Tier(trimmed)
	switch t {
	case guard.TierRead, guard.TierWrite, guard.TierDestructive:
		return t, true, nil
	default:
		return "", false, fmt.Errorf("invalid tier %q (must be read, write, or destructive)", trimmed)
	}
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

	if status == catalog.StatusIndexed && entry != nil && !entry.ToolsStale {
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

func (d *Daemon) acquireUpstream(
	ctx context.Context,
	view effectiveView,
	sessionID, cwd, srvName string,
	srvCfg config.ServerConfig,
) (*pool.Upstream, error) {
	poolKey := poolServerKey(view, srvName)
	spec := serverConfigToSpec(poolKey, srvCfg)
	isRepo := view.isRepoServer(srvName)

	if isRepo && !d.isRepoServerCurrent(view.repoPath, view.repoHash, srvName, srvCfg) {
		return nil, fmt.Errorf("%w: %s", errRepoUntrusted, UntrustedServerMessage(srvName, config.TrustStatusUntrusted))
	}
	if isRepo && srvCfg.Transport == config.TransportHTTP && srvCfg.Auth == config.AuthOAuth {
		d.recordOAuthRepoPath(poolKey, view.repoPath)
	}

	bridge := d.bridges.get(sessionID)
	releaseAcquireCall := func() {}
	if bridge != nil && spec.Normalized().Scope == pool.ScopeSession {
		releaseAcquireCall = bridge.enterServerCall(ctx, poolKey)
	}
	u, err := d.pool.Acquire(ctx, sessionID, cwd, spec)
	releaseAcquireCall()
	if err != nil {
		err = sanitizeRepoKeyError(err, poolKey, srvName)
		if ctx.Err() == nil {
			if isRepo && !d.isRepoServerCurrent(view.repoPath, view.repoHash, srvName, srvCfg) {
				d.clearServerError(poolKey)
				return nil, fmt.Errorf("%w: %s", errRepoUntrusted, UntrustedServerMessage(srvName, config.TrustStatusUntrusted))
			}
			if errors.Is(err, auth.ErrAuthRequired) {
				d.recordAuthRequired(view, srvName, srvCfg, formatAuthRequiredMessage(srvName, srvCfg, err))
			} else {
				d.setServerError(poolKey, redactServerError(err, srvCfg.URL), false)
			}
		}
		return nil, err
	}

	if isRepo {
		if !d.isRepoServerCurrent(view.repoPath, view.repoHash, srvName, srvCfg) {
			d.discardUntrustedUpstream(view, srvName, srvCfg, poolKey, spec, u)
			return nil, fmt.Errorf("%w: %s", errRepoUntrusted, UntrustedServerMessage(srvName, config.TrustStatusUntrusted))
		}
		d.trackRepoServer(poolKey, view.repoPath, srvName, srvCfg, spec)
		if spec.Normalized().Scope == config.ScopeSession {
			d.trackRepoSessionUpstream(view.repoPath, sessionID, poolKey, srvName, u)
		}
		// Re-verify after tracking so a concurrent `hub untrust` + reload that raced
		// ahead of tracking cannot leave an untrusted upstream registered or live.
		if !d.isRepoServerCurrent(view.repoPath, view.repoHash, srvName, srvCfg) {
			d.discardUntrustedUpstream(view, srvName, srvCfg, poolKey, spec, u)
			return nil, fmt.Errorf("%w: %s", errRepoUntrusted, UntrustedServerMessage(srvName, config.TrustStatusUntrusted))
		}
	}

	// An upstream that was already connected says nothing about a rejected token.
	d.clearNonAuthError(poolKey)
	ownerSessionID := ""
	if u.Scope() == pool.ScopeSession {
		ownerSessionID = sessionID
		d.applySessionLogLevelToUpstream(ctx, sessionID, u)
	}
	repoPath := ""
	if isRepo {
		repoPath = view.repoPath
	}
	d.subHub.recordLiveUpstream(poolKey, ownerSessionID, srvName, repoPath, srvCfg, u)
	return u, nil
}

type activeRepoSpec struct {
	repo        *config.RepoConfig
	repoTrusted bool
	srvCfg      config.ServerConfig
	active      bool
	spec        pool.UpstreamSpec
}

func (d *Daemon) loadActiveTrustedRepoSpec(repoPath, srvName, poolKey string) activeRepoSpec {
	repo, trusted := d.loadTrustedRepo(repoPath)
	srvCfg, active := d.activeTrustedRepoServer(repo, srvName)
	return activeRepoSpec{
		repo:        repo,
		repoTrusted: trusted,
		srvCfg:      srvCfg,
		active:      active,
		spec:        serverConfigToSpec(poolKey, srvCfg),
	}
}

func (d *Daemon) discardUntrustedUpstream(
	view effectiveView,
	srvName string,
	srvCfg config.ServerConfig,
	poolKey string,
	spec pool.UpstreamSpec,
	u *pool.Upstream,
) {
	cur := d.loadActiveTrustedRepoSpec(view.repoPath, srvName, poolKey)
	if cur.active && spec.Equal(cur.spec) {
		// Server srvName is still actively trusted under the same upstream spec
		// (for example after a transient untrust->re-trust or unrelated edit).
		if spec.Normalized().Scope == config.ScopeShared {
			// Register tracking even if discard ran before trackRepoServer so a
			// subsequent `hub untrust` + reload still evicts the live shared upstream.
			d.trackRepoServer(poolKey, view.repoPath, srvName, cur.srvCfg, cur.spec)
			// Re-verify after tracking so a concurrent `hub untrust` + reload that raced
			// ahead of tracking cannot leave an untrusted shared upstream live.
			cur = d.loadActiveTrustedRepoSpec(view.repoPath, srvName, poolKey)
			if cur.active && spec.Equal(cur.spec) {
				return
			}
		} else {
			// ScopeSession callers receive errRepoUntrusted and will never use or untrack u;
			// close u cleanly while preserving other sessions' live upstreams and tracking.
			if u != nil {
				_ = u.Close()
			}
			d.updateTrackedRepoServer(poolKey, cur.srvCfg, cur.spec)
			return
		}
	}

	d.subHub.detachPoolKey(poolKey)

	teardownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if spec.Normalized().Scope == config.ScopeShared {
		_ = d.pool.EvictSharedIfSpec(teardownCtx, poolKey, spec)
	} else {
		var detached []repoSessionEntry
		if cur.repoTrusted {
			detached = d.detachRepoSessionUpstreamsIfSpec(view.repoPath, poolKey, spec)
		} else {
			detached = d.detachRepoSessionUpstreams(view.repoPath, poolKey)
		}
		d.closeRepoSessionUpstreams(detached)
		if u != nil {
			// Close is sync.Once-idempotent, so closing u guarantees teardown even
			// when discard ran before trackRepoSessionUpstream registered u.
			_ = u.Close()
		}
	}

	untracked := d.untrackRepoServerIfSpec(poolKey, spec)
	if !cur.repoTrusted {
		d.subHub.detachPoolKeyPrefix(repoPoolKeyPrefix(view.repoPath))
		d.evictOAuthHandlers(poolKey, "")
		d.clearServerError(poolKey)
		d.deleteRepoCatalog(view.repoPath)
		return
	}
	if untracked {
		d.clearServerError(poolKey)
		d.restoreRepoTrackingIfLive(cur.repo, srvName, poolKey)
	}
	staleHash := catalog.StaticConfigHash(srvCfg)
	if !cur.active || catalog.StaticConfigHash(cur.srvCfg) != staleHash {
		d.deleteRepoCatalogServerIfHash(view.repoPath, srvName, staleHash)
	}
}

func decodeToolArguments(req *mcp.CallToolRequest, dst any, optional bool) error {
	var raw json.RawMessage
	if req != nil && req.Params != nil {
		raw = req.Params.Arguments
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		if optional {
			return nil
		}
		return errors.New("tool arguments are required")
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return fmt.Errorf("invalid tool arguments: %w", err)
	}
	return nil
}

func unwrapOuterArgs(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage("{}"), nil
	}
	if trimmed[0] == '"' {
		var encoded string
		if err := json.Unmarshal(trimmed, &encoded); err != nil {
			return nil, fmt.Errorf("invalid args string: %w", err)
		}
		inner := bytes.TrimSpace([]byte(encoded))
		if len(inner) == 0 {
			return json.RawMessage("{}"), nil
		}
		if inner[0] != '{' || !json.Valid(inner) {
			return nil, errors.New("args must be a JSON object")
		}
		return json.RawMessage(inner), nil
	}
	if trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, errors.New("args must be a JSON object")
	}
	return trimmed, nil
}

func findCatalogTool(entries []catalog.ToolEntry, name string) (catalog.ToolEntry, bool) {
	for _, te := range entries {
		if te.Name == name && te.Tool != nil {
			return te, true
		}
	}
	return catalog.ToolEntry{}, false
}

func findLiveTool(tools []*mcp.Tool, name string) *mcp.Tool {
	for _, t := range tools {
		if t != nil && t.Name == name {
			return t
		}
	}
	return nil
}

func encodeMCPContent(blocks []mcp.Content) []any {
	if len(blocks) == 0 {
		return nil
	}
	out := make([]any, 0, len(blocks))
	for _, blk := range blocks {
		out = append(out, blk)
	}
	return out
}

func jsonTextResult(payload any) (*mcp.CallToolResult, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return toolErrorResult("failed to encode response: " + err.Error()), nil
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
	}, nil
}

func toolErrorResult(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: msg}},
	}
}
