package daemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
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
) (result *mcp.CallToolResult, callError error) {
	callCtx, rec := newCallRecord(callCtx, doorMeta, strings.TrimSpace(in.ID), in.Args)
	defer func() {
		rec.resultBytes = resultSize(result)
		d.logCall(rec)
	}()
	reqState, inResp := extractCallToolMRTRParams(req)
	abortMRTR := func() {
		if bridge := d.bridges.get(sessionID); bridge != nil && isMRTRToken(reqState) {
			bridge.mrtr.abortByToken(reqState)
		}
	}

	rawArgs, callErr := validateCallInput(in.ID, in.Args, in.MaxBytes)
	if callErr != nil {
		abortMRTR()
		rec.refuse(reasonBadRequest)
		return toolErrorResult(callErr.msg), nil
	}

	view := d.resolveEffectiveView(params.cwd)
	host, target, callErr := d.callTarget(view, sessionID, params.profile, params.cwd, strings.TrimSpace(in.ID))
	if callErr != nil {
		abortMRTR()
		rec.refuse(targetRefusal(callErr))
		return toolErrorResult(callErr.msg), nil
	}
	rec.named(target.Server, target.Name)
	rec.stdio = host.srvCfg.Transport != config.TransportHTTP
	host.rec = rec

	mrtrMeta := mrtrCallMeta{
		method:     mcpMethodCallTool,
		poolKey:    poolServerKey(view, target.Server),
		serverName: target.Server,
		targetKey:  target.ID,
	}
	sent := false
	reply, err := engine.Run(callCtx, host, engine.Request{
		Tool: target,
		As:   calledTier,
		Args: rawArgs,
		Confirm: func(p engine.Prepared) (engine.Confirmation, error) {
			mrtrMeta.argsHash = canonicalJSONHash(p.Args)
			mrtrMeta.defHash = p.Hash
			subject := guard.Subject{Caller: sessionID, Tool: target.ID, Hash: p.Hash, Tier: p.Tier, Args: p.Args, Note: p.Unlisted.Note, Override: p.Decision.Override}
			confirmedViaAsk, confirmRes, protoErr := d.confirmCall(
				rec, req, sessionID, p.Decision, subject, mrtrMeta, reqState, inResp,
			)
			return engine.Confirmation{Approved: confirmedViaAsk, Reply: confirmRes}, protoErr
		},
		Send: func(ctx context.Context, u *pool.Upstream, a engine.Allowed) (*mcp.CallToolResult, bool, error) {
			sent = true
			mrtrMeta.argsHash, mrtrMeta.defHash = canonicalJSONHash(a.Args), a.Hash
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
			return d.execToolCallWithMRTRConfirmed(
				rec.sending(ctx), sessionID, u, mrtrMeta, a.Approved, target.Name, a.Args, mrtrState, mrtrResp, sink, metaLogLevel, clientCaps,
				host.beforeSend(ctx, target, u, a),
			)
		},
	})
	if err != nil {
		rec.engineError(callCtx, err)
		failed, protoErr := host.callFailure(callCtx, target, err)
		if protoErr != nil {
			return nil, protoErr
		}
		if !sent {
			abortMRTR()
		}
		return toolErrorResult(failed.msg), nil
	}
	rec.answered(reply)
	guarded, _ := d.guardReply(view, target, reply, in.MaxBytes)
	noteInResult(guarded, reply)
	return guarded, nil
}

// answered records a reply of engine.Run.
func (r *callRecord) answered(reply engine.Reply) {
	r.tier = string(reply.Tier)
	switch {
	case reply.FromServer:
		r.result(reply.Result, reply.NeedsInput)
	case r.call != nil:
		// The engine's own answer to a call the server rejected.
		r.outcome, r.reason = outcomeFailed, "the server refused the arguments"
	}
}

// noteInResult adds the note after the server's own content. It stays out of a
// question from the server, and of a result that has only structured content,
// where a client may read that because there is no content.
func noteInResult(res *mcp.CallToolResult, reply engine.Reply) {
	note := reply.Unlisted.Note
	if note == "" || reply.NeedsInput || (len(res.Content) == 0 && res.StructuredContent != nil) {
		return
	}
	res.Content = append(slices.Clip(res.Content), &mcp.TextContent{Text: note})
}

// guardReply bounds what the server answered. Other answers are the hub's own
// and pass through.
func (d *Daemon) guardReply(
	view effectiveView,
	target engine.Target,
	reply engine.Reply,
	reqMaxBytes int,
) (*mcp.CallToolResult, string) {
	if !reply.FromServer {
		return reply.Result, ""
	}
	d.clearServerError(poolServerKey(view, target.Server))
	if reply.NeedsInput {
		return reply.Result, ""
	}
	return guard.GuardResult(rewriteToolResultResourceURIs(target.Server, reply.Result), guard.OutputOptions{
		Mode:           ModeMeta,
		ToolID:         target.ID,
		MaxOutputBytes: resolveMaxOutputBytes(reqMaxBytes, view.cfg.Policy.MaxOutputBytes),
		MaxErrorBytes:  view.cfg.Policy.MaxErrorBytes,
		Cache:          d.resultCache,
	})
}

func extractCallToolMRTRParams(req *mcp.CallToolRequest) (string, mcp.InputResponseMap) {
	if req == nil || req.Params == nil {
		return "", nil
	}
	return req.Params.RequestState, req.Params.InputResponses
}

// confirmCall is the person's part in a call the policy has not refused, for
// the meta tools and passthrough. A reply or an error answers the call.
func (d *Daemon) confirmCall(
	rec *callRecord,
	req *mcp.CallToolRequest,
	sessionID string,
	dec guard.Decision,
	subject guard.Subject,
	mrtrMeta mrtrCallMeta,
	reqState string,
	inResp mcp.InputResponseMap,
) (approved bool, reply *mcp.CallToolResult, protoErr error) {
	approved, reply, protoErr = d.checkToolConfirmation(req, sessionID, dec, subject, mrtrMeta, reqState, inResp)
	switch {
	case protoErr != nil:
		rec.refuse(reasonContinuation)
	case callToolResultNeedsInput(reply):
		rec.outcome, rec.reason = outcomeAsked, "the policy asks for approval"
	case reply != nil:
		rec.refuse(whyNotApproved(req, inResp))
	}
	return approved, reply, protoErr
}

func (d *Daemon) checkToolConfirmation(
	req *mcp.CallToolRequest,
	sessionID string,
	dec guard.Decision,
	subject guard.Subject,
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
					subject.Tool, subject.Tier,
				)), nil
			}
			return true, nil, nil
		}
		outcome := d.confirmer.CheckOrPrompt(req, subject)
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

// daemonHost is the engine's view of one call: the servers its directory sees
// and the session that asks.
type daemonHost struct {
	d         *Daemon
	view      effectiveView
	sessionID string
	cwd       string
	srvCfg    config.ServerConfig
	rec       *callRecord
}

// callTarget resolves a tool id against the servers this call may see.
func (d *Daemon) callTarget(
	view effectiveView,
	sessionID, profile, cwd, rawID string,
) (*daemonHost, engine.Target, *toolCallError) {
	srvName, toolName, canonicalID, srvCfg, callErr := lookupServerForTool(view, profile, rawID)
	if callErr != nil {
		return nil, engine.Target{}, callErr
	}
	host := &daemonHost{d: d, view: view, sessionID: sessionID, cwd: cwd, srvCfg: srvCfg}
	return host, serverTarget(view.cfg, srvCfg, canonicalID, srvName, toolName), nil
}

// serverTarget is a tool of one of the daemon's servers, under its settings in cfg.
func serverTarget(cfg *config.Config, srv config.ServerConfig, id, server, tool string) engine.Target {
	return engine.Target{
		ID:        id,
		Server:    server,
		Name:      tool,
		Strict:    cfg.Policy.EffectiveStrictDestructive(server),
		Overrides: srv.ReadOnlyOverrides,
		// The daemon's servers are the ones its user configured and trusts.
		TrustAnnotations: true,
		Filter:           srv.ToolFilter(),
	}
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

// beforeSend runs once a call holds its slot, which may have taken long, for
// both MCP modes and HTTP: what is sent on u must still be what a allowed.
func (h *daemonHost) beforeSend(ctx context.Context, t engine.Target, u *pool.Upstream, a engine.Allowed) func() error {
	return func() error {
		d := h.d
		// Reads the list again only if it may be old. A change the server has
		// announced makes it so, whether or not the catalog has the new list yet.
		if err := d.relist(ctx, h.view, t.Server, h.srvCfg, u, toolList(0)); err != nil {
			return &engine.Failure{Stage: engine.StageList, Err: err}
		}
		srv, cfg, ok := d.currentServer(h.view.isRepoServer(t.Server), h.cwd, t.Server)
		// u is a connection to the server as it was configured when the call arrived.
		if !ok || !serverConfigToSpec(t.Server, srv).Equal(serverConfigToSpec(t.Server, h.srvCfg)) {
			return &engine.Refusal{Kind: engine.ServerChanged, Reason: fmt.Sprintf(
				"the configuration of server %q changed or is no longer trusted, so the call was not sent", t.Server)}
		}
		return engine.CheckBeforeSend(serverTarget(cfg, srv, t.ID, t.Server, t.Name), u.Tools(), a)
	}
}

// Cached reads the catalog, syncing a server that was never indexed.
func (h *daemonHost) Cached(ctx context.Context, t engine.Target) (*mcp.Tool, error) {
	d := h.d
	status, entry := catalog.ServerIndexStatus(d.catalogForView(h.view), t.Server, h.srvCfg)
	justSynced := false
	var syncErr error
	if status == catalog.StatusUnindexed {
		syncErr = d.syncServerSingleflight(ctx, h.view, t.Server, h.cwd)
		justSynced = true
		status, entry = catalog.ServerIndexStatus(d.catalogForView(h.view), t.Server, h.srvCfg)
	}

	if justSynced && status == catalog.StatusAuthRequired {
		// The line is to have the status the server answered with.
		if h.rec != nil && syncErr != nil {
			h.rec.failed(ctx, syncErr, true)
		}
		return nil, &toolCallError{
			status: http.StatusUnauthorized,
			msg:    authRequiredMessageFromEntry(t.Server, h.srvCfg, entry),
		}
	}

	if status == catalog.StatusIndexed && entry != nil && !entry.ToolsStale {
		if te, found := findCatalogTool(entry.Tools, t.Name); found {
			return te.Tool, nil
		}
	}
	return nil, nil
}

func (h *daemonHost) Connect(ctx context.Context, t engine.Target) (*pool.Upstream, error) {
	return h.d.acquireUpstream(ctx, h.view, h.sessionID, h.cwd, t.Server, h.srvCfg)
}

func (h *daemonHost) Recheck(t engine.Target, u *pool.Upstream) error {
	d, view := h.d, h.view
	if view.isRepoServer(t.Server) && !d.isRepoServerCurrent(view.repoPath, view.repoHash, t.Server, h.srvCfg) {
		poolKey := poolServerKey(view, t.Server)
		d.discardUntrustedUpstream(view, t.Server, h.srvCfg, poolKey, serverConfigToSpec(poolKey, h.srvCfg), u)
		return &toolCallError{
			status: http.StatusForbidden,
			msg:    UntrustedServerMessage(t.Server, config.TrustStatusUntrusted),
		}
	}
	return nil
}

func (h *daemonHost) Listed(t engine.Target, _ *pool.Upstream, tools []*mcp.Tool) *mcp.Tool {
	entry := h.d.updateServerCatalogTools(h.view, t.Server, h.srvCfg, tools)
	te, _ := findCatalogTool(entry.Tools, t.Name)
	return te.Tool
}

func (h *daemonHost) Decide(_ context.Context, c engine.Candidate) guard.Decision {
	dec := h.view.rules().Evaluate(c.Tool.ID, c.Tool.Server, c.Tier, c.As)
	h.rec.decided(c.Tier, dec)
	return dec
}

func (h *daemonHost) ListFailed(ctx context.Context, t engine.Target, err error) error {
	err = sanitizeRepoKeyError(err, poolServerKey(h.view, t.Server), t.Server)
	if errors.Is(err, auth.ErrAuthRequired) && ctx.Err() == nil {
		h.d.recordAuthRequired(h.view, t.Server, h.srvCfg, formatAuthRequiredMessage(t.Server, h.srvCfg, err))
	}
	return err
}

func (h *daemonHost) CallError(t engine.Target, err error) (bool, error) {
	var (
		refusal *engine.Refusal
		failure *engine.Failure
	)
	// Both from beforeSend: the hub's own, and nothing was sent.
	if errors.As(err, &refusal) {
		return true, refusal
	}
	if errors.As(err, &failure) {
		return true, failure
	}
	if mrtrRPC, ok := unwrapMRTRProtocolError(err); ok {
		return true, mrtrRPC
	}
	err = sanitizeRepoKeyError(err, poolServerKey(h.view, t.Server), t.Server)
	if sanitized, isURLElicit := sanitizeURLElicitationRequiredError(t.Server, err); isURLElicit {
		return true, sanitized
	}
	return false, err
}

func (h *daemonHost) Redact(_ engine.Target, err error) string {
	return redactServerError(err, h.srvCfg.URL)
}

func (h *daemonHost) StaleOverride(t engine.Target, tier guard.Tier) {
	h.d.logger.Warn("read_only_override hash mismatch; falling back to fail-safe classification",
		"func", "daemon.classifyAndPrepareCall",
		"tool_id", t.ID,
		"tier", tier,
	)
}

func (h *daemonHost) Drifted(t engine.Target, oldHash, newHash string) {
	h.d.logger.Warn("detected call-time tool definition drift; refreshing catalog and re-evaluating policy",
		"func", "daemon.handleLiveToolDrift",
		"tool_id", t.ID,
		"old_hash", oldHash,
		"new_hash", newHash,
	)
}

func (h *daemonHost) RefreshFailed(t engine.Target, err error) {
	h.d.logger.Warn("failed to refresh tools after -32602 invalid params",
		"func", "daemon.handleInvalidParamsRefresh",
		"tool_id", t.ID,
		"error", err,
	)
}

// callFailure words an error from engine.Run. A non-nil second result goes to
// the client as it is, not as a tool error.
func (h *daemonHost) callFailure(ctx context.Context, t engine.Target, err error) (*toolCallError, error) {
	var (
		failure *engine.Failure
		refusal *engine.Refusal
		worded  *toolCallError
	)
	switch {
	case errors.As(err, &refusal):
		out := &toolCallError{status: refusalStatus(refusal.Kind), msg: refusal.Reason}
		if refusal.Kind == engine.Hidden {
			out.code = CodeToolHidden
		}
		return out, nil
	case errors.As(err, &failure):
		doing := "failed to connect to server"
		switch failure.Stage {
		case engine.StageList:
			doing = "failed to refresh tools for server"
		case engine.StageCall:
			return h.sendFailure(ctx, t, failure.Err)
		}
		lead := fmt.Sprintf("%s %q: ", doing, t.Server)
		return failureWords(t.Server, h.srvCfg, lead, lead, false, failure.Err), nil
	case errors.As(err, &worded):
		return worded, nil
	default:
		return nil, err
	}
}

func refusalStatus(kind engine.Kind) int {
	switch kind {
	case engine.TierMismatch, engine.BadArgs:
		return http.StatusBadRequest
	case engine.NotFound:
		return http.StatusNotFound
	case engine.Internal:
		return http.StatusInternalServerError
	default:
		return http.StatusForbidden
	}
}

func (h *daemonHost) sendFailure(ctx context.Context, t engine.Target, err error) (*toolCallError, error) {
	call := fmt.Sprintf("upstream tool call %q", t.ID)
	sent := h.rec == nil || h.rec.wasSent()
	out := failureWords(t.Server, h.srvCfg, call+" failed: ", call+" forbidden: ", sent, err)
	// What the server said of the call stands. Else a caller that gave up has no use for words.
	switch cause, _ := failure.CauseOf(err, nil, 0); {
	case cause == "sign_in" && ctx.Err() == nil:
		h.d.recordAuthRequired(h.view, t.Server, h.srvCfg, out.msg)
	case cause == "sign_in", cause == "forbidden", cause == "too_large", errors.Is(err, pool.ErrSessionReset):
	case ctx.Err() != nil:
		return nil, ctx.Err()
	}
	return out, nil
}

// toolMayHaveRun ends the message for a call whose answer was lost.
const toolMayHaveRun = "; the tool may have run"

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

// failureWords is what a caller of any way in is told of err, a request to a
// server that did not succeed, and the status the HTTP API answers with. lead
// begins the sentence where the error's own text follows it, and refused does
// where the server refuses the account. A way in with no lead passes any other
// error on as it is, and gets nil. sent says that the server may have run the
// request.
func failureWords(server string, srvCfg config.ServerConfig, lead, refused string, sent bool, err error) *toolCallError {
	out := &toolCallError{status: http.StatusBadGateway}
	switch cause, _ := failure.CauseOf(err, nil, 0); {
	case errors.Is(err, errRepoUntrusted):
		out.status, out.msg = http.StatusForbidden, err.Error()
	case cause == "sign_in":
		out.status, out.msg = http.StatusUnauthorized, formatAuthRequiredMessage(server, srvCfg, err)
	case cause == "forbidden":
		out.status, out.msg = http.StatusForbidden, refused+redactServerError(err, srvCfg.URL)
	// Before the lost session, which the answer to the notice that a call was
	// given up may have reported: the server ran the call.
	case cause == "too_large":
		out.msg = fmt.Sprintf("server %q sent an answer over the limit of %d MiB, which was dropped",
			server, pool.DefaultResponseBytes>>20)
		if sent {
			out.msg += toolMayHaveRun
		}
	case errors.Is(err, pool.ErrSessionReset):
		next := "; retry the call to reconnect"
		if sent { // another request found the session gone while the server had this one
			next = toolMayHaveRun
		}
		out.msg = redactServerErrorText(fmt.Sprintf("upstream HTTP session for server %q expired and was reset (%s)%s",
			server, redactServerError(err, ""), next), srvCfg.URL)
	case lead == "":
		return nil
	default:
		out.msg = lead + redactServerError(err, srvCfg.URL)
	}
	return out
}
