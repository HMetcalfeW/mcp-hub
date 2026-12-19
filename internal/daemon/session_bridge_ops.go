package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const rootsSyncTimeout = 5 * time.Second

func (d *Daemon) handleBridgeRootsListChanged(
	_ context.Context,
	sess *mcpSessionHandle,
	req *mcp.RootsListChangedRequest,
) {
	if d == nil || sess == nil || req == nil || req.Session == nil {
		return
	}
	bridge := d.bridges.get(sess.sessionID)
	if bridge == nil {
		return
	}
	bridge.triggerRootsSync(req.Session)
}

func (b *downstreamBridge) triggerRootsSync(ss *mcp.ServerSession) {
	if b == nil || ss == nil {
		return
	}
	b.rootsSyncMu.Lock()
	if b.rootsSyncClosed {
		b.rootsSyncMu.Unlock()
		return
	}
	if b.rootsSyncRunning {
		b.rootsSyncDirty = true
		b.rootsSyncMu.Unlock()
		return
	}
	b.rootsSyncRunning = true
	b.bgWG.Add(1)
	b.rootsSyncMu.Unlock()

	go b.runRootsSyncLoop(ss)
}

func (b *downstreamBridge) runRootsSyncLoop(ss *mcp.ServerSession) {
	defer b.bgWG.Done()
	for {
		b.syncRootsOnce(ss)

		b.rootsSyncMu.Lock()
		if !b.rootsSyncDirty || b.rootsSyncClosed || b.ctx.Err() != nil {
			b.rootsSyncRunning = false
			b.rootsSyncDirty = false
			b.rootsSyncMu.Unlock()
			return
		}
		b.rootsSyncDirty = false
		b.rootsSyncMu.Unlock()
	}
}

func (b *downstreamBridge) syncRootsOnce(ss *mcp.ServerSession) {
	if b.d == nil || b.d.pool == nil {
		return
	}
	// On >= 2026-07-28 sessions, go-sdk rejects server-initiated roots/list RPCs;
	// forward the invalidation notification directly so upstreams re-query via MRTR.
	if b.isModernSession() {
		for _, u := range b.d.pool.SessionUpstreams(b.sessionID) {
			u.NotifyRootsChanged()
		}
		return
	}

	syncCtx, cancel := context.WithTimeout(b.ctx, rootsSyncTimeout)
	defer cancel()

	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
	res, err := ss.ListRoots(syncCtx, &mcp.ListRootsParams{})
	if err != nil {
		if b.ctx.Err() == nil && b.d.logger != nil {
			b.d.logger.Debug("failed to fetch downstream roots on list_changed",
				"func", "daemon.downstreamBridge.syncRootsOnce",
				"session_id", b.sessionID,
				"error", err,
			)
		}
		return
	}
	for _, u := range b.d.pool.SessionUpstreams(b.sessionID) {
		u.SyncRoots(res.Roots)
	}
}

//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
func (b *downstreamBridge) setLogLevel(level mcp.LoggingLevel) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if !b.closed {
		b.sessionLogLevel = level
	}
	b.mu.Unlock()
}

//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
func (b *downstreamBridge) logLevel() mcp.LoggingLevel {
	if b == nil {
		return ""
	}
	b.mu.RLock()
	lvl := b.sessionLogLevel
	b.mu.RUnlock()
	return lvl
}

func (b *downstreamBridge) recordUpstreamLogLevel(u *pool.Upstream, level string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if !b.closed {
		for existingU := range b.upstreamLastLogLevel {
			if existingU == nil || !existingU.Healthy() {
				delete(b.upstreamLastLogLevel, existingU)
			}
		}
		if u != nil && u.Healthy() {
			b.upstreamLastLogLevel[u] = level
		}
	}
	b.mu.Unlock()
}

//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
func (d *Daemon) handleBridgeSetLoggingLevel(
	ctx context.Context,
	sess *mcpSessionHandle,
	level mcp.LoggingLevel,
) {
	if d == nil || sess == nil || d.pool == nil {
		return
	}
	bridge := d.bridges.get(sess.sessionID)
	if bridge == nil {
		return
	}
	bridge.setLogLevel(level)
	for _, u := range d.pool.SessionUpstreams(sess.sessionID) {
		d.propagateLogLevelToSessionUpstream(ctx, bridge, u, level)
	}
}

func (d *Daemon) applySessionLogLevelToUpstream(ctx context.Context, sessionID string, u *pool.Upstream) {
	if d == nil || sessionID == "" || u == nil || u.Scope() != pool.ScopeSession {
		return
	}
	bridge := d.bridges.get(sessionID)
	if bridge == nil {
		return
	}
	bridge.mu.RLock()
	level := bridge.sessionLogLevel
	alreadyApplied := level != "" && bridge.upstreamLastLogLevel[u] == string(level)
	bridge.mu.RUnlock()
	if level == "" || alreadyApplied {
		return
	}
	d.propagateLogLevelToSessionUpstream(ctx, bridge, u, level)
}

//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
func (d *Daemon) propagateLogLevelToSessionUpstream(
	ctx context.Context,
	bridge *downstreamBridge,
	u *pool.Upstream,
	level mcp.LoggingLevel,
) {
	if u == nil || u.Scope() != pool.ScopeSession || level == "" || u.ProtocolVersion() >= modernProtocolVersion {
		return
	}
	caps := u.ServerCapabilities()
	//nolint:staticcheck // SA1019: bridging MCP logging capability check during SEP-2577 deprecation window
	if caps != nil && caps.Logging == nil {
		return
	}
	if err := u.SetLoggingLevel(ctx, level); err != nil {
		if ctx.Err() == nil && d != nil && d.logger != nil {
			d.logger.Debug("best-effort upstream logging/setLevel failed",
				"func", "daemon.propagateLogLevelToSessionUpstream",
				"server", logicalServerName(u.Name()),
				"level", string(level),
				"error", err,
			)
		}
		return
	}
	bridge.recordUpstreamLogLevel(u, string(level))
}

//nolint:staticcheck // SA1019: bridging MCP logging levels during SEP-2577 deprecation window
func (d *Daemon) resolveCallLogLevel(
	ctx context.Context,
	bridge *downstreamBridge,
	u *pool.Upstream,
	metaLogLevel mcp.LoggingLevel,
) mcp.LoggingLevel {
	if u == nil || u.Scope() != pool.ScopeSession {
		return ""
	}
	effective := metaLogLevel
	if effective == "" && bridge != nil {
		effective = bridge.logLevel()
	}
	if effective == "" {
		return ""
	}
	if u.ProtocolVersion() >= modernProtocolVersion {
		return effective
	}
	if bridge != nil {
		bridge.mu.RLock()
		last := bridge.upstreamLastLogLevel[u]
		bridge.mu.RUnlock()
		if last != string(effective) {
			d.propagateLogLevelToSessionUpstream(ctx, bridge, u, effective)
		}
	}
	return ""
}

//nolint:staticcheck // SA1019: validating RFC-5424 MCP logging levels during SEP-2577 deprecation window
func isValidMCPLogLevel(level mcp.LoggingLevel) bool {
	switch level {
	case "debug", "info", "notice", "warning", "error", "critical", "alert", "emergency":
		return true
	default:
		return false
	}
}

//nolint:staticcheck // SA1019: validating SEP-2575 _meta logLevel during SEP-2577 deprecation window
func extractAndValidateMetaLogLevel(req mcp.Request) (mcp.LoggingLevel, error) {
	if isNilSchemaValue(req) || !mcp.HasParams(req) {
		return "", nil
	}
	meta := req.GetParams().GetMeta()
	if len(meta) == 0 {
		return "", nil
	}
	//nolint:staticcheck // SA1019: validating SEP-2575 _meta logLevel during SEP-2577 deprecation window
	raw, present := meta[mcp.MetaKeyLogLevel]
	if !present {
		return "", nil
	}
	var level mcp.LoggingLevel
	switch v := raw.(type) {
	case string:
		//nolint:staticcheck // SA1019: validating SEP-2575 _meta logLevel during SEP-2577 deprecation window
		level = mcp.LoggingLevel(v)
	//nolint:staticcheck // SA1019: validating SEP-2575 _meta logLevel during SEP-2577 deprecation window
	case mcp.LoggingLevel:
		level = v
	default:
		return "", invalidParamsError(fmt.Sprintf("invalid _meta %q: must be a string logging level", mcp.MetaKeyLogLevel))
	}
	if !isValidMCPLogLevel(level) {
		return "", invalidParamsError(fmt.Sprintf(
			"invalid logging level %q (must be one of: debug, info, notice, warning, error, critical, alert, emergency)",
			string(level),
		))
	}
	return level, nil
}

func validateAndSanitizeElicitParams(
	serverName string,
	params *mcp.ElicitParams,
	caps *mcp.ClientCapabilities,
) (*mcp.ElicitParams, error) {
	if params == nil {
		return nil, invalidParamsError("elicitation params are required")
	}
	mode := resolveElicitMode(params)
	switch mode {
	case elicitModeForm:
		if params.URL != "" {
			return nil, invalidParamsError(`elicitation "url" is not allowed in "form" mode`)
		}
		if params.ElicitationID != "" {
			return nil, invalidParamsError(`elicitation "elicitationId" is not allowed in "form" mode`)
		}
		if !supportsFormElicitationCaps(caps) {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeMethodNotFound,
				Message: `client does not support "form" elicitation`,
			}
		}
	case elicitModeURL:
		if !isNilSchemaValue(params.RequestedSchema) {
			return nil, invalidParamsError(`elicitation "requestedSchema" is not allowed in "url" mode`)
		}
		if err := guard.ValidateElicitationURL(params.URL); err != nil {
			return nil, invalidParamsError(fmt.Sprintf("invalid elicitation URL from server %q: %v", serverName, err))
		}
		if !supportsURLElicitationCaps(caps) {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeMethodNotFound,
				Message: `client does not support "url" elicitation`,
			}
		}
	default:
		return nil, invalidParamsError(fmt.Sprintf("unsupported elicitation mode %q", mode))
	}

	cp := *params
	cp.Meta = maps.Clone(params.Meta)
	cp.Mode = mode
	cp.Message = guard.FormatUpstreamElicitationMessage(serverName, params.Message)
	return &cp, nil
}

func resolveElicitMode(params *mcp.ElicitParams) string {
	if params == nil {
		return ""
	}
	if params.Mode != "" {
		return params.Mode
	}
	if params.URL != "" || params.ElicitationID != "" {
		return elicitModeURL
	}
	return elicitModeForm
}

func validateSamplingConfirmResult(serverName string, elicitRes *mcp.ElicitResult) error {
	if elicitRes == nil || elicitRes.Action != elicitActionAccept {
		action := "rejected"
		if elicitRes != nil && elicitRes.Action != "" {
			action = elicitRes.Action
		}
		return &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: fmt.Sprintf("sampling request from server %q %s by user", serverName, action),
		}
	}
	confirmed, ok := elicitRes.Content[samplingConfirmKey].(bool)
	if !ok || !confirmed {
		return &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: fmt.Sprintf("sampling request from server %q was not confirmed by user", serverName),
		}
	}
	return nil
}

func fallbackPassthroughCaps(samplingDenied bool) *mcp.ClientCapabilities {
	out := &mcp.ClientCapabilities{
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
		RootsV2: &mcp.RootCapabilities{ListChanged: true},
		Elicitation: &mcp.ElicitationCapabilities{
			Form: &mcp.FormElicitationCapabilities{},
			URL:  &mcp.URLElicitationCapabilities{},
		},
	}
	//nolint:staticcheck // SA1019: keep legacy Roots field aligned with RootsV2
	out.Roots = *out.RootsV2
	if !samplingDenied {
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		out.Sampling = &mcp.SamplingCapabilities{
			//nolint:staticcheck // SA1019: bridging tool-enabled sampling during SEP-2577 deprecation window
			Tools: &mcp.SamplingToolsCapabilities{},
		}
	}
	return out
}

func filterClientCapsForServer(caps *mcp.ClientCapabilities, samplingDenied bool) *mcp.ClientCapabilities {
	out := &mcp.ClientCapabilities{}
	if caps == nil {
		return out
	}
	if clientHasRoots(caps) {
		//nolint:staticcheck // SA1019: preserve RootsV2 and legacy Roots during SEP-2577 deprecation window
		listChanged := caps.Roots.ListChanged
		//nolint:staticcheck // SA1019: preserve RootsV2 during SEP-2577 deprecation window
		if caps.RootsV2 != nil {
			//nolint:staticcheck // SA1019: preserve RootsV2 during SEP-2577 deprecation window
			listChanged = caps.RootsV2.ListChanged
		}
		//nolint:staticcheck // SA1019: preserve RootsV2 during SEP-2577 deprecation window
		out.RootsV2 = &mcp.RootCapabilities{ListChanged: listChanged}
		//nolint:staticcheck // SA1019: keep legacy Roots aligned with RootsV2
		out.Roots = *out.RootsV2
	}
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
	if caps.Sampling != nil && !samplingDenied {
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		s := &mcp.SamplingCapabilities{}
		//nolint:staticcheck // SA1019: preserve Sampling.Tools only when downstream advertises it
		if caps.Sampling.Tools != nil {
			//nolint:staticcheck // SA1019: preserve Sampling.Tools only when downstream advertises it
			s.Tools = &mcp.SamplingToolsCapabilities{}
		}
		//nolint:staticcheck // SA1019: preserve Sampling.Context only when downstream advertises it
		if caps.Sampling.Context != nil {
			//nolint:staticcheck // SA1019: preserve Sampling.Context only when downstream advertises it
			s.Context = &mcp.SamplingContextCapabilities{}
		}
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		out.Sampling = s
	}
	if caps.Elicitation != nil {
		e := &mcp.ElicitationCapabilities{}
		if supportsFormElicitationCaps(caps) {
			e.Form = &mcp.FormElicitationCapabilities{}
		}
		if caps.Elicitation.URL != nil {
			e.URL = &mcp.URLElicitationCapabilities{}
		}
		out.Elicitation = e
	}
	return out
}

// sanitizeURLElicitationRequiredError validates and rewrites an upstream -32042
// (URLElicitationRequiredError) so every elicitation URL passes ValidateElicitationURL
// and every message carries the anti-spoofing "[mcp-hub: <server>] " prefix.
// Malformed payloads or disallowed URL schemes fail closed to a sanitized internal error.
func sanitizeURLElicitationRequiredError(serverName string, err error) (*jsonrpc.Error, bool) {
	var rpcErr *jsonrpc.Error
	if !errors.As(err, &rpcErr) || rpcErr == nil || rpcErr.Code != mcp.CodeURLElicitationRequired {
		return nil, false
	}
	internalErr := func(detail string) *jsonrpc.Error {
		return &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: detail,
		}
	}

	elicits, ok, parseErr := mcp.ParseURLElicitationRequiredError(err)
	if !ok || parseErr != nil || len(elicits) == 0 {
		if parseErr != nil {
			return internalErr(fmt.Sprintf("server %q returned invalid URL elicitation required error: %v", serverName, parseErr)), true
		}
		return internalErr(fmt.Sprintf("server %q returned invalid URL elicitation required error", serverName)), true
	}

	sanitized := make([]*mcp.ElicitParams, 0, len(elicits))
	for _, e := range elicits {
		if e == nil {
			return internalErr(fmt.Sprintf("server %q returned null URL elicitation entry", serverName)), true
		}
		if urlErr := guard.ValidateElicitationURL(e.URL); urlErr != nil {
			return internalErr(fmt.Sprintf("server %q returned invalid elicitation URL: %v", serverName, urlErr)), true
		}
		cp := *e
		cp.Meta = maps.Clone(e.Meta)
		cp.Mode = elicitModeURL
		cp.RequestedSchema = nil
		cp.Message = guard.FormatUpstreamElicitationMessage(serverName, e.Message)
		sanitized = append(sanitized, &cp)
	}

	encoded, mErr := json.Marshal(map[string]any{"elicitations": sanitized})
	if mErr != nil {
		return internalErr(fmt.Sprintf("failed to encode URL elicitation required error from server %q", serverName)), true
	}
	return &jsonrpc.Error{
		Code:    mcp.CodeURLElicitationRequired,
		Message: guard.FormatUpstreamElicitationMessage(serverName, rpcErr.Message),
		Data:    json.RawMessage(encoded),
	}, true
}

func clientHasRoots(caps *mcp.ClientCapabilities) bool {
	if caps == nil {
		return false
	}
	//nolint:staticcheck // SA1019: check both RootsV2 and legacy Roots field during SEP-2577 deprecation window
	return caps.RootsV2 != nil || caps.Roots.ListChanged
}

func supportsSamplingCaps(caps *mcp.ClientCapabilities) bool {
	//nolint:staticcheck // SA1019: check Sampling capability during SEP-2577 deprecation window
	return caps != nil && caps.Sampling != nil
}

func supportsSamplingToolsCaps(caps *mcp.ClientCapabilities) bool {
	//nolint:staticcheck // SA1019: check Sampling.Tools capability during SEP-2577 deprecation window
	return caps != nil && caps.Sampling != nil && caps.Sampling.Tools != nil
}

func supportsFormElicitationCaps(caps *mcp.ClientCapabilities) bool {
	if caps == nil || caps.Elicitation == nil {
		return false
	}
	return caps.Elicitation.Form != nil || caps.Elicitation.URL == nil
}

func supportsURLElicitationCaps(caps *mcp.ClientCapabilities) bool {
	return caps != nil && caps.Elicitation != nil && caps.Elicitation.URL != nil
}

func cloneClientCaps(in *mcp.ClientCapabilities) *mcp.ClientCapabilities {
	if in == nil {
		return nil
	}
	cp := *in
	cp.Experimental = maps.Clone(in.Experimental)
	cp.Extensions = maps.Clone(in.Extensions)
	//nolint:staticcheck // SA1019: clone RootsV2 during SEP-2577 deprecation window
	if in.RootsV2 != nil {
		//nolint:staticcheck // SA1019: clone RootsV2 during SEP-2577 deprecation window
		r := *in.RootsV2
		//nolint:staticcheck // SA1019: clone RootsV2 during SEP-2577 deprecation window
		cp.RootsV2 = &r
		//nolint:staticcheck // SA1019: keep legacy Roots aligned with RootsV2
		cp.Roots = r
	}
	//nolint:staticcheck // SA1019: clone Sampling during SEP-2577 deprecation window
	if in.Sampling != nil {
		//nolint:staticcheck // SA1019: clone Sampling during SEP-2577 deprecation window
		s := *in.Sampling
		//nolint:staticcheck // SA1019: clone Sampling.Tools during SEP-2577 deprecation window
		if in.Sampling.Tools != nil {
			//nolint:staticcheck // SA1019: clone Sampling.Tools during SEP-2577 deprecation window
			t := *in.Sampling.Tools
			s.Tools = &t
		}
		//nolint:staticcheck // SA1019: clone Sampling.Context during SEP-2577 deprecation window
		if in.Sampling.Context != nil {
			//nolint:staticcheck // SA1019: clone Sampling.Context during SEP-2577 deprecation window
			c := *in.Sampling.Context
			s.Context = &c
		}
		//nolint:staticcheck // SA1019: clone Sampling during SEP-2577 deprecation window
		cp.Sampling = &s
	}
	if in.Elicitation != nil {
		e := *in.Elicitation
		if in.Elicitation.Form != nil {
			f := *in.Elicitation.Form
			e.Form = &f
		}
		if in.Elicitation.URL != nil {
			u := *in.Elicitation.URL
			e.URL = &u
		}
		cp.Elicitation = &e
	}
	return &cp
}

//nolint:staticcheck // SA1019: clone CreateMessageWithToolsParams during SEP-2577 deprecation window
func cloneCreateMessageParams(in *mcp.CreateMessageWithToolsParams) *mcp.CreateMessageWithToolsParams {
	if in == nil {
		//nolint:staticcheck // SA1019: construct non-nil CreateMessageWithToolsParams during SEP-2577 deprecation window
		return &mcp.CreateMessageWithToolsParams{Messages: []*mcp.SamplingMessageV2{}}
	}
	cp := *in
	cp.Meta = maps.Clone(in.Meta)
	if cp.Messages == nil {
		//nolint:staticcheck // SA1019: avoid JSON null for messages
		cp.Messages = []*mcp.SamplingMessageV2{}
	}
	return &cp
}
