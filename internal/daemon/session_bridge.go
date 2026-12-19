package daemon

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	mcpMethodInitialize = "initialize"
	mcpMethodDiscover   = "server/discover"
	mcpMethodCallTool   = "tools/call"
	mcpMethodSetLevel   = "logging/setLevel"

	notificationForwardTimeout = 5 * time.Second
	mrtrSecretBytes            = 32
	elicitModeForm             = "form"
	elicitModeURL              = "url"
	elicitActionAccept         = "accept"
	samplingConfirmKey         = "confirm"
)

type activeCallEntry struct {
	seq uint64
	ctx context.Context
}

type sessionBridgeManager struct {
	d          *Daemon
	mrtrSecret []byte
	mrtrTTL    time.Duration
	mrtrNow    func() time.Time

	mu       sync.RWMutex
	closed   bool
	sessions map[string]*downstreamBridge
}

func newSessionBridgeManager(d *Daemon) *sessionBridgeManager {
	secret := make([]byte, mrtrSecretBytes)
	if _, err := rand.Read(secret); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	return &sessionBridgeManager{
		d:          d,
		mrtrSecret: secret,
		mrtrTTL:    defaultMRTRTTL,
		mrtrNow:    time.Now,
		sessions:   make(map[string]*downstreamBridge),
	}
}

func (m *sessionBridgeManager) ensure(sessionID string) *downstreamBridge {
	if m == nil || sessionID == "" {
		return nil
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil
	}
	existing := m.sessions[sessionID]
	m.mu.RUnlock()
	if existing != nil {
		return existing
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	if cur := m.sessions[sessionID]; cur != nil {
		m.mu.Unlock()
		return cur
	}
	b := newDownstreamBridge(m.d, sessionID, m.mrtrSecret, m.mrtrTTL, m.mrtrNow)
	m.sessions[sessionID] = b
	m.mu.Unlock()

	b.syncPoolBridge()
	return b
}

func (m *sessionBridgeManager) get(sessionID string) *downstreamBridge {
	if m == nil || sessionID == "" {
		return nil
	}
	m.mu.RLock()
	b := m.sessions[sessionID]
	m.mu.RUnlock()
	return b
}

func (m *sessionBridgeManager) detach(sessionID string) *downstreamBridge {
	if m == nil || sessionID == "" {
		return nil
	}
	m.mu.Lock()
	b := m.sessions[sessionID]
	delete(m.sessions, sessionID)
	m.mu.Unlock()
	if b != nil {
		b.beginClose()
	}
	return b
}

func (m *sessionBridgeManager) beginCloseAll() []*downstreamBridge {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	m.closed = true
	bridges := make([]*downstreamBridge, 0, len(m.sessions))
	for _, b := range m.sessions {
		bridges = append(bridges, b)
	}
	clear(m.sessions)
	m.mu.Unlock()

	for _, b := range bridges {
		b.beginClose()
	}
	return bridges
}

func waitClosedBridges(bridges []*downstreamBridge) {
	for _, b := range bridges {
		b.waitClosed()
	}
}

type downstreamBridge struct {
	d         *Daemon
	sessionID string

	ctx    context.Context
	cancel context.CancelFunc
	mrtr   *mrtrBroker

	// Lock ordering: syncMu -> mu -> pool.mu.
	// sessionBridgeManager.mu is never held across syncMu or pool calls, and
	// rootsSyncMu is never nested with syncMu or mu.
	syncMu sync.Mutex

	mu                   sync.RWMutex
	closed               bool
	session              *mcp.ServerSession
	caps                 *mcp.ClientCapabilities
	capsKnown            bool
	passthroughFallback  bool
	protocolVersion      string
	protocolNegotiated   bool
	disabledClientMRTR   bool
	serverCalls          map[string][]activeCallEntry
	lastModernCtx        map[string]context.Context
	nextCallSeq          uint64
	upstreamLastLogLevel map[*pool.Upstream]string
	//nolint:staticcheck // SA1019: bridging MCP logging/setLevel during SEP-2577 deprecation window
	sessionLogLevel mcp.LoggingLevel

	rootsSyncMu      sync.Mutex
	rootsSyncClosed  bool
	rootsSyncRunning bool
	rootsSyncDirty   bool
	bgWG             sync.WaitGroup
}

func newDownstreamBridge(
	d *Daemon,
	sessionID string,
	secret []byte,
	ttl time.Duration,
	now func() time.Time,
) *downstreamBridge {
	parent := context.Background()
	if d != nil && d.sessionCtx != nil {
		parent = d.sessionCtx
	}
	ctx, cancel := context.WithCancel(parent)
	b := &downstreamBridge{
		d:                    d,
		sessionID:            sessionID,
		ctx:                  ctx,
		cancel:               cancel,
		serverCalls:          make(map[string][]activeCallEntry),
		lastModernCtx:        make(map[string]context.Context),
		upstreamLastLogLevel: make(map[*pool.Upstream]string),
	}
	b.mrtr = newMRTRBroker(b, secret, ttl, now)
	return b
}

func (b *downstreamBridge) beginClose() {
	if b == nil {
		return
	}
	b.syncMu.Lock()
	b.mu.Lock()
	b.closed = true
	clear(b.serverCalls)
	clear(b.lastModernCtx)
	clear(b.upstreamLastLogLevel)
	b.mu.Unlock()

	if b.d != nil && b.d.pool != nil {
		b.d.pool.SetSessionBridge(b.sessionID, nil)
	}
	b.syncMu.Unlock()

	// Prevent new roots-sync goroutines from calling bgWG.Add before waitClosed waits.
	b.rootsSyncMu.Lock()
	b.rootsSyncClosed = true
	b.rootsSyncMu.Unlock()

	b.cancel()
	if b.mrtr != nil {
		b.mrtr.cancelAll()
	}
}

func (b *downstreamBridge) waitClosed() {
	if b == nil {
		return
	}
	if b.mrtr != nil {
		b.mrtr.waitClosed()
	}
	b.bgWG.Wait()
}

func (b *downstreamBridge) buildPoolBridgeLocked(disableMRTR bool) *pool.SessionBridge {
	return &pool.SessionBridge{
		CapabilitiesForServer: b.capabilitiesForServer,
		DisableClientMRTR:     disableMRTR,
		ListRoots:             b.handleUpstreamListRoots,
		CreateMessage:         b.handleUpstreamCreateMessage,
		Elicit:                b.handleUpstreamElicit,
		OnElicitationComplete: b.handleUpstreamElicitationComplete,
		OnLoggingMessage:      b.handleUpstreamLoggingMessage,
	}
}

func (b *downstreamBridge) syncPoolBridge() {
	if b == nil || b.d == nil || b.d.pool == nil {
		return
	}
	b.syncMu.Lock()
	defer b.syncMu.Unlock()

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	disableMRTR := b.protocolVersion >= modernProtocolVersion
	b.disabledClientMRTR = disableMRTR
	pb := b.buildPoolBridgeLocked(disableMRTR)
	b.mu.Unlock()

	b.d.pool.SetSessionBridge(b.sessionID, pb)
}

func (b *downstreamBridge) isModernProtocol() bool {
	if b == nil {
		return false
	}
	b.mu.RLock()
	modern := b.protocolVersion >= modernProtocolVersion
	b.mu.RUnlock()
	return modern
}

func (b *downstreamBridge) isModernSession() bool {
	return b.isModernProtocol()
}

func upstreamUsesNativeMRTR(u *pool.Upstream) bool {
	return u != nil && u.ProtocolVersion() >= modernProtocolVersion && u.ClientMRTRDisabled()
}

func (b *downstreamBridge) seedInitialCapabilities(caps *mcp.ClientCapabilities, protocolVersion string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.caps = cloneClientCaps(caps)
	b.capsKnown = true
	b.passthroughFallback = false
	if protocolVersion != "" {
		b.protocolVersion = protocolVersion
	}
	b.mu.Unlock()

	b.syncPoolBridge()
}

func (b *downstreamBridge) enablePassthroughFallback() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed || b.capsKnown {
		b.mu.Unlock()
		return
	}
	b.passthroughFallback = true
	b.mu.Unlock()

	b.syncPoolBridge()
}

func (b *downstreamBridge) observeRequest(req mcp.Request) {
	if b == nil || isNilSchemaValue(req) {
		return
	}
	ss, _ := req.GetSession().(*mcp.ServerSession)
	proto, caps, hasMeta := extractRequestProtocolAndCaps(req, ss)

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	if ss != nil {
		b.session = ss
	}
	prevDisable := b.disabledClientMRTR
	if !b.protocolNegotiated && proto != "" {
		b.protocolVersion = proto
	}
	if hasMeta {
		b.caps = cloneClientCaps(caps)
		b.capsKnown = true
		b.passthroughFallback = false
	}
	needSync := (b.protocolVersion >= modernProtocolVersion) != prevDisable
	b.mu.Unlock()

	if needSync {
		b.syncPoolBridge()
	}
}

func (b *downstreamBridge) observeInitialize(req mcp.Request, res mcp.Result) {
	if b == nil {
		return
	}
	var (
		ss         *mcp.ServerSession
		caps       *mcp.ClientCapabilities
		proto      string
		negotiated bool
	)
	if !isNilSchemaValue(req) {
		ss, _ = req.GetSession().(*mcp.ServerSession)
		if mcp.HasParams(req) {
			if p, ok := req.GetParams().(*mcp.InitializeParams); ok && p != nil {
				caps = p.Capabilities
				proto = p.ProtocolVersion
			}
		}
	}
	if initRes, ok := res.(*mcp.InitializeResult); ok && initRes != nil && initRes.ProtocolVersion != "" {
		proto = initRes.ProtocolVersion
		negotiated = true
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	if ss != nil {
		b.session = ss
	}
	prevDisable := b.disabledClientMRTR
	if negotiated {
		b.protocolVersion = proto
		b.protocolNegotiated = true
	} else if !b.protocolNegotiated && proto != "" {
		if proto >= modernProtocolVersion {
			proto = pool.LegacyProtocolVersion
		}
		b.protocolVersion = proto
	}
	b.caps = cloneClientCaps(caps)
	b.capsKnown = true
	b.passthroughFallback = false
	needSync := (b.protocolVersion >= modernProtocolVersion) != prevDisable
	b.mu.Unlock()

	if needSync {
		b.syncPoolBridge()
	}
}

func (b *downstreamBridge) snapshotSessionAndCaps() (*mcp.ServerSession, *mcp.ClientCapabilities, string) {
	if b == nil {
		return nil, nil, ""
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, nil, ""
	}
	return b.session, cloneClientCaps(b.caps), b.protocolVersion
}

func (b *downstreamBridge) capabilitiesForServer(poolKey string) *mcp.ClientCapabilities {
	if b == nil || b.d == nil {
		return &mcp.ClientCapabilities{}
	}
	serverName := logicalServerName(poolKey)
	samplingDenied := b.d.configSnapshot().Policy.EffectiveSamplingAction(serverName) == config.PolicyDeny

	b.mu.RLock()
	capsKnown := b.capsKnown
	fallback := b.passthroughFallback
	caps := cloneClientCaps(b.caps)
	b.mu.RUnlock()

	if !capsKnown {
		if !fallback {
			return &mcp.ClientCapabilities{}
		}
		return fallbackPassthroughCaps(samplingDenied)
	}
	return filterClientCapsForServer(caps, samplingDenied)
}

func (b *downstreamBridge) enterServerCall(callCtx context.Context, poolKey string) func() {
	if b == nil || poolKey == "" || callCtx == nil {
		return func() {}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return func() {}
	}
	b.nextCallSeq++
	seq := b.nextCallSeq
	b.serverCalls[poolKey] = append(b.serverCalls[poolKey], activeCallEntry{seq: seq, ctx: callCtx})
	if b.protocolVersion >= modernProtocolVersion {
		b.lastModernCtx[poolKey] = context.WithoutCancel(callCtx)
	}
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		entries := b.serverCalls[poolKey]
		for i, e := range entries {
			if e.seq == seq {
				entries = append(entries[:i], entries[i+1:]...)
				break
			}
		}
		if len(entries) == 0 {
			delete(b.serverCalls, poolKey)
		} else {
			b.serverCalls[poolKey] = entries
		}
		b.mu.Unlock()
	}
}

func (b *downstreamBridge) downstreamCallContext(
	upstreamCtx context.Context,
	poolKey string,
) (context.Context, context.CancelFunc) {
	base := b.ctx
	b.mu.RLock()
	if entries := b.serverCalls[poolKey]; len(entries) == 1 && entries[0].ctx != nil {
		base = entries[0].ctx
	}
	b.mu.RUnlock()

	derived, cancel := context.WithCancel(base)
	var stopUp, stopBridge func() bool
	if upstreamCtx != nil {
		stopUp = context.AfterFunc(upstreamCtx, cancel)
	}
	if base != b.ctx {
		stopBridge = context.AfterFunc(b.ctx, cancel)
	}
	return derived, func() {
		if stopUp != nil {
			stopUp()
		}
		if stopBridge != nil {
			stopBridge()
		}
		cancel()
	}
}

func (b *downstreamBridge) deriveNotificationContext(base context.Context) (context.Context, context.CancelFunc) {
	derived, cancel := context.WithTimeout(base, notificationForwardTimeout)
	var stopBridge func() bool
	if base != b.ctx {
		stopBridge = context.AfterFunc(b.ctx, cancel)
	}
	return derived, func() {
		if stopBridge != nil {
			stopBridge()
		}
		cancel()
	}
}

func (b *downstreamBridge) notificationContext(poolKey string) (context.Context, context.CancelFunc, bool) {
	b.mu.RLock()
	var base context.Context
	usedCallCtx := false
	if entries := b.serverCalls[poolKey]; len(entries) == 1 && entries[0].ctx != nil {
		base = entries[0].ctx
		usedCallCtx = true
	} else if b.protocolVersion >= modernProtocolVersion && b.lastModernCtx[poolKey] != nil {
		base = b.lastModernCtx[poolKey]
	} else {
		base = b.ctx
	}
	b.mu.RUnlock()

	derived, cancel := b.deriveNotificationContext(base)
	return derived, cancel, usedCallCtx
}

func (b *downstreamBridge) notificationFallbackContext(poolKey string) (context.Context, context.CancelFunc) {
	base := b.ctx
	b.mu.RLock()
	if b.protocolVersion >= modernProtocolVersion && b.lastModernCtx[poolKey] != nil {
		base = b.lastModernCtx[poolKey]
	}
	b.mu.RUnlock()
	return b.deriveNotificationContext(base)
}

//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
func (b *downstreamBridge) handleUpstreamListRoots(ctx context.Context, poolKey string) (*mcp.ListRootsResult, error) {
	ss, caps, proto := b.snapshotSessionAndCaps()
	if !clientHasRoots(caps) {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeMethodNotFound,
			Message: "client does not support roots",
		}
	}
	if proto >= modernProtocolVersion {
		//nolint:staticcheck // SA1019: bridging MCP roots via MRTR during SEP-2577 deprecation window
		resp, err := b.mrtr.requestInput(ctx, poolKey, &mcp.ListRootsParams{})
		if err != nil {
			return nil, err
		}
		//nolint:staticcheck // SA1019: bridging MCP roots via MRTR during SEP-2577 deprecation window
		rootsRes, ok := resp.(*mcp.ListRootsResult)
		if !ok || rootsRes == nil {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeInternalError,
				Message: "unexpected roots response type",
			}
		}
		return rootsRes, nil
	}
	if ss == nil {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "downstream session unavailable",
		}
	}
	callCtx, cancel := b.downstreamCallContext(ctx, poolKey)
	defer cancel()
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
	return ss.ListRoots(callCtx, &mcp.ListRootsParams{})
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
func (b *downstreamBridge) evaluateSamplingPolicy(
	serverName string,
	params *mcp.CreateMessageWithToolsParams,
) (guard.SamplingDecision, error) {
	if b == nil || b.d == nil {
		reason := fmt.Sprintf("sampling from server %q denied: daemon unavailable", serverName)
		return guard.SamplingDecision{
			Allowed: false,
			Action:  guard.ActionDeny,
			Reason:  reason,
		}, &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: reason,
		}
	}
	action := guard.Action(b.d.configSnapshot().Policy.EffectiveSamplingAction(serverName))
	dec := guard.EvaluateSampling(serverName, action, params)
	if !dec.Allowed && dec.Action != guard.ActionAsk {
		return dec, &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: dec.Reason,
		}
	}
	return dec, nil
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
func (b *downstreamBridge) handleUpstreamCreateMessage(
	ctx context.Context,
	poolKey string,
	params *mcp.CreateMessageWithToolsParams,
) (*mcp.CreateMessageWithToolsResult, error) {
	serverName := logicalServerName(poolKey)
	dec, err := b.evaluateSamplingPolicy(serverName, params)
	if err != nil {
		return nil, err
	}

	ss, caps, proto := b.snapshotSessionAndCaps()
	if !supportsSamplingCaps(caps) {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeMethodNotFound,
			Message: "client does not support sampling",
		}
	}
	if params != nil && len(params.Tools) > 0 && !supportsSamplingToolsCaps(caps) {
		return nil, invalidParamsError("client does not support tool-enabled sampling")
	}

	if dec.Action == guard.ActionAsk {
		if err := b.confirmSamplingWithUser(ctx, poolKey, serverName, ss, caps, proto, params); err != nil {
			return nil, err
		}
		// Re-check live policy in case config reloaded to deny while awaiting confirmation.
		if _, err := b.evaluateSamplingPolicy(serverName, params); err != nil {
			return nil, err
		}
	}

	return b.forwardSamplingRequest(ctx, poolKey, ss, proto, cloneCreateMessageParams(params))
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
func (b *downstreamBridge) forwardSamplingRequest(
	ctx context.Context,
	poolKey string,
	ss *mcp.ServerSession,
	proto string,
	params *mcp.CreateMessageWithToolsParams,
) (*mcp.CreateMessageWithToolsResult, error) {
	if proto >= modernProtocolVersion {
		resp, err := b.mrtr.requestInput(ctx, poolKey, params)
		if err != nil {
			return nil, err
		}
		switch r := resp.(type) {
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		case *mcp.CreateMessageWithToolsResult:
			if r != nil {
				return r, nil
			}
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		case *mcp.CreateMessageResult:
			if r != nil {
				return createMessageResultToWithTools(r), nil
			}
		}
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "unexpected sampling response type",
		}
	}
	if ss == nil {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "downstream session unavailable",
		}
	}
	callCtx, cancel := b.downstreamCallContext(ctx, poolKey)
	defer cancel()
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
	return ss.CreateMessageWithTools(callCtx, params)
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
func (b *downstreamBridge) confirmSamplingWithUser(
	ctx context.Context,
	poolKey, serverName string,
	ss *mcp.ServerSession,
	caps *mcp.ClientCapabilities,
	proto string,
	params *mcp.CreateMessageWithToolsParams,
) error {
	if !supportsFormElicitationCaps(caps) {
		return &jsonrpc.Error{
			Code: jsonrpc.CodeInvalidRequest,
			Message: fmt.Sprintf(
				"sampling from server %q requires user confirmation via MCP form elicitation, which this client does not support",
				serverName,
			),
		}
	}
	confirmParams := guard.BuildSamplingConfirmElicitParams(serverName, params)

	var (
		elicitRes *mcp.ElicitResult
		err       error
	)
	if proto >= modernProtocolVersion {
		resp, reqErr := b.mrtr.requestInput(ctx, poolKey, confirmParams)
		if reqErr != nil {
			return fmt.Errorf("sampling confirmation failed: %w", reqErr)
		}
		var ok bool
		elicitRes, ok = resp.(*mcp.ElicitResult)
		if !ok {
			return &jsonrpc.Error{
				Code:    jsonrpc.CodeInvalidRequest,
				Message: fmt.Sprintf("sampling confirmation for server %q returned unexpected response type", serverName),
			}
		}
	} else {
		if ss == nil {
			return &jsonrpc.Error{
				Code:    jsonrpc.CodeInternalError,
				Message: "downstream session unavailable",
			}
		}
		callCtx, cancel := b.downstreamCallContext(ctx, poolKey)
		defer cancel()
		elicitRes, err = ss.Elicit(callCtx, confirmParams)
		if err != nil {
			return fmt.Errorf("sampling confirmation failed: %w", err)
		}
	}
	return validateSamplingConfirmResult(serverName, elicitRes)
}

func (b *downstreamBridge) handleUpstreamElicit(
	ctx context.Context,
	poolKey string,
	params *mcp.ElicitParams,
) (*mcp.ElicitResult, error) {
	serverName := logicalServerName(poolKey)
	ss, caps, proto := b.snapshotSessionAndCaps()
	sanitized, err := validateAndSanitizeElicitParams(serverName, params, caps)
	if err != nil {
		return nil, err
	}

	if proto >= modernProtocolVersion {
		resp, reqErr := b.mrtr.requestInput(ctx, poolKey, sanitized)
		if reqErr != nil {
			return nil, reqErr
		}
		elicitRes, ok := resp.(*mcp.ElicitResult)
		if !ok || elicitRes == nil {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeInternalError,
				Message: "unexpected elicitation response type",
			}
		}
		return elicitRes, nil
	}
	if ss == nil {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "downstream session unavailable",
		}
	}
	callCtx, cancel := b.downstreamCallContext(ctx, poolKey)
	defer cancel()
	return ss.Elicit(callCtx, sanitized)
}

func (b *downstreamBridge) handleUpstreamElicitationComplete(poolKey string, params *mcp.ElicitationCompleteParams) {
	if b == nil || params == nil || params.ElicitationID == "" {
		return
	}
	ss, _, _ := b.snapshotSessionAndCaps()
	if ss == nil {
		return
	}
	cp := *params
	cp.Meta = maps.Clone(params.Meta)

	notifyCtx, cancel, usedCallCtx := b.notificationContext(poolKey)
	err := ss.NotifyElicitationComplete(notifyCtx, &cp)
	cancel()
	if err != nil && usedCallCtx && b.ctx.Err() == nil {
		fallbackCtx, fbCancel := context.WithTimeout(b.ctx, notificationForwardTimeout)
		err = ss.NotifyElicitationComplete(fallbackCtx, &cp)
		fbCancel()
	}
	if err != nil && b.ctx.Err() == nil && b.d != nil && b.d.logger != nil {
		b.d.logger.Debug("failed to forward notifications/elicitation/complete downstream",
			"func", "daemon.downstreamBridge.handleUpstreamElicitationComplete",
			"session_id", b.sessionID,
			"server", logicalServerName(poolKey),
			"error", err,
		)
	}
}

//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window
func (b *downstreamBridge) handleUpstreamLoggingMessage(poolKey string, params *mcp.LoggingMessageParams) {
	if b == nil || params == nil {
		return
	}
	ss, _, _ := b.snapshotSessionAndCaps()
	if ss == nil {
		return
	}
	serverName := logicalServerName(poolKey)
	loggerName := serverName
	if params.Logger != "" {
		loggerName = serverName + "/" + params.Logger
	}
	//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window
	cp := &mcp.LoggingMessageParams{
		Meta:   maps.Clone(params.Meta),
		Level:  params.Level,
		Logger: loggerName,
		Data:   params.Data,
	}

	notifyCtx, cancel, usedCallCtx := b.notificationContext(poolKey)
	//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window
	err := ss.Log(notifyCtx, cp)
	cancel()
	if err != nil && usedCallCtx && b.ctx.Err() == nil {
		// Preserve lastModernCtx on 2026-07-28 retries so go-sdk's logLevel context value survives.
		fallbackCtx, fbCancel := b.notificationFallbackContext(poolKey)
		//nolint:staticcheck // SA1019: bridging MCP logging during SEP-2577 deprecation window
		err = ss.Log(fallbackCtx, cp)
		fbCancel()
	}
	if err != nil && b.ctx.Err() == nil && b.d != nil && b.d.logger != nil {
		b.d.logger.Debug("failed to forward upstream notifications/message downstream",
			"func", "daemon.downstreamBridge.handleUpstreamLoggingMessage",
			"session_id", b.sessionID,
			"server", serverName,
			"error", err,
		)
	}
}
