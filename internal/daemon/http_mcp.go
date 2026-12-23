package daemon

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	httpMCPPath           = "/mcp"
	httpBearerTokenBytes  = 32
	httpMCPProbeVersion   = "2026-07-28"
	httpMCPDiscoverMethod = "server/discover"
	//nolint:gosec // G101: static RFC 6750 WWW-Authenticate challenge header, not a credential
	httpWWWAuthenticateVal = `Bearer realm="mcp-hub"`
)

type httpSessionSlotKey struct{}

type httpSessionSlot struct {
	sessionID string
	mcpServer *mcp.Server
	// answered is set once part of the response was written while the client
	// was still connected.
	answered atomic.Bool
}

// answerWriter records in a session slot that the client was sent a response.
type answerWriter struct {
	http.ResponseWriter
	ctx  context.Context
	slot *httpSessionSlot
}

func (w answerWriter) Write(p []byte) (int, error) {
	connected := w.ctx.Err() == nil
	n, err := w.ResponseWriter.Write(p)
	if connected && err == nil {
		w.slot.answered.Store(true)
	}
	return n, err
}

// Unwrap lets http.ResponseController reach the writer's Flush.
func (w answerWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// HTTPListenAddr returns the bound loopback TCP address (host:port) when the
// Streamable HTTP /mcp listener is active, or "" when disabled.
func (d *Daemon) HTTPListenAddr() string {
	d.httpMu.RLock()
	defer d.httpMu.RUnlock()
	return d.boundHTTPAddr
}

func (d *Daemon) httpListenerSnapshot() (addr, tokenPath string) {
	d.httpMu.RLock()
	defer d.httpMu.RUnlock()
	return d.boundHTTPAddr, d.httpTokenPath
}

func (d *Daemon) httpTokenAndHandler() ([]byte, *mcp.StreamableHTTPHandler) {
	d.httpMu.RLock()
	defer d.httpMu.RUnlock()
	return d.httpToken, d.streamableHandler
}

func (d *Daemon) setLoopbackHTTPState(
	boundAddr, tokenPath string,
	token []byte,
	handler *mcp.StreamableHTTPHandler,
) {
	d.httpMu.Lock()
	d.boundHTTPAddr = boundAddr
	d.httpTokenPath = tokenPath
	d.httpToken = token
	d.streamableHandler = handler
	d.httpMu.Unlock()
}

func (d *Daemon) cleanupHTTPToken() {
	d.httpMu.Lock()
	tokenPath := d.httpTokenPath
	d.boundHTTPAddr = ""
	d.httpTokenPath = ""
	d.httpToken = nil
	d.streamableHandler = nil
	d.httpMu.Unlock()

	if err := removeHTTPToken(tokenPath); err != nil {
		d.logger.Warn("failed to remove http token file on shutdown",
			"func", "daemon.cleanupHTTPToken",
			"http_token_path", tokenPath,
			"error", err,
		)
	}
}

func resolveEffectiveListenAddr(opts Options, cfg *config.Config) string {
	trimmedOpt := strings.TrimSpace(opts.ListenAddr)
	if opts.ListenAddrOverride || trimmedOpt != "" {
		return trimmedOpt
	}
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.Daemon.Listen)
}

func (d *Daemon) prepareLoopbackHTTP(ctx context.Context) (net.Listener, *http.Server, error) {
	tokenPath := config.HTTPTokenPath(d.runtimeDir)
	// Remove any stale token from a prior crashed daemon before attempting bind
	// (AcquireDaemonLock already guarantees exclusive runtimeDir ownership).
	if err := removeHTTPToken(tokenPath); err != nil {
		d.logger.Warn("failed to remove stale http token file",
			"func", "daemon.prepareLoopbackHTTP",
			"http_token_path", tokenPath,
			"error", err,
		)
	}
	if d.listenAddr == "" {
		return nil, nil, nil
	}

	tcpLn, err := listenLoopbackTCP(ctx, d.listenAddr)
	if err != nil {
		return nil, nil, err
	}

	token, err := generateAndWriteHTTPToken(tokenPath)
	if err != nil {
		_ = tcpLn.Close()
		return nil, nil, err
	}

	d.setLoopbackHTTPState(tcpLn.Addr().String(), tokenPath, token, d.newStreamableHTTPHandler())
	return tcpLn, d.newLoopbackHTTPServer(), nil
}

func listenLoopbackTCP(ctx context.Context, addr string) (net.Listener, error) {
	if _, _, err := netutil.ValidateLoopbackListenAddr(addr); err != nil {
		return nil, fmt.Errorf("validate loopback listen address: %w", err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen loopback tcp %q: %w", addr, err)
	}
	if err := verifyLoopbackTCPAddr(ln.Addr()); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

func verifyLoopbackTCPAddr(addr net.Addr) error {
	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok || tcpAddr == nil || tcpAddr.IP == nil || !tcpAddr.IP.IsLoopback() {
		return fmt.Errorf("refusing non-loopback bound tcp address %v", addr)
	}
	return nil
}

func generateAndWriteHTTPToken(tokenPath string) ([]byte, error) {
	var raw [httpBearerTokenBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("generate http bearer token: %w", err)
	}
	token := make([]byte, hex.EncodedLen(len(raw)))
	hex.Encode(token, raw[:])

	fileData := make([]byte, len(token)+1)
	copy(fileData, token)
	fileData[len(token)] = '\n'
	if err := atomicfile.WriteFile(tokenPath, fileData, slog.Default()); err != nil {
		return nil, fmt.Errorf("write http bearer token: %w", err)
	}
	return token, nil
}

func removeHTTPToken(tokenPath string) error {
	if tokenPath == "" {
		return nil
	}
	if err := os.Remove(tokenPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove http token %q: %w", tokenPath, err)
	}
	return nil
}

func (d *Daemon) newStreamableHTTPHandler() *mcp.StreamableHTTPHandler {
	opts := &mcp.StreamableHTTPOptions{
		Logger: d.logger,
	}
	if d.httpSessionTimeout > 0 {
		opts.SessionTimeout = d.httpSessionTimeout
	}
	return mcp.NewStreamableHTTPHandler(d.streamableServerForRequest, opts)
}

func (d *Daemon) newLoopbackHTTPServer() *http.Server {
	srv := &http.Server{
		Handler:           d.newLoopbackHTTPHandler(),
		BaseContext:       func(net.Listener) context.Context { return d.sessionCtx },
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}
	attachNewConnShutdownHook(srv)
	return srv
}

func (d *Daemon) newLoopbackHTTPHandler() http.Handler {
	return http.HandlerFunc(d.handleLoopbackMCP)
}

func (d *Daemon) handleLoopbackMCP(w http.ResponseWriter, r *http.Request) {
	token, handler := d.httpTokenAndHandler()
	if !validateLoopbackSecurity(w, r, token) {
		return
	}
	if r.URL.Path != httpMCPPath {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	if d.isShuttingDown() {
		writeError(w, http.StatusServiceUnavailable, "daemon is shutting down")
		return
	}

	mode, _ := extractLoopbackMCPParams(r)
	if mode != ModeMeta && mode != ModePassthrough {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("unsupported mode %q (supported: %q, %q)", mode, ModeMeta, ModePassthrough))
		return
	}
	if handler == nil {
		writeError(w, http.StatusServiceUnavailable, "loopback HTTP MCP handler unavailable")
		return
	}

	slot := &httpSessionSlot{}
	// Defer finalization so recovered panics inside StreamableHTTPHandler cannot
	// leak session-scoped upstreams or leave an untracked ServerSession behind.
	defer d.finalizeHTTPSession(r.Context(), slot)
	req := r.WithContext(context.WithValue(r.Context(), httpSessionSlotKey{}, slot))
	handler.ServeHTTP(answerWriter{ResponseWriter: w, ctx: r.Context(), slot: slot}, req)
}

func validateLoopbackSecurity(w http.ResponseWriter, r *http.Request, expectedToken []byte) bool {
	if err := netutil.ValidateLoopbackHostHeader(r.Host); err != nil {
		writeError(w, http.StatusForbidden, "forbidden: non-loopback Host header")
		return false
	}

	origins := r.Header.Values("Origin")
	if len(origins) > 1 {
		writeError(w, http.StatusForbidden, "forbidden: multiple Origin headers")
		return false
	}
	if len(origins) == 1 {
		if err := netutil.ValidateLoopbackOriginHeader(origins[0]); err != nil {
			writeError(w, http.StatusForbidden, "forbidden: non-loopback Origin header")
			return false
		}
	}

	if !validateBearerAuth(r, expectedToken) {
		w.Header().Set("WWW-Authenticate", httpWWWAuthenticateVal)
		writeError(w, http.StatusUnauthorized, "unauthorized: valid Bearer token required")
		return false
	}
	return true
}

func validateBearerAuth(r *http.Request, expectedToken []byte) bool {
	if len(expectedToken) == 0 {
		return false
	}
	authHeaders := r.Header.Values("Authorization")
	if len(authHeaders) != 1 {
		return false
	}
	scheme, rawToken, ok := strings.Cut(authHeaders[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(rawToken), expectedToken) == 1
}

func extractLoopbackMCPParams(r *http.Request) (string, passthroughParams) {
	mode := queryOrHeader(r, "mode", HeaderMode)
	if mode == "" {
		mode = ModeMeta
	}
	return mode, passthroughParams{
		profile: queryOrHeader(r, "profile", HeaderProfile),
		cwd:     queryOrHeader(r, "cwd", HeaderCwd),
	}
}

func queryOrHeader(r *http.Request, queryKey, headerKey string) string {
	if v := strings.TrimSpace(r.URL.Query().Get(queryKey)); v != "" {
		return v
	}
	return strings.TrimSpace(r.Header.Get(headerKey))
}

func isDiscoverProbeRequest(req *http.Request) bool {
	return peekInitialHTTPMCPRequest(req).isDiscoverProbe
}

func (d *Daemon) streamableServerForRequest(req *http.Request) *mcp.Server {
	sessionID := "http-" + rand.Text()
	slot, _ := req.Context().Value(httpSessionSlotKey{}).(*httpSessionSlot)
	if slot != nil {
		// Record sessionID before acquiring upstreams so a panic during acquisition
		// or server construction still releases session-scoped upstreams in defer.
		slot.sessionID = sessionID
	}

	mode, params := extractLoopbackMCPParams(req)
	getSessionID := func() string { return sessionID }
	peek := peekInitialHTTPMCPRequest(req)
	isProbe := peek.isDiscoverProbe

	if !isProbe && (mode == ModeMeta || mode == ModePassthrough) {
		bridge := d.bridges.ensure(sessionID)
		if peek.hasInit {
			bridge.seedInitialCapabilities(peek.caps, peek.protocolVersion)
		} else if mode == ModePassthrough {
			bridge.enablePassthroughFallback()
		}
	}

	var mcpServer *mcp.Server
	switch mode {
	case ModeMeta:
		mcpServer = d.buildMetaMCPServer(sessionID, params, getSessionID)
		if !isProbe {
			d.logger.Info("starting loopback HTTP meta MCP session",
				"func", "daemon.streamableServerForRequest",
				"session_id", sessionID,
				"profile", params.profile,
			)
		}
	case ModePassthrough:
		if isProbe {
			// Skip eager upstream spawning during go-sdk's 2026-07-28 server/discover probe.
			mcpServer = d.buildProbeMCPServer(sessionID)
			break
		}
		view := d.resolveEffectiveView(params.cwd)
		upstreams := d.acquireSessionUpstreams(req.Context(), sessionID, view, params)
		if req.Context().Err() != nil {
			d.releaseSessionUpstreams(sessionID)
			if slot != nil {
				slot.sessionID = ""
			}
			return nil
		}
		var toolCount int
		mcpServer, toolCount = d.buildPassthroughMCPServerForSession(sessionID, params, upstreams, getSessionID)
		d.logger.Info("starting loopback HTTP passthrough MCP session",
			"func", "daemon.streamableServerForRequest",
			"session_id", sessionID,
			"profile", params.profile,
			"upstreams", len(upstreams),
			"tools", toolCount,
		)
	default:
		return nil
	}

	if req.Context().Err() != nil {
		d.releaseSessionUpstreams(sessionID)
		if slot != nil {
			slot.sessionID = ""
		}
		return nil
	}
	if slot != nil {
		slot.mcpServer = mcpServer
	}
	return mcpServer
}

func (d *Daemon) buildProbeMCPServer(sessionID string) *mcp.Server {
	return mcp.NewServer(
		&mcp.Implementation{Name: "mcp-hub", Version: d.version},
		&mcp.ServerOptions{
			Logger:       d.logger,
			GetSessionID: func() string { return sessionID },
			Capabilities: bridgeServerCapabilities(&mcp.ToolCapabilities{}),
		},
	)
}

func (d *Daemon) finalizeHTTPSession(reqCtx context.Context, slot *httpSessionSlot) {
	if slot == nil {
		return
	}
	if slot.mcpServer == nil {
		if slot.sessionID != "" {
			d.releaseSessionUpstreams(slot.sessionID)
		}
		return
	}

	var bound *mcp.ServerSession
	for ss := range slot.mcpServer.Sessions() {
		bound = ss
		break
	}
	if bound == nil {
		if slot.sessionID != "" {
			d.releaseSessionUpstreams(slot.sessionID)
		}
		return
	}

	// A client that disconnected before the initialize response was written
	// never learned Mcp-Session-Id: close the session instead of registering an
	// orphan. A disconnect after the write is normal, since the client already
	// has the ID and may drop the connection before this handler returns.
	abandoned := reqCtx != nil && reqCtx.Err() != nil && !slot.answered.Load()
	if abandoned || !d.registerHTTPSession(slot.sessionID, bound) {
		_ = bound.Close()
		d.releaseSessionUpstreams(slot.sessionID)
		return
	}

	go func(sid string, ss *mcp.ServerSession) {
		defer d.sessionWG.Done()
		_ = ss.Wait()
		d.unregisterHTTPSession(sid, ss)
		d.releaseSessionUpstreams(sid)
	}(slot.sessionID, bound)
}

func (d *Daemon) registerHTTPSession(sessionID string, ss *mcp.ServerSession) bool {
	if sessionID == "" || ss == nil {
		return false
	}
	d.sessionsMu.Lock()
	defer d.sessionsMu.Unlock()
	if d.shuttingDown {
		return false
	}
	if d.activeHTTPSessions == nil {
		d.activeHTTPSessions = make(map[string]*mcp.ServerSession)
	}
	d.activeHTTPSessions[sessionID] = ss
	d.sessionWG.Add(1)
	return true
}

func (d *Daemon) unregisterHTTPSession(sessionID string, ss *mcp.ServerSession) {
	d.sessionsMu.Lock()
	if cur, ok := d.activeHTTPSessions[sessionID]; ok && cur == ss {
		delete(d.activeHTTPSessions, sessionID)
	}
	d.sessionsMu.Unlock()
}

func (d *Daemon) takeActiveHTTPSessionsLocked() []*mcp.ServerSession {
	if len(d.activeHTTPSessions) == 0 {
		return nil
	}
	sessions := make([]*mcp.ServerSession, 0, len(d.activeHTTPSessions))
	for _, ss := range d.activeHTTPSessions {
		sessions = append(sessions, ss)
	}
	d.activeHTTPSessions = nil
	return sessions
}

func (d *Daemon) closeActiveHTTPSessions() {
	d.closeActiveHTTPSessionsWithTimeout(shutdownTimeout)
}

func (d *Daemon) closeActiveHTTPSessionsWithTimeout(timeout time.Duration) {
	d.sessionsMu.Lock()
	d.shuttingDown = true
	sessions := d.takeActiveHTTPSessionsLocked()
	d.sessionsMu.Unlock()

	closeHTTPSessionsConcurrently(sessions, timeout, d.logger)
}

func closeHTTPSessionsConcurrently(sessions []*mcp.ServerSession, timeout time.Duration, logger *slog.Logger) bool {
	if len(sessions) == 0 {
		return true
	}
	var wg sync.WaitGroup
	for _, ss := range sessions {
		wg.Add(1)
		go func(s *mcp.ServerSession) {
			defer wg.Done()
			_ = s.Close()
		}(ss)
	}
	if waitGroupWithTimeout(&wg, timeout) {
		return true
	}
	if logger != nil {
		logger.Warn("timed out waiting for active HTTP MCP sessions to close",
			"func", "daemon.closeHTTPSessionsConcurrently",
			"session_count", len(sessions),
			"timeout", timeout,
		)
	}
	return false
}
