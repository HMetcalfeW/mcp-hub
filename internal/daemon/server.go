package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 30 * time.Second
	shutdownTimeout   = 5 * time.Second
)

// Options configures a Daemon instance.
type Options struct {
	RuntimeDir string
	ConfigPath string
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

// Daemon serves the local mcp-hub HTTP/1.1 Unix socket API and proxies upgraded
// /v1/mcp sessions to upstream stdio MCP servers managed by an internal pool.
type Daemon struct {
	runtimeDir string
	configPath string
	version    string
	logger     *slog.Logger
	pool       *pool.Pool

	startedAt time.Time

	readyOnce sync.Once
	ready     chan struct{}

	reloadMu sync.Mutex

	cfgMu sync.RWMutex
	cfg   *config.Config

	errMu        sync.RWMutex
	serverErrors map[string]string

	sessionCtx    context.Context
	sessionCancel context.CancelFunc
	sessionSeq    atomic.Uint64

	sessionsMu   sync.Mutex
	shuttingDown bool
	activeConns  map[net.Conn]struct{}
	sessionWG    sync.WaitGroup
}

// New validates options, loads the initial configuration, and constructs a Daemon.
func New(opts Options) (*Daemon, error) {
	runtimeDir := opts.RuntimeDir
	if strings.TrimSpace(runtimeDir) == "" {
		var err error
		runtimeDir, err = config.RuntimeDir()
		if err != nil {
			return nil, fmt.Errorf("resolve runtime dir: %w", err)
		}
	}
	configPath := opts.ConfigPath
	if strings.TrimSpace(configPath) == "" {
		var err error
		configPath, err = config.ConfigPath()
		if err != nil {
			return nil, fmt.Errorf("resolve config path: %w", err)
		}
	}
	version := opts.Version
	if version == "" {
		version = "dev"
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load initial config: %w", err)
	}

	poolOpts := opts.PoolOpts
	if poolOpts.Logger == nil {
		poolOpts.Logger = logger
	}
	if poolOpts.ClientInfo == nil {
		poolOpts.ClientInfo = &mcp.Implementation{Name: "mcp-hub", Version: version}
	}

	sessionCtx, sessionCancel := context.WithCancel(context.Background())

	return &Daemon{
		runtimeDir:    runtimeDir,
		configPath:    configPath,
		version:       version,
		logger:        logger,
		pool:          pool.New(poolOpts),
		startedAt:     time.Now(),
		ready:         make(chan struct{}),
		cfg:           cfg,
		serverErrors:  make(map[string]string),
		sessionCtx:    sessionCtx,
		sessionCancel: sessionCancel,
		activeConns:   make(map[net.Conn]struct{}),
	}, nil
}

// Ready returns a channel that is closed once api.sock is bound and accepting connections.
func (d *Daemon) Ready() <-chan struct{} {
	return d.ready
}

func (d *Daemon) markReady() {
	d.readyOnce.Do(func() {
		close(d.ready)
	})
}

// Run acquires hubd.lock, binds api.sock (0600), serves the HTTP/1.1 API until
// ctx is canceled, and performs graceful shutdown of active sessions and upstreams.
func (d *Daemon) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		d.abortStartup()
		return err
	}

	lock, err := AcquireDaemonLock(d.runtimeDir)
	if err != nil {
		d.abortStartup()
		return err
	}
	defer d.releaseLock(lock)

	sockPath := config.SocketPath(d.runtimeDir)
	ln, err := listenUnixSocket(ctx, sockPath)
	if err != nil {
		d.abortStartup()
		return err
	}

	d.startedAt = time.Now()
	httpServer := d.newHTTPServer()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- httpServer.Serve(ln)
	}()

	d.markReady()
	d.logger.Info("daemon listening",
		"func", "daemon.Daemon.Run",
		"socket", sockPath,
		"version", d.version,
		"pid", os.Getpid(),
	)

	return d.waitForShutdown(ctx, httpServer, serveErrCh, sockPath)
}

func (d *Daemon) abortStartup() {
	d.sessionCancel()
	_ = d.pool.Close(context.Background())
}

func (d *Daemon) releaseLock(lock *Lock) {
	if err := lock.Release(); err != nil {
		d.logger.Warn("failed to release daemon lock",
			"func", "daemon.Daemon.Run",
			"error", err,
		)
	}
}

func (d *Daemon) waitForShutdown(
	ctx context.Context,
	httpServer *http.Server,
	serveErrCh <-chan error,
	sockPath string,
) error {
	select {
	case <-ctx.Done():
		d.logger.Info("daemon shutting down",
			"func", "daemon.Daemon.Run",
			"reason", ctx.Err(),
		)
		return d.shutdown(httpServer, serveErrCh, sockPath)
	case serveErr := <-serveErrCh:
		var runErr error
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve unix socket: %w", serveErr)
		}
		if err := d.shutdownResources(sockPath); err != nil && runErr == nil {
			runErr = err
		}
		return runErr
	}
}

func listenUnixSocket(ctx context.Context, sockPath string) (net.Listener, error) {
	if err := removeStaleSocket(sockPath); err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("listen unix socket %q: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		_ = removeStaleSocket(sockPath)
		return nil, fmt.Errorf("chmod unix socket %q: %w", sockPath, err)
	}
	return ln, nil
}

func (d *Daemon) newHTTPServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", d.handleHealth)
	mux.HandleFunc("/v1/servers", d.handleServers)
	mux.HandleFunc("/v1/reload", d.handleReload)
	mux.HandleFunc("/v1/mcp", d.handleMCP)

	return &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}
}

func (d *Daemon) shutdown(httpServer *http.Server, serveErrCh <-chan error, sockPath string) error {
	d.sessionCancel()

	httpCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := httpServer.Shutdown(httpCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		d.logger.Warn("http server shutdown returned error",
			"func", "daemon.Daemon.shutdown",
			"error", err,
		)
		_ = httpServer.Close()
	}

	if err := <-serveErrCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		d.logger.Warn("http server exited with error",
			"func", "daemon.Daemon.shutdown",
			"error", err,
		)
	}

	return d.shutdownResources(sockPath)
}

func (d *Daemon) shutdownResources(sockPath string) error {
	d.sessionCancel()
	d.closeActiveConns()
	d.sessionWG.Wait()

	poolCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := d.pool.Close(poolCtx); err != nil {
		d.logger.Warn("pool close returned error",
			"func", "daemon.Daemon.shutdownResources",
			"error", err,
		)
	}

	if err := removeStaleSocket(sockPath); err != nil {
		d.logger.Warn("failed to remove unix socket on shutdown",
			"func", "daemon.Daemon.shutdownResources",
			"socket", sockPath,
			"error", err,
		)
	}
	return nil
}

func (d *Daemon) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	uptime := int64(time.Since(d.startedAt).Seconds())
	if uptime < 0 {
		uptime = 0
	}
	writeJSON(w, http.StatusOK, HealthResponse{
		Status:        "ok",
		Version:       d.version,
		PID:           os.Getpid(),
		UptimeSeconds: uptime,
	})
}

func (d *Daemon) handleServers(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}

	profile := strings.TrimSpace(r.URL.Query().Get("profile"))
	cfg := d.configSnapshot()
	byName := aggregatePoolStatuses(d.pool.Status())
	lastErrors := d.serverErrorsSnapshot()

	names := cfg.SortedServerNames()
	servers := make([]ServerStatus, 0, len(names))
	for _, name := range names {
		srvCfg := cfg.Servers[name]
		if profile != "" && !srvCfg.MatchesProfile(profile) {
			continue
		}
		servers = append(servers, buildServerStatus(name, srvCfg, byName[name], lastErrors[name]))
	}
	writeJSON(w, http.StatusOK, ServersResponse{Servers: servers})
}

func (d *Daemon) handleReload(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}

	d.reloadMu.Lock()
	defer d.reloadMu.Unlock()

	newCfg, err := config.Load(d.configPath)
	if err != nil {
		d.logger.Warn("config reload rejected invalid config",
			"func", "daemon.handleReload",
			"config_path", d.configPath,
			"error", err,
		)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Swap active config before evicting so concurrent /v1/mcp sessions cannot
	// snapshot oldCfg and respawn stale shared upstreams during eviction.
	d.cfgMu.Lock()
	oldCfg := d.cfg
	d.cfg = newCfg
	d.cfgMu.Unlock()
	d.pruneServerErrors(oldCfg, newCfg)

	evicted := changedSharedServers(oldCfg, newCfg)
	d.evictSharedServers(evicted)

	d.logger.Info("reloaded daemon configuration",
		"func", "daemon.handleReload",
		"servers", len(newCfg.Servers),
		"evicted_shared", evicted,
	)
	writeJSON(w, http.StatusOK, ReloadResponse{
		Status:        "ok",
		ServerCount:   len(newCfg.Servers),
		EvictedShared: evicted,
	})
}

func (d *Daemon) evictSharedServers(names []string) {
	if len(names) == 0 {
		return
	}
	// Use a daemon-owned timeout context so a short HTTP caller timeout cannot
	// cancel eviction mid-loop and leave stale shared upstreams running.
	evictCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	for _, name := range names {
		if err := d.pool.EvictShared(evictCtx, name); err != nil {
			d.logger.Warn("failed to evict changed shared upstream during reload",
				"func", "daemon.evictSharedServers",
				"server", name,
				"error", err,
			)
		}
	}
}

func (d *Daemon) handleMCP(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if !d.validateMCPUpgrade(w, r) {
		return
	}
	if d.isShuttingDown() {
		writeError(w, http.StatusServiceUnavailable, "daemon is shutting down")
		return
	}

	params := passthroughParams{
		profile: strings.TrimSpace(r.Header.Get(HeaderProfile)),
		cwd:     strings.TrimSpace(r.Header.Get(HeaderCwd)),
	}

	conn, brw, ok := d.hijackAndUpgrade(w)
	if !ok {
		return
	}
	if !d.registerSession(conn) {
		_ = conn.Close()
		return
	}
	defer d.unregisterSession(conn)

	d.runPassthroughSession(d.sessionCtx, conn, brw.Reader, params)
}

func (d *Daemon) validateMCPUpgrade(w http.ResponseWriter, r *http.Request) bool {
	if !headerContainsToken(r.Header, "Connection", "upgrade") ||
		!strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), UpgradeProtocol) {
		w.Header().Set("Upgrade", UpgradeProtocol)
		writeError(w, http.StatusUpgradeRequired, "Connection: Upgrade and Upgrade: "+UpgradeProtocol+" headers are required")
		return false
	}

	mode := strings.TrimSpace(r.Header.Get(HeaderMode))
	if mode == "" {
		mode = ModePassthrough
	}
	if mode != ModePassthrough {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("unsupported mode %q (supported: %q)", mode, ModePassthrough))
		return false
	}

	clientVersion := strings.TrimSpace(r.Header.Get(HeaderVersion))
	if versionsMismatch(d.version, clientVersion) {
		err := &VersionMismatchError{
			DaemonVersion: d.version,
			ClientVersion: clientVersion,
			DaemonPID:     os.Getpid(),
		}
		writeError(w, http.StatusConflict, err.Error())
		return false
	}
	return true
}

func (d *Daemon) hijackAndUpgrade(w http.ResponseWriter) (net.Conn, *bufio.ReadWriter, bool) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		writeError(w, http.StatusInternalServerError, "connection hijacking is not supported")
		return nil, nil, false
	}

	conn, brw, err := hj.Hijack()
	if err != nil {
		d.logger.Warn("failed to hijack /v1/mcp connection",
			"func", "daemon.handleMCP",
			"error", err,
		)
		return nil, nil, false
	}

	// Clear any server header deadline so long-lived MCP sessions never time out.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, nil, false
	}

	const upgradeResponse = "HTTP/1.1 101 Switching Protocols\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: " + UpgradeProtocol + "\r\n\r\n"
	if _, err := brw.WriteString(upgradeResponse); err != nil {
		_ = conn.Close()
		return nil, nil, false
	}
	if err := brw.Flush(); err != nil {
		_ = conn.Close()
		return nil, nil, false
	}
	return conn, brw, true
}

type aggregatedPoolStatus struct {
	present   bool
	state     string
	toolCount int
	inflight  int
	lastError string
}

func aggregatePoolStatuses(statuses []pool.UpstreamStatus) map[string]aggregatedPoolStatus {
	byName := make(map[string]aggregatedPoolStatus, len(statuses))
	for _, st := range statuses {
		cur := byName[st.Name]
		cur.present = true
		cur.inflight += st.Inflight
		if st.ToolCount > cur.toolCount {
			cur.toolCount = st.ToolCount
		}
		switch {
		case st.State == pool.StateRunning || cur.state == pool.StateRunning:
			cur.state = pool.StateRunning
		case st.State == pool.StateError || cur.state == pool.StateError:
			cur.state = pool.StateError
		default:
			cur.state = st.State
		}
		if st.LastError != "" && cur.state != pool.StateRunning {
			cur.lastError = st.LastError
		}
		byName[st.Name] = cur
	}
	return byName
}

func buildServerStatus(
	name string,
	srvCfg config.ServerConfig,
	poolSt aggregatedPoolStatus,
	acquireErr string,
) ServerStatus {
	st := ServerStatus{
		Name:        name,
		Transport:   srvCfg.Transport,
		Scope:       srvCfg.Scope,
		Profiles:    slices.Clone(srvCfg.Profiles),
		Tags:        slices.Clone(srvCfg.Tags),
		MaxInflight: srvCfg.MaxInflight,
		State:       stateIdle,
	}

	if poolSt.present {
		st.State = poolSt.state
		st.ToolCount = poolSt.toolCount
		st.Inflight = poolSt.inflight
		st.LastError = poolSt.lastError
		if st.State == pool.StateError && st.LastError == "" {
			st.LastError = acquireErr
		}
		return st
	}
	if acquireErr != "" {
		st.State = pool.StateError
		st.LastError = acquireErr
	}
	return st
}

func changedSharedServers(oldCfg, newCfg *config.Config) []string {
	if oldCfg == nil {
		return nil
	}
	var evicted []string
	for name, oldSrv := range oldCfg.Servers {
		if oldSrv.Scope != config.ScopeShared {
			continue
		}
		newSrv, exists := newCfg.Servers[name]
		if !exists || newSrv.Scope != config.ScopeShared {
			evicted = append(evicted, name)
			continue
		}
		if !serverConfigToSpec(name, oldSrv).Equal(serverConfigToSpec(name, newSrv)) {
			evicted = append(evicted, name)
		}
	}
	slices.Sort(evicted)
	return evicted
}

func (d *Daemon) configSnapshot() *config.Config {
	d.cfgMu.RLock()
	defer d.cfgMu.RUnlock()
	return d.cfg
}

func (d *Daemon) setServerError(serverName, msg string) {
	d.errMu.Lock()
	d.serverErrors[serverName] = msg
	d.errMu.Unlock()
}

func (d *Daemon) clearServerError(serverName string) {
	d.errMu.Lock()
	delete(d.serverErrors, serverName)
	d.errMu.Unlock()
}

func (d *Daemon) pruneServerErrors(oldCfg, newCfg *config.Config) {
	d.errMu.Lock()
	defer d.errMu.Unlock()
	for name := range d.serverErrors {
		newSrv, exists := newCfg.Servers[name]
		if !exists {
			delete(d.serverErrors, name)
			continue
		}
		if oldSrv, hadOld := oldCfg.Servers[name]; hadOld {
			if !serverConfigToSpec(name, oldSrv).Equal(serverConfigToSpec(name, newSrv)) {
				delete(d.serverErrors, name)
			}
		}
	}
}

func (d *Daemon) serverErrorsSnapshot() map[string]string {
	d.errMu.RLock()
	defer d.errMu.RUnlock()
	out := make(map[string]string, len(d.serverErrors))
	for k, v := range d.serverErrors {
		out[k] = v
	}
	return out
}

func (d *Daemon) isShuttingDown() bool {
	d.sessionsMu.Lock()
	defer d.sessionsMu.Unlock()
	return d.shuttingDown
}

func (d *Daemon) registerSession(conn net.Conn) bool {
	d.sessionsMu.Lock()
	defer d.sessionsMu.Unlock()
	if d.shuttingDown {
		return false
	}
	d.activeConns[conn] = struct{}{}
	d.sessionWG.Add(1)
	return true
}

func (d *Daemon) unregisterSession(conn net.Conn) {
	d.sessionsMu.Lock()
	delete(d.activeConns, conn)
	d.sessionsMu.Unlock()
	d.sessionWG.Done()
}

func (d *Daemon) closeActiveConns() {
	d.sessionsMu.Lock()
	d.shuttingDown = true
	conns := make([]net.Conn, 0, len(d.activeConns))
	for conn := range d.activeConns {
		conns = append(conns, conn)
	}
	d.sessionsMu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

func requireMethod(w http.ResponseWriter, r *http.Request, allowed string) bool {
	if r.Method == allowed {
		return true
	}
	w.Header().Set("Allow", allowed)
	writeError(w, http.StatusMethodNotAllowed, fmt.Sprintf("method %s not allowed", r.Method))
	return false
}

func headerContainsToken(h http.Header, key, token string) bool {
	for _, value := range h.Values(key) {
		for part := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, ErrorResponse{Error: msg})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
