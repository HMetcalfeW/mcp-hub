package daemon

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	readHeaderTimeout   = 10 * time.Second
	idleTimeout         = 30 * time.Second
	shutdownTimeout     = 5 * time.Second
	lazySyncTimeout     = 30 * time.Second
	lazySyncConcurrency = 4
	maxHTTPRequestBytes = 1 << 20 // 1 MiB
)

// Options configures a Daemon instance.
type Options struct {
	RuntimeDir string
	ConfigPath string
	CacheDir   string
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

type inflightSync struct {
	configHash string
	done       chan struct{}
	err        error
}

type sharedEviction struct {
	name    string
	oldSpec pool.UpstreamSpec
}

// Daemon serves the local mcp-hub HTTP/1.1 Unix socket API and proxies upgraded
// /v1/mcp sessions to upstream stdio MCP servers managed by an internal pool.
type Daemon struct {
	runtimeDir  string
	configPath  string
	cacheDir    string
	version     string
	logger      *slog.Logger
	poolOpts    pool.Options
	pool        *pool.Pool
	resultCache *guard.ResultCache
	confirmer   *guard.Confirmer

	startedAt time.Time

	readyOnce sync.Once
	ready     chan struct{}

	reloadMu sync.Mutex

	cfgMu sync.RWMutex
	cfg   *config.Config

	catUpdateMu sync.Mutex
	catMu       sync.RWMutex
	cat         *catalog.Catalog

	syncMu       sync.Mutex
	syncInflight map[string]*inflightSync
	syncWG       sync.WaitGroup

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

// New validates options, loads the initial configuration and catalog, and constructs a Daemon.
func New(opts Options) (*Daemon, error) {
	runtimeDir, configPath, cacheDir, err := resolveDaemonPaths(opts)
	if err != nil {
		return nil, err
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

	cat := loadInitialCatalog(config.CatalogPath(cacheDir), logger)

	poolOpts := opts.PoolOpts
	if poolOpts.Logger == nil {
		poolOpts.Logger = logger
	}
	if poolOpts.ClientInfo == nil {
		poolOpts.ClientInfo = &mcp.Implementation{Name: "mcp-hub", Version: version}
	}

	sessionCtx, sessionCancel := context.WithCancel(context.Background())

	return &Daemon{
		runtimeDir: runtimeDir,
		configPath: configPath,
		cacheDir:   cacheDir,
		version:    version,
		logger:     logger,
		poolOpts:   poolOpts,
		pool:       pool.New(poolOpts),
		resultCache: guard.NewResultCache(guard.ResultCacheOptions{
			TTL: cfg.Policy.ResultCacheTTLDuration(),
		}),
		confirmer:     guard.NewConfirmer(guard.ConfirmerOptions{}),
		startedAt:     time.Now(),
		ready:         make(chan struct{}),
		cfg:           cfg,
		cat:           cat,
		syncInflight:  make(map[string]*inflightSync),
		serverErrors:  make(map[string]string),
		sessionCtx:    sessionCtx,
		sessionCancel: sessionCancel,
		activeConns:   make(map[net.Conn]struct{}),
	}, nil
}

func resolveDaemonPaths(opts Options) (runtimeDir, configPath, cacheDir string, err error) {
	runtimeDir = opts.RuntimeDir
	if strings.TrimSpace(runtimeDir) == "" {
		runtimeDir, err = config.RuntimeDir()
		if err != nil {
			return "", "", "", fmt.Errorf("resolve runtime dir: %w", err)
		}
	}
	configPath = opts.ConfigPath
	if strings.TrimSpace(configPath) == "" {
		configPath, err = config.ConfigPath()
		if err != nil {
			return "", "", "", fmt.Errorf("resolve config path: %w", err)
		}
	}
	cacheDir = opts.CacheDir
	if strings.TrimSpace(cacheDir) == "" {
		cacheDir, err = config.CacheDir()
		if err != nil {
			return "", "", "", fmt.Errorf("resolve cache dir: %w", err)
		}
	}
	return runtimeDir, configPath, cacheDir, nil
}

func loadInitialCatalog(catPath string, logger *slog.Logger) *catalog.Catalog {
	cat, err := catalog.Load(catPath)
	if err != nil {
		logger.Warn("failed to load initial catalog; starting with empty catalog",
			"func", "daemon.New",
			"catalog_path", catPath,
			"error", err,
		)
		return catalog.NewCatalog()
	}
	return cat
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
	mux.HandleFunc("/v1/sync", d.handleSync)
	mux.HandleFunc("/v1/tools/discover", d.handleToolsDiscover)
	mux.HandleFunc("/v1/tools/call", d.handleToolsCall)
	mux.HandleFunc("/v1/results/", d.handleResults)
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
	d.syncWG.Wait()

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
	d.resultCache.SetTTL(newCfg.Policy.ResultCacheTTLDuration())
	d.reloadCatalogFromDisk()

	evictions := changedSharedServers(oldCfg, newCfg)
	d.evictSharedServers(evictions)

	evictedNames := make([]string, 0, len(evictions))
	for _, ev := range evictions {
		evictedNames = append(evictedNames, ev.name)
	}

	d.logger.Info("reloaded daemon configuration",
		"func", "daemon.handleReload",
		"servers", len(newCfg.Servers),
		"evicted_shared", evictedNames,
	)
	writeJSON(w, http.StatusOK, ReloadResponse{
		Status:        "ok",
		ServerCount:   len(newCfg.Servers),
		EvictedShared: evictedNames,
	})
}

func (d *Daemon) reloadCatalogFromDisk() {
	catPath := config.CatalogPath(d.cacheDir)
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	loaded, err := catalog.Load(catPath)
	if err != nil {
		d.logger.Warn("failed to reload catalog.json; preserving in-memory catalog",
			"func", "daemon.handleReload",
			"catalog_path", catPath,
			"error", err,
		)
		return
	}
	d.catMu.Lock()
	d.cat = loaded
	d.catMu.Unlock()
}

func (d *Daemon) evictSharedServers(evictions []sharedEviction) {
	if len(evictions) == 0 {
		return
	}
	// Use a daemon-owned timeout context so a short HTTP caller timeout cannot
	// cancel eviction mid-loop and leave stale shared upstreams running.
	evictCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	for _, ev := range evictions {
		if err := d.pool.EvictSharedIfSpec(evictCtx, ev.name, ev.oldSpec); err != nil {
			d.logger.Warn("failed to evict changed shared upstream during reload",
				"func", "daemon.evictSharedServers",
				"server", ev.name,
				"error", err,
			)
		}
	}
}

func (d *Daemon) handleSync(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req SyncRequest
	if err := decodeJSONBody(r, &req, true); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	serverFilter := strings.TrimSpace(req.Server)
	cwd := strings.TrimSpace(req.Cwd)
	cfg := d.configSnapshot()
	if serverFilter != "" {
		if _, ok := cfg.Servers[serverFilter]; !ok {
			writeError(w, http.StatusNotFound, fmt.Sprintf("server %q not found in config", serverFilter))
			return
		}
	}

	existing := d.catalogSnapshot()
	nextCat, report, err := catalog.SyncAll(r.Context(), cfg, existing, serverFilter, cwd, d.poolOpts)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	if ctxErr := r.Context().Err(); ctxErr != nil {
		writeSyncError(w, ctxErr)
		return
	}

	if err := d.applySyncResult(r.Context(), serverFilter, nextCat, report); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			writeSyncError(w, err)
			return
		}
		d.logger.Warn("failed to persist catalog after sync",
			"func", "daemon.handleSync",
			"error", err,
		)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func writeSyncError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, catalog.ErrServerNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, err.Error())
	case errors.Is(err, context.Canceled):
		writeError(w, http.StatusRequestTimeout, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func (d *Daemon) applySyncResult(
	ctx context.Context,
	serverFilter string,
	syncedCat *catalog.Catalog,
	report *catalog.SyncReport,
) error {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	latestCfg := d.configSnapshot()
	merged := d.catalogSnapshot().Clone()
	if merged == nil {
		merged = catalog.NewCatalog()
	}
	if serverFilter == "" {
		for name := range merged.Servers {
			if _, ok := latestCfg.Servers[name]; !ok {
				delete(merged.Servers, name)
			}
		}
	}

	committed := make([]catalog.ServerSyncReport, 0, len(report.Servers))
	for _, srvRep := range report.Servers {
		entry, ok := syncedCat.Servers[srvRep.Server]
		if !ok {
			continue
		}
		latestSrv, exists := latestCfg.Servers[srvRep.Server]
		if !exists || catalog.StaticConfigHash(latestSrv) != entry.StaticConfigHash {
			d.logger.Debug("skipping stale sync entry after concurrent config reload",
				"func", "daemon.applySyncResult",
				"server", srvRep.Server,
			)
			continue
		}
		merged.Servers[srvRep.Server] = entry
		committed = append(committed, srvRep)
	}
	if serverFilter != "" && len(committed) == 0 {
		return nil
	}

	if err := catalog.Save(config.CatalogPath(d.cacheDir), merged); err != nil {
		return err
	}
	d.catMu.Lock()
	d.cat = merged
	d.catMu.Unlock()

	for _, srvRep := range committed {
		if srvRep.Status == "ok" {
			d.clearServerError(srvRep.Server)
		} else {
			d.setServerError(srvRep.Server, srvRep.Error)
		}
	}
	return nil
}

func (d *Daemon) handleToolsDiscover(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req DiscoverRequest
	if err := decodeJSONBody(r, &req, true); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp := d.discoverTools(r.Context(), req)
	writeJSON(w, http.StatusOK, resp)
}

func (d *Daemon) handleToolsCall(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req ToolCallRequest
	if err := decodeJSONBody(r, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, status, errMsg := d.execHTTPToolCall(r.Context(), req)
	if errMsg != "" {
		writeError(w, status, errMsg)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (d *Daemon) handleResults(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}

	id := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/v1/results/"))
	if id == "" || strings.Contains(id, "/") {
		writeError(w, http.StatusBadRequest, "result_id is required")
		return
	}

	selectExpr := r.URL.Query().Get("select")
	offset, err := parseOptionalIntQuery(r, "offset")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxBytes, err := parseOptionalIntQuery(r, "max_bytes")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if maxBytes >= 0 {
		maxBytes = resolveMaxOutputBytes(maxBytes, d.configSnapshot().Policy.MaxOutputBytes)
	}

	sliceRes, err := d.resultCache.Slice(r.Context(), id, selectExpr, offset, maxBytes)
	if err != nil {
		status := mapSliceErrorStatus(err)
		writeError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, sliceRes)
}

func parseOptionalIntQuery(r *http.Request, name string) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s query parameter %q", name, raw)
	}
	return v, nil
}

func mapSliceErrorStatus(err error) int {
	switch {
	case errors.Is(err, guard.ErrResultNotFound):
		return http.StatusNotFound
	case errors.Is(err, guard.ErrInvalidSlice), errors.Is(err, guard.ErrNotJSON):
		return http.StatusBadRequest
	case errors.Is(err, guard.ErrSelectTimeout):
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

func (d *Daemon) handleMCP(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	mode, ok := d.validateMCPUpgrade(w, r)
	if !ok {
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

	if mode == ModeMeta {
		d.runMetaSession(d.sessionCtx, conn, brw.Reader, params)
		return
	}
	d.runPassthroughSession(d.sessionCtx, conn, brw.Reader, params)
}

func (d *Daemon) validateMCPUpgrade(w http.ResponseWriter, r *http.Request) (string, bool) {
	if !headerContainsToken(r.Header, "Connection", "upgrade") ||
		!strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), UpgradeProtocol) {
		w.Header().Set("Upgrade", UpgradeProtocol)
		writeError(w, http.StatusUpgradeRequired, "Connection: Upgrade and Upgrade: "+UpgradeProtocol+" headers are required")
		return "", false
	}

	mode := strings.TrimSpace(r.Header.Get(HeaderMode))
	if mode == "" {
		mode = ModePassthrough
	}
	if mode != ModePassthrough && mode != ModeMeta {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("unsupported mode %q (supported: %q, %q)", mode, ModePassthrough, ModeMeta))
		return "", false
	}

	clientVersion := strings.TrimSpace(r.Header.Get(HeaderVersion))
	if versionsMismatch(d.version, clientVersion) {
		err := &VersionMismatchError{
			DaemonVersion: d.version,
			ClientVersion: clientVersion,
			DaemonPID:     os.Getpid(),
		}
		writeError(w, http.StatusConflict, err.Error())
		return "", false
	}
	return mode, true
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

func changedSharedServers(oldCfg, newCfg *config.Config) []sharedEviction {
	if oldCfg == nil {
		return nil
	}
	var evicted []sharedEviction
	for name, oldSrv := range oldCfg.Servers {
		if oldSrv.Scope != config.ScopeShared {
			continue
		}
		oldSpec := serverConfigToSpec(name, oldSrv)
		newSrv, exists := newCfg.Servers[name]
		if !exists || newSrv.Scope != config.ScopeShared || !oldSpec.Equal(serverConfigToSpec(name, newSrv)) {
			evicted = append(evicted, sharedEviction{name: name, oldSpec: oldSpec})
		}
	}
	slices.SortFunc(evicted, func(a, b sharedEviction) int {
		return cmp.Compare(a.name, b.name)
	})
	return evicted
}

func (d *Daemon) configSnapshot() *config.Config {
	d.cfgMu.RLock()
	defer d.cfgMu.RUnlock()
	return d.cfg
}

func (d *Daemon) catalogSnapshot() *catalog.Catalog {
	d.catMu.RLock()
	defer d.catMu.RUnlock()
	return d.cat
}

func (d *Daemon) nextSessionID(prefix string) string {
	return prefix + "-" + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatUint(d.sessionSeq.Add(1), 10)
}

func (d *Daemon) updateServerCatalogTools(
	serverName string,
	srvCfg config.ServerConfig,
	tools []*mcp.Tool,
) catalog.ServerEntry {
	entry := catalog.BuildServerEntry(serverName, srvCfg, tools, time.Now().UTC())
	d.commitServerCatalogEntry(serverName, entry, "")
	return entry
}

func (d *Daemon) commitServerCatalogEntry(serverName string, entry catalog.ServerEntry, syncErr string) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	latestSrv, exists := d.configSnapshot().Servers[serverName]
	if !exists || catalog.StaticConfigHash(latestSrv) != entry.StaticConfigHash {
		d.logger.Debug("skipping stale catalog commit after concurrent config reload",
			"func", "daemon.commitServerCatalogEntry",
			"server", serverName,
		)
		return
	}

	next := d.catalogSnapshot().Clone()
	if next == nil {
		next = catalog.NewCatalog()
	}
	next.Servers[serverName] = entry

	if err := catalog.Save(config.CatalogPath(d.cacheDir), next); err != nil {
		d.logger.Warn("failed to persist updated catalog.json",
			"func", "daemon.commitServerCatalogEntry",
			"server", serverName,
			"error", err,
		)
	}
	d.catMu.Lock()
	d.cat = next
	d.catMu.Unlock()

	if syncErr != "" {
		d.setServerError(serverName, syncErr)
	} else {
		d.clearServerError(serverName)
	}
}

func (d *Daemon) discoverTools(ctx context.Context, req DiscoverRequest) catalog.SearchResponse {
	cfg := d.configSnapshot()
	searchReq := catalog.SearchRequest{
		Query:  req.Query,
		Server: req.Server,
		IDs:    req.IDs,
		Limit:  req.Limit,
	}
	targets := discoverSyncTargets(cfg, req.Profile, searchReq)
	cat := d.ensureServersIndexed(ctx, cfg, targets, strings.TrimSpace(req.Cwd))
	return catalog.Search(cat, cfg, req.Profile, searchReq)
}

func discoverSyncTargets(cfg *config.Config, profile string, req catalog.SearchRequest) []string {
	if cfg == nil {
		return nil
	}
	activeNames := matchingServerNames(cfg, profile)
	if len(activeNames) == 0 {
		return nil
	}
	activeSet := make(map[string]struct{}, len(activeNames))
	for _, name := range activeNames {
		activeSet[name] = struct{}{}
	}

	selected := make(map[string]struct{})
	for _, rawID := range req.IDs {
		srvName, _, _, err := catalog.ResolveToolID(rawID, activeNames)
		if err != nil {
			continue
		}
		if _, ok := activeSet[srvName]; ok {
			selected[srvName] = struct{}{}
		}
	}

	query := strings.TrimSpace(req.Query)
	server := strings.TrimSpace(req.Server)
	wantMatches := query != "" || (server != "" && server != "*") || (server == "" && len(req.IDs) == 0)
	if wantMatches {
		if server == "" || server == "*" {
			for _, name := range activeNames {
				selected[name] = struct{}{}
			}
		} else if _, ok := activeSet[server]; ok {
			selected[server] = struct{}{}
		}
	}

	targets := make([]string, 0, len(selected))
	for name := range selected {
		targets = append(targets, name)
	}
	slices.Sort(targets)
	return targets
}

func (d *Daemon) ensureServersIndexed(
	ctx context.Context,
	cfg *config.Config,
	serverNames []string,
	cwd string,
) *catalog.Catalog {
	cat := d.catalogSnapshot()
	if cfg == nil || len(serverNames) == 0 {
		return cat
	}

	var unindexed []string
	for _, name := range serverNames {
		srvCfg, ok := cfg.Servers[name]
		if !ok {
			continue
		}
		status, _ := catalog.ServerIndexStatus(cat, name, srvCfg)
		if status == "unindexed" {
			unindexed = append(unindexed, name)
		}
	}
	if len(unindexed) == 0 {
		return cat
	}

	if len(unindexed) == 1 {
		_ = d.syncServerSingleflight(ctx, cfg, unindexed[0], cwd)
		return d.catalogSnapshot()
	}

	sem := make(chan struct{}, lazySyncConcurrency)
	var wg sync.WaitGroup
	for _, name := range unindexed {
		wg.Add(1)
		go func(srvName string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_ = d.syncServerSingleflight(ctx, cfg, srvName, cwd)
		}(name)
	}
	wg.Wait()
	return d.catalogSnapshot()
}

func (d *Daemon) syncServerSingleflight(
	ctx context.Context,
	cfg *config.Config,
	serverName, cwd string,
) error {
	srvCfg, ok := cfg.Servers[serverName]
	if !ok {
		return nil
	}
	wantHash := catalog.StaticConfigHash(srvCfg)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		d.syncMu.Lock()
		latestSrv, exists := d.configSnapshot().Servers[serverName]
		if !exists || catalog.StaticConfigHash(latestSrv) != wantHash {
			d.syncMu.Unlock()
			return nil
		}
		if status, _ := catalog.ServerIndexStatus(d.catalogSnapshot(), serverName, srvCfg); status != "unindexed" {
			d.syncMu.Unlock()
			return nil
		}
		if existing, running := d.syncInflight[serverName]; running {
			sameConfig := existing.configHash == wantHash
			d.syncMu.Unlock()
			select {
			case <-existing.done:
				if sameConfig {
					return existing.err
				}
				// The completed sync targeted an older config hash; loop to index wantHash.
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		in := &inflightSync{
			configHash: wantHash,
			done:       make(chan struct{}),
		}
		d.syncInflight[serverName] = in
		d.syncWG.Add(1)
		d.syncMu.Unlock()

		go d.runLazyServerSync(serverName, srvCfg, cfg.Policy, cwd, in)

		select {
		case <-in.done:
			return in.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (d *Daemon) runLazyServerSync(
	serverName string,
	srvCfg config.ServerConfig,
	policy config.PolicyConfig,
	cwd string,
	in *inflightSync,
) {
	defer d.syncWG.Done()
	defer func() {
		d.syncMu.Lock()
		if d.syncInflight[serverName] == in {
			delete(d.syncInflight, serverName)
		}
		close(in.done)
		d.syncMu.Unlock()
	}()

	syncCtx, cancel := context.WithTimeout(d.sessionCtx, lazySyncTimeout)
	defer cancel()

	var prev *catalog.ServerEntry
	if cat := d.catalogSnapshot(); cat != nil {
		if existing, ok := cat.Servers[serverName]; ok {
			copied := existing
			prev = &copied
		}
	}

	entry, report := catalog.SyncServer(syncCtx, serverName, srvCfg, policy, prev, cwd, d.poolOpts)
	if syncCtx.Err() != nil {
		in.err = syncCtx.Err()
		return
	}
	d.commitServerCatalogEntry(serverName, entry, report.Error)
}

func decodeJSONBody(r *http.Request, dst any, optional bool) error {
	data, err := io.ReadAll(io.LimitReader(r.Body, maxHTTPRequestBytes+1))
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	if len(data) > maxHTTPRequestBytes {
		return fmt.Errorf("request body exceeds %d byte limit", maxHTTPRequestBytes)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		if optional {
			return nil
		}
		return errors.New("request body is required")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data in JSON body")
	}
	return nil
}

func resolveMaxOutputBytes(requested, policyCap int) int {
	capBytes := policyCap
	if capBytes <= 0 {
		capBytes = config.DefaultMaxOutputBytes
	}
	if requested > 0 && requested < capBytes {
		return requested
	}
	return capBytes
}

func configPolicyToGuard(p config.PolicyConfig) guard.Policy {
	out := guard.Policy{
		DefaultWrite:       guard.Action(p.DefaultWrite),
		DefaultDestructive: guard.Action(p.DefaultDestructive),
		StrictDestructive:  p.StrictDestructive,
	}
	if len(p.Servers) > 0 {
		out.Servers = make(map[string]guard.ServerRule, len(p.Servers))
		for name, rule := range p.Servers {
			out.Servers[name] = guard.ServerRule{
				DefaultWrite:       guard.Action(rule.DefaultWrite),
				DefaultDestructive: guard.Action(rule.DefaultDestructive),
			}
		}
	}
	if len(p.Tools) > 0 {
		out.Tools = make(map[string]guard.Action, len(p.Tools))
		for toolID, action := range p.Tools {
			out.Tools[toolID] = guard.Action(action)
		}
	}
	return out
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
