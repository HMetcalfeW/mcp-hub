package daemon

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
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
	repoKeyPrefix       = "repo:"
	repoHashPrefixLen   = 16
)

// Options configures a Daemon instance.
type Options struct {
	RuntimeDir string
	ConfigPath string
	CacheDir   string
	AuthDir    string // default: config.AuthDir() (respects MCP_HUB_AUTH_DIR)
	TrustPath  string // default: config.TrustedPath(filepath.Dir(configPath))
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

type daemonPaths struct {
	runtimeDir string
	configPath string
	cacheDir   string
	authDir    string
	trustPath  string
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

type trackedRepoServer struct {
	poolKey    string
	repoPath   string
	serverName string
	srvCfg     config.ServerConfig
	spec       pool.UpstreamSpec
}

type repoSessionEntry struct {
	repoPath   string
	sessionID  string
	poolKey    string
	serverName string
	upstream   *pool.Upstream
}

type effectiveView struct {
	cfg              *config.Config
	repoPath         string
	repoHash         string
	trustStatus      config.TrustStatus
	repoServers      map[string]struct{}
	untrustedServers map[string]config.ServerConfig
	conflicts        []string
}

type oauthHandlerKey struct {
	storeKey string
	endpoint string
}

var errRepoUntrusted = errors.New("repo server is no longer trusted")

func (v effectiveView) isRepoServer(name string) bool {
	_, ok := v.repoServers[name]
	return ok
}

func (v effectiveView) isUntrustedServer(name string) bool {
	_, ok := v.untrustedServers[name]
	return ok
}

// Daemon serves the local mcp-hub HTTP/1.1 Unix socket API and proxies upgraded
// /v1/mcp sessions to upstream stdio and HTTP/SSE MCP servers managed by an internal pool.
type Daemon struct {
	runtimeDir  string
	configPath  string
	cacheDir    string
	authDir     string
	trustPath   string
	version     string
	logger      *slog.Logger
	tokenStore  auth.Store
	trustStore  *config.TrustStore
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
	repoCats    map[string]*catalog.Catalog // keyed by canonical repoPath; never persisted to global catalog.json

	repoMu       sync.Mutex
	trackedRepo  map[string]trackedRepoServer                      // keyed by poolKey
	repoSessions map[string]map[string]map[string]repoSessionEntry // repoPath -> sessionID -> poolKey -> entry

	syncMu       sync.Mutex
	syncInflight map[string]*inflightSync
	syncWG       sync.WaitGroup

	errMu            sync.RWMutex
	serverErrors     map[string]string
	serverAuthErrors map[string]bool

	oauthMu        sync.Mutex
	oauthHandlers  map[oauthHandlerKey]*auth.DaemonOAuthHandler
	oauthRepoPaths map[string]string // storeKey -> canonical repoPath for repo-scoped OAuth handlers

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
	paths, err := resolveDaemonPaths(opts)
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

	cfg, err := config.Load(paths.configPath)
	if err != nil {
		return nil, fmt.Errorf("load initial config: %w", err)
	}

	cat := loadInitialCatalog(config.CatalogPath(paths.cacheDir), logger)
	poolOpts, tokenStore := resolvePoolOptions(opts.PoolOpts, paths.authDir, version, logger)
	trustStore := config.NewTrustStore(paths.trustPath)
	sessionCtx, sessionCancel := context.WithCancel(context.Background())

	d := &Daemon{
		runtimeDir: paths.runtimeDir,
		configPath: paths.configPath,
		cacheDir:   paths.cacheDir,
		authDir:    paths.authDir,
		trustPath:  paths.trustPath,
		version:    version,
		logger:     logger,
		tokenStore: tokenStore,
		trustStore: trustStore,
		poolOpts:   poolOpts,
		resultCache: guard.NewResultCache(guard.ResultCacheOptions{
			TTL: cfg.Policy.ResultCacheTTLDuration(),
		}),
		confirmer:        guard.NewConfirmer(guard.ConfirmerOptions{}),
		startedAt:        time.Now(),
		ready:            make(chan struct{}),
		cfg:              cfg,
		cat:              cat,
		repoCats:         make(map[string]*catalog.Catalog),
		trackedRepo:      make(map[string]trackedRepoServer),
		repoSessions:     make(map[string]map[string]map[string]repoSessionEntry),
		syncInflight:     make(map[string]*inflightSync),
		serverErrors:     make(map[string]string),
		serverAuthErrors: make(map[string]bool),
		oauthHandlers:    make(map[oauthHandlerKey]*auth.DaemonOAuthHandler),
		oauthRepoPaths:   make(map[string]string),
		sessionCtx:       sessionCtx,
		sessionCancel:    sessionCancel,
		activeConns:      make(map[net.Conn]struct{}),
	}
	if d.poolOpts.OAuthHandlerFactory == nil {
		d.poolOpts.OAuthHandlerFactory = d.oauthHandlerForSpec
	}
	d.pool = pool.New(d.poolOpts)
	return d, nil
}

func resolveDaemonPaths(opts Options) (daemonPaths, error) {
	var (
		p   daemonPaths
		err error
	)
	p.runtimeDir = strings.TrimSpace(opts.RuntimeDir)
	if p.runtimeDir == "" {
		p.runtimeDir, err = config.RuntimeDir()
		if err != nil {
			return daemonPaths{}, fmt.Errorf("resolve runtime dir: %w", err)
		}
	}
	p.configPath = strings.TrimSpace(opts.ConfigPath)
	if p.configPath == "" {
		p.configPath, err = config.ConfigPath()
		if err != nil {
			return daemonPaths{}, fmt.Errorf("resolve config path: %w", err)
		}
	}
	p.cacheDir = strings.TrimSpace(opts.CacheDir)
	if p.cacheDir == "" {
		p.cacheDir, err = config.CacheDir()
		if err != nil {
			return daemonPaths{}, fmt.Errorf("resolve cache dir: %w", err)
		}
	}
	p.authDir = strings.TrimSpace(opts.AuthDir)
	if p.authDir == "" {
		p.authDir, err = config.AuthDir()
		if err != nil {
			return daemonPaths{}, fmt.Errorf("resolve auth dir: %w", err)
		}
	}
	p.trustPath = strings.TrimSpace(opts.TrustPath)
	if p.trustPath == "" {
		p.trustPath = config.TrustedPath(filepath.Dir(p.configPath))
	}
	return p, nil
}

func resolvePoolOptions(base pool.Options, authDir, version string, logger *slog.Logger) (pool.Options, auth.Store) {
	poolOpts := base
	if poolOpts.Logger == nil {
		poolOpts.Logger = logger
	}
	if poolOpts.ClientInfo == nil {
		poolOpts.ClientInfo = &mcp.Implementation{Name: "mcp-hub", Version: version}
	}
	tokenStore := poolOpts.TokenStore
	if tokenStore == nil {
		tokenStore = auth.NewFileStore(config.TokensPath(authDir))
		poolOpts.TokenStore = tokenStore
	}
	return poolOpts, tokenStore
}

func (d *Daemon) oauthHandlerForSpec(spec pool.UpstreamSpec) mcpauth.OAuthHandler {
	endpoint := strings.TrimSpace(spec.URL)
	key := oauthHandlerKey{
		storeKey: spec.Name,
		endpoint: endpoint,
	}

	d.oauthMu.Lock()
	defer d.oauthMu.Unlock()

	if d.oauthHandlers == nil {
		d.oauthHandlers = make(map[oauthHandlerKey]*auth.DaemonOAuthHandler)
	}
	if existing, ok := d.oauthHandlers[key]; ok {
		return existing
	}

	// Key DaemonOAuthHandler by spec.Name (TokenStoreKey(repoPath, serverName)) so
	// repo-local OAuth tokens stay isolated per repository while concurrent sessions
	// and syncs share one refresh mutex per (storeKey, endpoint).
	h := auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
		Server:     spec.Name,
		Endpoint:   endpoint,
		Store:      d.tokenStore,
		HTTPClient: d.poolOpts.HTTPClient,
		Logger:     d.poolOpts.Logger,
	})
	d.oauthHandlers[key] = h
	return h
}

func (d *Daemon) recordOAuthRepoPath(storeKey, repoPath string) {
	if storeKey == "" || repoPath == "" {
		return
	}
	d.oauthMu.Lock()
	if d.oauthRepoPaths == nil {
		d.oauthRepoPaths = make(map[string]string)
	}
	d.oauthRepoPaths[storeKey] = repoPath
	d.oauthMu.Unlock()
}

func (d *Daemon) evictOAuthHandlers(storeKey, keepEndpoint string) {
	keepEndpoint = strings.TrimSpace(keepEndpoint)

	var (
		evicted   []*auth.DaemonOAuthHandler
		remaining bool
	)
	d.oauthMu.Lock()
	for key, h := range d.oauthHandlers {
		if key.storeKey != storeKey {
			continue
		}
		if keepEndpoint != "" && key.endpoint == keepEndpoint {
			remaining = true
			continue
		}
		delete(d.oauthHandlers, key)
		if h != nil {
			evicted = append(evicted, h)
		}
	}
	if !remaining {
		delete(d.oauthRepoPaths, storeKey)
	}
	d.oauthMu.Unlock()

	for _, h := range evicted {
		h.CloseIdleConnections()
	}
}

func (d *Daemon) evictOAuthHandlersByPrefix(prefix string) {
	if prefix == "" {
		return
	}
	var evicted []*auth.DaemonOAuthHandler
	d.oauthMu.Lock()
	for key, h := range d.oauthHandlers {
		if !strings.HasPrefix(key.storeKey, prefix) {
			continue
		}
		delete(d.oauthHandlers, key)
		if h != nil {
			evicted = append(evicted, h)
		}
	}
	for storeKey := range d.oauthRepoPaths {
		if strings.HasPrefix(storeKey, prefix) {
			delete(d.oauthRepoPaths, storeKey)
		}
	}
	d.oauthMu.Unlock()

	for _, h := range evicted {
		h.CloseIdleConnections()
	}
}

func (d *Daemon) evictStaleRepoOAuthHandlers(repoPath string, activeRepo map[string]config.ServerConfig) {
	prefix := repoPoolKeyPrefix(repoPath)
	if prefix == "" {
		return
	}
	var keys []string
	d.oauthMu.Lock()
	for storeKey, rp := range d.oauthRepoPaths {
		if rp == repoPath && strings.HasPrefix(storeKey, prefix) {
			keys = append(keys, storeKey)
		}
	}
	d.oauthMu.Unlock()

	for _, storeKey := range keys {
		srvCfg, ok := activeRepo[logicalServerName(storeKey)]
		if !ok || srvCfg.Transport != config.TransportHTTP || srvCfg.Auth != config.AuthOAuth {
			d.evictOAuthHandlers(storeKey, "")
			continue
		}
		d.evictOAuthHandlers(storeKey, strings.TrimSpace(srvCfg.URL))
	}
}

func (d *Daemon) evictChangedGlobalOAuthHandlers(oldCfg, newCfg *config.Config) {
	if oldCfg == nil {
		return
	}
	for name, oldSrv := range oldCfg.Servers {
		if oldSrv.Transport != config.TransportHTTP || oldSrv.Auth != config.AuthOAuth {
			continue
		}
		newSrv, exists := newCfg.Servers[name]
		if !exists || newSrv.Transport != config.TransportHTTP || newSrv.Auth != config.AuthOAuth {
			d.evictOAuthHandlers(name, "")
			continue
		}
		newURL := strings.TrimSpace(newSrv.URL)
		if newURL != strings.TrimSpace(oldSrv.URL) {
			d.evictOAuthHandlers(name, newURL)
		}
	}
}

func (d *Daemon) closeAllOAuthHandlers() {
	var evicted []*auth.DaemonOAuthHandler
	d.oauthMu.Lock()
	if len(d.oauthHandlers) > 0 {
		evicted = make([]*auth.DaemonOAuthHandler, 0, len(d.oauthHandlers))
		for key, h := range d.oauthHandlers {
			delete(d.oauthHandlers, key)
			if h != nil {
				evicted = append(evicted, h)
			}
		}
	}
	clear(d.oauthRepoPaths)
	d.oauthMu.Unlock()

	for _, h := range evicted {
		h.CloseIdleConnections()
	}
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
	d.closeAllOAuthHandlers()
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
	d.closeAllOAuthHandlers()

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
	cwd := strings.TrimSpace(r.URL.Query().Get("cwd"))
	view := d.resolveEffectiveView(cwd)
	cat := d.catalogForView(view)
	byName := aggregatePoolStatuses(d.pool.Status())
	lastErrors, authErrors := d.serverErrorsSnapshot()

	servers := make([]ServerStatus, 0, len(view.cfg.Servers)+len(view.untrustedServers))
	for _, name := range view.cfg.SortedServerNames() {
		srvCfg := view.cfg.Servers[name]
		if profile != "" && !srvCfg.MatchesProfile(profile) {
			continue
		}
		source := sourceGlobal
		if view.isRepoServer(name) {
			source = sourceRepo
		}
		poolKey := poolServerKey(view, name)
		catStatus, catEntry := catalog.ServerIndexStatus(cat, name, srvCfg)
		servers = append(servers, buildServerStatus(
			name,
			source,
			srvCfg,
			byName[poolKey],
			lastErrors[poolKey],
			authErrors[poolKey],
			catStatus,
			catEntry,
		))
	}

	for _, name := range sortedServerMapNames(view.untrustedServers) {
		srvCfg := view.untrustedServers[name]
		if profile != "" && !srvCfg.MatchesProfile(profile) {
			continue
		}
		servers = append(servers, buildUntrustedServerStatus(name, srvCfg, view.trustStatus))
	}

	slices.SortFunc(servers, func(a, b ServerStatus) int {
		return cmp.Compare(a.Name, b.Name)
	})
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
	d.evictChangedGlobalOAuthHandlers(oldCfg, newCfg)
	repoEvicted := d.reconcileReposOnReload(newCfg)
	oauthEvicted := d.reconcileOAuthOnReload(newCfg)

	evictedNames := collectEvictedNames(evictions, repoEvicted, oauthEvicted)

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

func collectEvictedNames(evictions []sharedEviction, repoEvicted, oauthEvicted []string) []string {
	total := len(evictions) + len(repoEvicted) + len(oauthEvicted)
	if total == 0 {
		return nil
	}
	seen := make(map[string]struct{}, total)
	out := make([]string, 0, total)
	add := func(name string) {
		if name == "" {
			return
		}
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, ev := range evictions {
		add(ev.name)
	}
	for _, name := range repoEvicted {
		add(name)
	}
	for _, name := range oauthEvicted {
		add(name)
	}
	slices.Sort(out)
	return out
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

func (d *Daemon) reconcileReposOnReload(newCfg *config.Config) []string {
	trackedByRepo := d.snapshotTrackedReposByPath()
	repoPaths := d.collectKnownRepoPaths(trackedByRepo)
	if len(repoPaths) == 0 {
		return nil
	}

	evictCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var evicted []string
	for _, repoPath := range repoPaths {
		records := trackedByRepo[repoPath]
		repo, loadErr := config.LoadRepoConfig(repoPath)
		var (
			status   config.TrustStatus
			trustErr error
		)
		if loadErr == nil {
			status, _, trustErr = d.trustStore.CheckTrust(repo.Path, repo.SHA256)
		}
		if loadErr != nil || trustErr != nil || status != config.TrustStatusTrusted {
			evicted = append(evicted, d.evictInvalidRepo(evictCtx, repoPath, records)...)
			continue
		}
		evicted = append(evicted, d.reconcileTrustedRepo(evictCtx, newCfg, repo, records)...)
	}
	return evicted
}

func (d *Daemon) evictInvalidRepo(ctx context.Context, repoPath string, records []trackedRepoServer) []string {
	var evicted []string
	for _, rec := range records {
		if rec.spec.Scope == config.ScopeShared {
			if err := d.pool.EvictShared(ctx, rec.poolKey); err != nil {
				d.logger.Warn("failed to evict untrusted or removed shared repo upstream",
					"func", "daemon.evictInvalidRepo",
					"repo_path", repoPath,
					"server", rec.serverName,
					"error", err,
				)
			}
			evicted = append(evicted, rec.poolKey)
		}
		d.evictOAuthHandlers(rec.poolKey, "")
		d.untrackRepoServer(rec.poolKey)
		d.clearServerError(rec.poolKey)
	}
	d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreams(repoPath, ""))
	d.evictOAuthHandlersByPrefix(repoPoolKeyPrefix(repoPath))
	d.deleteRepoCatalog(repoPath)
	return evicted
}

func (d *Daemon) reconcileTrustedRepo(
	ctx context.Context,
	newCfg *config.Config,
	repo *config.RepoConfig,
	records []trackedRepoServer,
) []string {
	merged := config.MergeRepoConfig(newCfg, repo, config.TrustStatusTrusted)
	activeRepo := make(map[string]config.ServerConfig, len(merged.RepoServers))
	for _, name := range merged.RepoServers {
		activeRepo[name] = merged.Config.Servers[name]
	}

	var evicted []string
	for _, rec := range records {
		if ev := d.reconcileTrackedRepoRecord(ctx, repo.Path, rec, activeRepo); ev != "" {
			evicted = append(evicted, ev)
		}
	}

	d.evictStaleRepoOAuthHandlers(repo.Path, activeRepo)
	d.pruneRepoCatalog(repo.Path, activeRepo)
	return evicted
}

func (d *Daemon) reconcileTrackedRepoRecord(
	ctx context.Context,
	repoPath string,
	rec trackedRepoServer,
	activeRepo map[string]config.ServerConfig,
) string {
	newSrv, stillActive := activeRepo[rec.serverName]
	if !stillActive {
		return d.evictRemovedRepoRecord(ctx, repoPath, rec)
	}
	newSpec := serverConfigToSpec(rec.poolKey, newSrv)
	if rec.spec.Equal(newSpec) {
		d.updateTrackedRepoServer(rec.poolKey, newSrv, newSpec)
		return ""
	}
	return d.evictModifiedRepoRecord(ctx, repoPath, rec, newSrv)
}

func (d *Daemon) evictRemovedRepoRecord(ctx context.Context, repoPath string, rec trackedRepoServer) string {
	var evictedKey string
	if rec.spec.Scope == config.ScopeShared {
		if err := d.pool.EvictShared(ctx, rec.poolKey); err != nil {
			d.logger.Warn("failed to evict removed or shadowed shared repo upstream",
				"func", "daemon.evictRemovedRepoRecord",
				"repo_path", repoPath,
				"server", rec.serverName,
				"error", err,
			)
		}
		evictedKey = rec.poolKey
	}
	d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreams(repoPath, rec.poolKey))
	d.evictOAuthHandlers(rec.poolKey, "")
	d.untrackRepoServer(rec.poolKey)
	d.clearServerError(rec.poolKey)
	return evictedKey
}

func (d *Daemon) evictModifiedRepoRecord(
	ctx context.Context,
	repoPath string,
	rec trackedRepoServer,
	newSrv config.ServerConfig,
) string {
	var evictedKey string
	if rec.spec.Scope == config.ScopeShared {
		if err := d.pool.EvictSharedIfSpec(ctx, rec.poolKey, rec.spec); err != nil {
			d.logger.Warn("failed to evict modified shared repo upstream",
				"func", "daemon.evictModifiedRepoRecord",
				"repo_path", repoPath,
				"server", rec.serverName,
				"error", err,
			)
		}
		evictedKey = rec.poolKey
	}
	d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreamsIfSpec(repoPath, rec.poolKey, rec.spec))
	keepEndpoint := ""
	if newSrv.Transport == config.TransportHTTP && newSrv.Auth == config.AuthOAuth {
		keepEndpoint = strings.TrimSpace(newSrv.URL)
	}
	d.evictOAuthHandlers(rec.poolKey, keepEndpoint)
	if d.untrackRepoServerIfSpec(rec.poolKey, rec.spec) {
		d.clearServerError(rec.poolKey)
	}
	return evictedKey
}

type oauthTokenState int

const (
	oauthTokenPresent oauthTokenState = iota
	oauthTokenAbsent
	oauthTokenStoreError
)

func (d *Daemon) reconcileOAuthOnReload(newCfg *config.Config) []string {
	runningShared := d.runningSharedPoolKeys()
	evictCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	globalEvicted := d.reconcileGlobalOAuthOnReload(evictCtx, newCfg, runningShared)
	repoEvicted := d.reconcileRepoOAuthOnReload(evictCtx, runningShared)
	if len(globalEvicted) == 0 {
		return repoEvicted
	}
	return append(globalEvicted, repoEvicted...)
}

func (d *Daemon) reconcileGlobalOAuthOnReload(
	ctx context.Context,
	newCfg *config.Config,
	runningShared map[string]struct{},
) []string {
	var (
		evicted         []string
		clearGlobalAuth []string
	)
	for _, name := range newCfg.SortedServerNames() {
		srvCfg := newCfg.Servers[name]
		if srvCfg.Transport != config.TransportHTTP || srvCfg.Auth != config.AuthOAuth {
			continue
		}
		state, storeErr := d.checkOAuthToken(name, srvCfg.URL)
		switch state {
		case oauthTokenPresent:
			d.clearAuthRequiredError(name)
			clearGlobalAuth = append(clearGlobalAuth, name)
		case oauthTokenStoreError:
			d.logger.Warn("failed to read OAuth token store during reload; keeping active upstream untouched",
				"func", "daemon.reconcileGlobalOAuthOnReload",
				"server", name,
				"error", storeErr,
			)
		case oauthTokenAbsent:
			if srvCfg.Scope == config.ScopeShared {
				if ev := d.evictLoggedOutOAuth(ctx, name, runningShared); ev != "" {
					evicted = append(evicted, ev)
				}
			}
			d.evictOAuthHandlers(name, "")
		}
	}
	if len(clearGlobalAuth) > 0 {
		d.clearCatalogAuthRequired(clearGlobalAuth)
	}
	return evicted
}

func (d *Daemon) reconcileRepoOAuthOnReload(
	ctx context.Context,
	runningShared map[string]struct{},
) []string {
	var (
		evicted           []string
		clearRepoAuthByRP = make(map[string][]string)
	)
	for _, rec := range d.snapshotTrackedRepoServers() {
		if rec.srvCfg.Transport != config.TransportHTTP || rec.srvCfg.Auth != config.AuthOAuth {
			continue
		}
		state, storeErr := d.checkOAuthToken(rec.poolKey, rec.srvCfg.URL)
		switch state {
		case oauthTokenPresent:
			d.clearAuthRequiredError(rec.poolKey)
			clearRepoAuthByRP[rec.repoPath] = append(clearRepoAuthByRP[rec.repoPath], rec.serverName)
		case oauthTokenStoreError:
			d.logger.Warn("failed to read OAuth token store during reload; keeping active upstream untouched",
				"func", "daemon.reconcileRepoOAuthOnReload",
				"server", rec.serverName,
				"error", storeErr,
			)
		case oauthTokenAbsent:
			if rec.srvCfg.Scope == config.ScopeShared {
				if ev := d.evictLoggedOutOAuth(ctx, rec.poolKey, runningShared); ev != "" {
					evicted = append(evicted, ev)
				}
			}
			d.evictOAuthHandlers(rec.poolKey, "")
		}
	}
	for repoPath, names := range clearRepoAuthByRP {
		d.clearRepoCatalogAuthRequired(repoPath, names)
	}
	return evicted
}

func (d *Daemon) evictLoggedOutOAuth(ctx context.Context, poolKey string, runningShared map[string]struct{}) string {
	if err := d.pool.EvictShared(ctx, poolKey); err != nil {
		d.logger.Warn("failed to evict logged-out shared OAuth upstream",
			"func", "daemon.reconcileOAuthOnReload",
			"server", poolKey,
			"error", err,
		)
	}
	if _, wasRunning := runningShared[poolKey]; wasRunning {
		return poolKey
	}
	return ""
}

func (d *Daemon) runningSharedPoolKeys() map[string]struct{} {
	statuses := d.pool.Status()
	out := make(map[string]struct{}, len(statuses))
	for _, st := range statuses {
		if st.Scope == pool.ScopeShared {
			out[st.Name] = struct{}{}
		}
	}
	return out
}

func (d *Daemon) checkOAuthToken(tokenKey, endpoint string) (oauthTokenState, error) {
	if d.tokenStore == nil {
		return oauthTokenAbsent, nil
	}
	rec, err := d.tokenStore.Get(tokenKey)
	if err != nil {
		if errors.Is(err, auth.ErrTokenNotFound) {
			return oauthTokenAbsent, nil
		}
		return oauthTokenStoreError, err
	}
	if rec == nil || rec.Token == nil {
		return oauthTokenAbsent, nil
	}
	if endpoint != "" && !auth.SameEndpoint(rec.Endpoint, endpoint) {
		return oauthTokenAbsent, nil
	}
	return oauthTokenPresent, nil
}

func (d *Daemon) clearCatalogAuthRequired(serverNames []string) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	cur := d.catalogSnapshot()
	if cur == nil {
		return
	}
	changed := false
	for _, name := range serverNames {
		if entry, ok := cur.Servers[name]; ok && entry.AuthRequired {
			changed = true
			break
		}
	}
	if !changed {
		return
	}

	next := cur.Clone()
	for _, name := range serverNames {
		if entry, ok := next.Servers[name]; ok && entry.AuthRequired {
			delete(next.Servers, name)
		}
	}
	if err := catalog.Save(config.CatalogPath(d.cacheDir), next); err != nil {
		d.logger.Warn("failed to persist catalog after clearing auth_required entries",
			"func", "daemon.clearCatalogAuthRequired",
			"error", err,
		)
	}
	d.catMu.Lock()
	d.cat = next
	d.catMu.Unlock()
}

func (d *Daemon) clearRepoCatalogAuthRequired(repoPath string, serverNames []string) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	d.catMu.Lock()
	defer d.catMu.Unlock()
	cur := d.repoCats[repoPath]
	if cur == nil {
		return
	}
	next := cur.Clone()
	changed := false
	for _, name := range serverNames {
		if entry, ok := next.Servers[name]; ok && entry.AuthRequired {
			delete(next.Servers, name)
			changed = true
		}
	}
	if changed {
		d.repoCats[repoPath] = next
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
	view := d.resolveEffectiveView(cwd)
	if serverFilter != "" {
		if view.isUntrustedServer(serverFilter) {
			writeError(w, http.StatusForbidden, untrustedServerMessage(serverFilter, view.trustStatus))
			return
		}
		if _, ok := view.cfg.Servers[serverFilter]; !ok {
			writeError(w, http.StatusNotFound, fmt.Sprintf("server %q not found in config", serverFilter))
			return
		}
	}

	existing := d.catalogForView(view)
	nextCat, report, err := catalog.SyncAll(r.Context(), view.cfg, existing, serverFilter, cwd, d.poolOptsForView(view))
	if err != nil {
		writeSyncError(w, err)
		return
	}
	if ctxErr := r.Context().Err(); ctxErr != nil {
		writeSyncError(w, ctxErr)
		return
	}
	sanitizeSyncErrors(view, nextCat, report)

	if err := d.applySyncResult(r.Context(), view, serverFilter, nextCat, report); err != nil {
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
	view effectiveView,
	serverFilter string,
	syncedCat *catalog.Catalog,
	report *catalog.SyncReport,
) error {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	latestGlobal := d.configSnapshot()
	mergedGlobal := d.cloneGlobalCatalogForSync(latestGlobal, serverFilter)
	mergedRepo := d.cloneRepoCatalogForSync(view.repoPath)
	globalCommitted, repoCommitted := d.mergeSyncedCatalogEntries(
		view, latestGlobal, mergedGlobal, mergedRepo, syncedCat, report,
	)

	if serverFilter == "" || len(globalCommitted) > 0 {
		if err := d.commitGlobalSyncCatalog(mergedGlobal); err != nil {
			return err
		}
	}
	if len(repoCommitted) > 0 && view.repoPath != "" {
		d.commitRepoSyncCatalog(view, mergedRepo, repoCommitted)
	}

	d.applySyncReportErrors(view, globalCommitted)
	d.applySyncReportErrors(view, repoCommitted)
	return nil
}

func (d *Daemon) cloneGlobalCatalogForSync(latestGlobal *config.Config, serverFilter string) *catalog.Catalog {
	mergedGlobal := d.catalogSnapshot().Clone()
	if mergedGlobal == nil {
		mergedGlobal = catalog.NewCatalog()
	}
	if serverFilter != "" {
		return mergedGlobal
	}
	for name := range mergedGlobal.Servers {
		if _, ok := latestGlobal.Servers[name]; !ok {
			delete(mergedGlobal.Servers, name)
		}
	}
	return mergedGlobal
}

func (d *Daemon) cloneRepoCatalogForSync(repoPath string) *catalog.Catalog {
	if repoPath == "" {
		return nil
	}
	d.catMu.RLock()
	existingRepo := d.repoCats[repoPath]
	d.catMu.RUnlock()
	if existingRepo != nil {
		return existingRepo.Clone()
	}
	return catalog.NewCatalog()
}

func (d *Daemon) mergeSyncedCatalogEntries(
	view effectiveView,
	latestGlobal *config.Config,
	mergedGlobal, mergedRepo, syncedCat *catalog.Catalog,
	report *catalog.SyncReport,
) (globalCommitted, repoCommitted []catalog.ServerSyncReport) {
	for _, srvRep := range report.Servers {
		entry, ok := syncedCat.Servers[srvRep.Server]
		if !ok {
			continue
		}
		if view.isRepoServer(srvRep.Server) && view.repoPath != "" {
			if !d.isRepoServerHashCurrent(view.repoPath, view.repoHash, srvRep.Server, entry.StaticConfigHash) {
				continue
			}
			mergedRepo.Servers[srvRep.Server] = entry
			repoCommitted = append(repoCommitted, srvRep)
			continue
		}
		latestSrv, exists := latestGlobal.Servers[srvRep.Server]
		if !exists || catalog.StaticConfigHash(latestSrv) != entry.StaticConfigHash {
			d.logger.Debug("skipping stale sync entry after concurrent config reload",
				"func", "daemon.mergeSyncedCatalogEntries",
				"server", srvRep.Server,
			)
			continue
		}
		mergedGlobal.Servers[srvRep.Server] = entry
		globalCommitted = append(globalCommitted, srvRep)
	}
	return globalCommitted, repoCommitted
}

func (d *Daemon) commitGlobalSyncCatalog(mergedGlobal *catalog.Catalog) error {
	if err := catalog.Save(config.CatalogPath(d.cacheDir), mergedGlobal); err != nil {
		return err
	}
	d.catMu.Lock()
	d.cat = mergedGlobal
	d.catMu.Unlock()
	return nil
}

func (d *Daemon) commitRepoSyncCatalog(
	view effectiveView,
	mergedRepo *catalog.Catalog,
	repoCommitted []catalog.ServerSyncReport,
) {
	d.catMu.Lock()
	d.repoCats[view.repoPath] = mergedRepo
	d.catMu.Unlock()

	for _, srvRep := range repoCommitted {
		if srvCfg, ok := view.cfg.Servers[srvRep.Server]; ok {
			poolKey := poolServerKey(view, srvRep.Server)
			d.trackRepoServer(poolKey, view.repoPath, srvRep.Server, srvCfg, serverConfigToSpec(poolKey, srvCfg))
		}
	}
}

func (d *Daemon) applySyncReportErrors(view effectiveView, committed []catalog.ServerSyncReport) {
	for _, srvRep := range committed {
		poolKey := poolServerKey(view, srvRep.Server)
		switch srvRep.Status {
		case catalog.SyncStatusOK:
			d.clearServerError(poolKey)
		case catalog.SyncStatusAuthRequired:
			d.setServerError(poolKey, srvRep.Error, true)
		default:
			d.setServerError(poolKey, srvRep.Error, false)
		}
	}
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
	name, source string,
	srvCfg config.ServerConfig,
	poolSt aggregatedPoolStatus,
	acquireErr string,
	isAuthErr bool,
	catStatus string,
	catEntry *catalog.ServerEntry,
) ServerStatus {
	redactedURL := config.RedactURL(srvCfg.URL)
	acquireErr = redactServerErrorText(acquireErr, srvCfg.URL)
	poolSt.lastError = redactServerErrorText(poolSt.lastError, srvCfg.URL)
	st := ServerStatus{
		Name:        name,
		Transport:   srvCfg.Transport,
		URL:         redactedURL,
		Auth:        srvCfg.Auth,
		Scope:       srvCfg.Scope,
		Source:      source,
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
		if isAuthErr {
			st.State = StateAuthRequired
			if acquireErr != "" {
				st.LastError = acquireErr
			}
			return st
		}
		if st.State == pool.StateError && st.LastError == "" {
			st.LastError = acquireErr
		}
		return st
	}
	if isAuthErr {
		st.State = StateAuthRequired
		st.LastError = acquireErr
		return st
	}
	if catStatus == catalog.StatusAuthRequired {
		st.State = StateAuthRequired
		if catEntry != nil {
			st.LastError = redactServerErrorText(catEntry.LastError, srvCfg.URL)
		}
		return st
	}
	if acquireErr != "" {
		st.State = pool.StateError
		st.LastError = acquireErr
	}
	return st
}

func buildUntrustedServerStatus(name string, srvCfg config.ServerConfig, trustStatus config.TrustStatus) ServerStatus {
	return ServerStatus{
		Name:        name,
		Transport:   srvCfg.Transport,
		URL:         config.RedactURL(srvCfg.URL),
		Auth:        srvCfg.Auth,
		Scope:       srvCfg.Scope,
		Source:      sourceRepo,
		Profiles:    slices.Clone(srvCfg.Profiles),
		Tags:        slices.Clone(srvCfg.Tags),
		MaxInflight: srvCfg.MaxInflight,
		State:       StateUntrusted,
		LastError:   untrustedServerMessage(name, trustStatus),
	}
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

func (d *Daemon) resolveEffectiveView(cwd string) effectiveView {
	globalCfg := d.configSnapshot()
	trimmedCwd := strings.TrimSpace(cwd)
	if trimmedCwd == "" {
		return effectiveView{
			cfg:              globalCfg,
			repoServers:      map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{},
		}
	}

	repoPath, found, err := config.FindRepoConfig(trimmedCwd)
	if err != nil {
		d.logger.Warn("ignoring unreadable repo config path; falling back to global config",
			"func", "daemon.resolveEffectiveView",
			"cwd", trimmedCwd,
			"error", err,
		)
		return effectiveView{
			cfg:              globalCfg,
			repoServers:      map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{},
		}
	}
	if !found {
		return effectiveView{
			cfg:              globalCfg,
			repoServers:      map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{},
		}
	}

	repo, err := config.LoadRepoConfig(repoPath)
	if err != nil {
		d.logger.Warn("ignoring invalid or forbidden repo config; falling back to global config",
			"func", "daemon.resolveEffectiveView",
			"cwd", trimmedCwd,
			"error", err,
		)
		return effectiveView{
			cfg:              globalCfg,
			repoServers:      map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{},
		}
	}

	status := config.TrustStatusUntrusted
	if d.trustStore != nil {
		status, _, err = d.trustStore.CheckTrust(repo.Path, repo.SHA256)
		if err != nil {
			d.logger.Warn("failed to verify repo config trust; falling back to global config",
				"func", "daemon.resolveEffectiveView",
				"cwd", trimmedCwd,
				"error", err,
			)
			return effectiveView{
				cfg:              globalCfg,
				repoServers:      map[string]struct{}{},
				untrustedServers: map[string]config.ServerConfig{},
			}
		}
	}
	merged := config.MergeRepoConfig(globalCfg, repo, status)

	repoSet := make(map[string]struct{}, len(merged.RepoServers))
	for _, name := range merged.RepoServers {
		repoSet[name] = struct{}{}
	}
	if len(merged.ConflictedServers) > 0 {
		d.logger.Warn("repo config servers shadowed by global config",
			"func", "daemon.resolveEffectiveView",
			"repo_path", merged.RepoPath,
			"conflicts", merged.ConflictedServers,
		)
	}
	return effectiveView{
		cfg:              merged.Config,
		repoPath:         merged.RepoPath,
		repoHash:         repo.SHA256,
		trustStatus:      merged.TrustStatus,
		repoServers:      repoSet,
		untrustedServers: merged.UntrustedServers,
		conflicts:        merged.ConflictedServers,
	}
}

func (d *Daemon) poolOptsForView(view effectiveView) pool.Options {
	opts := d.poolOpts
	if len(view.repoServers) == 0 || view.repoPath == "" {
		return opts
	}
	baseFactory := opts.OAuthHandlerFactory
	repoPath := view.repoPath
	repoServers := view.repoServers
	opts.OAuthHandlerFactory = func(spec pool.UpstreamSpec) mcpauth.OAuthHandler {
		if !isRepoPoolKey(spec.Name) {
			if _, isRepo := repoServers[spec.Name]; isRepo {
				spec.Name = TokenStoreKey(repoPath, spec.Name)
			}
		}
		if isRepoPoolKey(spec.Name) {
			d.recordOAuthRepoPath(spec.Name, repoPath)
		}
		if baseFactory != nil {
			return baseFactory(spec)
		}
		return d.oauthHandlerForSpec(spec)
	}
	return opts
}

func sanitizeSyncErrors(view effectiveView, syncedCat *catalog.Catalog, report *catalog.SyncReport) {
	if report == nil {
		return
	}
	for i := range report.Servers {
		srvRep := &report.Servers[i]
		if srvRep.Error == "" {
			continue
		}
		clean := srvRep.Error
		if srvRep.Status == catalog.SyncStatusAuthRequired && view.isRepoServer(srvRep.Server) && view.repoPath != "" {
			clean = strings.ReplaceAll(clean, TokenStoreKey(view.repoPath, srvRep.Server), srvRep.Server)
		}
		if view.cfg != nil {
			if srvCfg, ok := view.cfg.Servers[srvRep.Server]; ok && srvCfg.URL != "" {
				clean = redactServerErrorText(clean, srvCfg.URL)
			}
		}
		if clean == srvRep.Error {
			continue
		}
		srvRep.Error = clean
		if syncedCat != nil {
			if entry, ok := syncedCat.Servers[srvRep.Server]; ok {
				entry.LastError = clean
				syncedCat.Servers[srvRep.Server] = entry
			}
		}
	}
}

func (d *Daemon) catalogForView(view effectiveView) *catalog.Catalog {
	d.catMu.RLock()
	defer d.catMu.RUnlock()

	if len(view.repoServers) == 0 || view.repoPath == "" {
		return d.cat
	}
	base := d.cat.Clone()
	if base == nil {
		base = catalog.NewCatalog()
	}
	repoCat := d.repoCats[view.repoPath]
	for name := range view.repoServers {
		// Never let stale global catalog entries bleed into a repo-local server.
		delete(base.Servers, name)
		if repoCat != nil {
			if entry, ok := repoCat.Servers[name]; ok {
				base.Servers[name] = entry
			}
		}
	}
	return base
}

func (d *Daemon) nextSessionID(prefix string) string {
	return prefix + "-" + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatUint(d.sessionSeq.Add(1), 10)
}

func (d *Daemon) updateServerCatalogTools(
	view effectiveView,
	serverName string,
	srvCfg config.ServerConfig,
	tools []*mcp.Tool,
) catalog.ServerEntry {
	entry := catalog.BuildServerEntry(serverName, srvCfg, tools, time.Now().UTC())
	d.commitServerCatalogEntry(view, serverName, entry, "", false)
	return entry
}

func (d *Daemon) recordAuthRequired(view effectiveView, serverName string, srvCfg config.ServerConfig, msg string) {
	entry := catalog.ServerEntry{
		Name:             serverName,
		StaticConfigHash: catalog.StaticConfigHash(srvCfg),
		SyncedAt:         time.Now().UTC(),
		AuthRequired:     true,
		LastError:        msg,
	}
	d.commitServerCatalogEntry(view, serverName, entry, msg, true)
}

func (d *Daemon) commitServerCatalogEntry(
	view effectiveView,
	serverName string,
	entry catalog.ServerEntry,
	syncErr string,
	isAuthErr bool,
) {
	poolKey := poolServerKey(view, serverName)

	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	if view.isRepoServer(serverName) && view.repoPath != "" {
		if !d.isRepoServerHashCurrent(view.repoPath, view.repoHash, serverName, entry.StaticConfigHash) {
			d.logger.Debug("skipping stale repo catalog commit after repo config or trust change",
				"func", "daemon.commitServerCatalogEntry",
				"repo_path", view.repoPath,
				"server", serverName,
			)
			return
		}
		d.catMu.Lock()
		nextRepo := d.repoCats[view.repoPath].Clone()
		if nextRepo == nil {
			nextRepo = catalog.NewCatalog()
		}
		nextRepo.Servers[serverName] = entry
		d.repoCats[view.repoPath] = nextRepo
		d.catMu.Unlock()

		if srvCfg, ok := view.cfg.Servers[serverName]; ok {
			d.trackRepoServer(poolKey, view.repoPath, serverName, srvCfg, serverConfigToSpec(poolKey, srvCfg))
		}
		d.updateServerErrorState(poolKey, syncErr, isAuthErr)
		return
	}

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

	d.updateServerErrorState(poolKey, syncErr, isAuthErr)
}

func (d *Daemon) updateServerErrorState(poolKey, syncErr string, isAuthErr bool) {
	if syncErr != "" {
		d.setServerError(poolKey, syncErr, isAuthErr)
		return
	}
	d.clearServerError(poolKey)
}

func (d *Daemon) isRepoServerCurrent(repoPath, wantRepoHash, serverName string, srvCfg config.ServerConfig) bool {
	return d.isRepoServerHashCurrent(repoPath, wantRepoHash, serverName, catalog.StaticConfigHash(srvCfg))
}

func (d *Daemon) isRepoServerHashCurrent(repoPath, wantRepoHash, serverName, wantStaticHash string) bool {
	if repoPath == "" {
		return false
	}
	if d.configSnapshot().ShadowsRepoServer(serverName) {
		return false
	}
	repo, err := config.LoadRepoConfig(repoPath)
	if err != nil {
		return false
	}
	if wantRepoHash != "" && !strings.EqualFold(repo.SHA256, wantRepoHash) {
		return false
	}
	status, _, err := d.trustStore.CheckTrust(repo.Path, repo.SHA256)
	if err != nil || status != config.TrustStatusTrusted {
		return false
	}
	srv, ok := repo.Servers[serverName]
	return ok && catalog.StaticConfigHash(srv) == wantStaticHash
}

func (d *Daemon) isServerConfigCurrent(view effectiveView, serverName, wantHash string) bool {
	if view.isRepoServer(serverName) {
		return d.isRepoServerHashCurrent(view.repoPath, view.repoHash, serverName, wantHash)
	}
	latestSrv, exists := d.configSnapshot().Servers[serverName]
	return exists && catalog.StaticConfigHash(latestSrv) == wantHash
}

func (d *Daemon) discoverTools(ctx context.Context, req DiscoverRequest) catalog.SearchResponse {
	cwd := strings.TrimSpace(req.Cwd)
	view := d.resolveEffectiveView(cwd)
	searchReq := catalog.SearchRequest{
		Query:  req.Query,
		Server: req.Server,
		IDs:    req.IDs,
		Limit:  req.Limit,
	}
	targets := discoverSyncTargets(view.cfg, req.Profile, searchReq)
	cat := d.ensureServersIndexed(ctx, view, targets, cwd)
	return catalog.SearchWithUntrusted(cat, view.cfg, view.untrustedServers, req.Profile, searchReq)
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
	view effectiveView,
	serverNames []string,
	cwd string,
) *catalog.Catalog {
	cat := d.catalogForView(view)
	if view.cfg == nil || len(serverNames) == 0 {
		return cat
	}

	var unindexed []string
	for _, name := range serverNames {
		srvCfg, ok := view.cfg.Servers[name]
		if !ok {
			continue
		}
		status, _ := catalog.ServerIndexStatus(cat, name, srvCfg)
		if status == catalog.StatusUnindexed {
			unindexed = append(unindexed, name)
		}
	}
	if len(unindexed) == 0 {
		return cat
	}

	if len(unindexed) == 1 {
		_ = d.syncServerSingleflight(ctx, view, unindexed[0], cwd)
		return d.catalogForView(view)
	}

	sem := make(chan struct{}, lazySyncConcurrency)
	var wg sync.WaitGroup
	for _, name := range unindexed {
		wg.Add(1)
		go func(srvName string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			_ = d.syncServerSingleflight(ctx, view, srvName, cwd)
		}(name)
	}
	wg.Wait()
	return d.catalogForView(view)
}

func (d *Daemon) syncServerSingleflight(
	ctx context.Context,
	view effectiveView,
	serverName, cwd string,
) error {
	srvCfg, ok := view.cfg.Servers[serverName]
	if !ok {
		return nil
	}
	wantHash := catalog.StaticConfigHash(srvCfg)
	poolKey := poolServerKey(view, serverName)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		d.syncMu.Lock()
		if !d.isServerConfigCurrent(view, serverName, wantHash) {
			d.syncMu.Unlock()
			return nil
		}
		if status, _ := catalog.ServerIndexStatus(d.catalogForView(view), serverName, srvCfg); status != catalog.StatusUnindexed {
			d.syncMu.Unlock()
			return nil
		}
		if existing, running := d.syncInflight[poolKey]; running {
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
		d.syncInflight[poolKey] = in
		d.syncWG.Add(1)
		d.syncMu.Unlock()

		go d.runLazyServerSync(view, poolKey, serverName, srvCfg, view.cfg.Policy, cwd, in)

		select {
		case <-in.done:
			return in.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (d *Daemon) runLazyServerSync(
	view effectiveView,
	poolKey, serverName string,
	srvCfg config.ServerConfig,
	policy config.PolicyConfig,
	cwd string,
	in *inflightSync,
) {
	defer d.syncWG.Done()
	defer func() {
		d.syncMu.Lock()
		if d.syncInflight[poolKey] == in {
			delete(d.syncInflight, poolKey)
		}
		close(in.done)
		d.syncMu.Unlock()
	}()

	syncCtx, cancel := context.WithTimeout(d.sessionCtx, lazySyncTimeout)
	defer cancel()

	var prev *catalog.ServerEntry
	if cat := d.catalogForView(view); cat != nil {
		if existing, ok := cat.Servers[serverName]; ok {
			copied := existing
			prev = &copied
		}
	}

	entry, report := catalog.SyncServer(syncCtx, serverName, srvCfg, policy, prev, cwd, d.poolOptsForView(view))
	if syncCtx.Err() != nil {
		in.err = syncCtx.Err()
		return
	}
	isAuthErr := report.Status == catalog.SyncStatusAuthRequired
	if report.Error != "" {
		clean := report.Error
		if isAuthErr && view.isRepoServer(serverName) && view.repoPath != "" {
			clean = strings.ReplaceAll(clean, TokenStoreKey(view.repoPath, serverName), serverName)
		}
		clean = redactServerErrorText(clean, srvCfg.URL)
		report.Error = clean
		entry.LastError = clean
	}
	d.commitServerCatalogEntry(view, serverName, entry, report.Error, isAuthErr)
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

func (d *Daemon) trackRepoServer(
	poolKey, repoPath, serverName string,
	srvCfg config.ServerConfig,
	spec pool.UpstreamSpec,
) {
	if repoPath == "" {
		return
	}
	d.repoMu.Lock()
	d.trackedRepo[poolKey] = trackedRepoServer{
		poolKey:    poolKey,
		repoPath:   repoPath,
		serverName: serverName,
		srvCfg:     srvCfg,
		spec:       spec.Normalized(),
	}
	d.repoMu.Unlock()
}

func (d *Daemon) updateTrackedRepoServer(poolKey string, srvCfg config.ServerConfig, spec pool.UpstreamSpec) {
	d.repoMu.Lock()
	if rec, ok := d.trackedRepo[poolKey]; ok {
		rec.srvCfg = srvCfg
		rec.spec = spec.Normalized()
		d.trackedRepo[poolKey] = rec
	}
	d.repoMu.Unlock()
}

func (d *Daemon) untrackRepoServer(poolKey string) {
	d.repoMu.Lock()
	delete(d.trackedRepo, poolKey)
	d.repoMu.Unlock()
}

func (d *Daemon) untrackRepoServerIfSpec(poolKey string, spec pool.UpstreamSpec) bool {
	norm := spec.Normalized()
	d.repoMu.Lock()
	defer d.repoMu.Unlock()
	rec, ok := d.trackedRepo[poolKey]
	if !ok || !rec.spec.Equal(norm) {
		return false
	}
	delete(d.trackedRepo, poolKey)
	return true
}

func (d *Daemon) loadTrustedRepo(repoPath string) (*config.RepoConfig, bool) {
	if repoPath == "" {
		return nil, false
	}
	repo, err := config.LoadRepoConfig(repoPath)
	if err != nil {
		return nil, false
	}
	status, _, err := d.trustStore.CheckTrust(repo.Path, repo.SHA256)
	if err != nil || status != config.TrustStatusTrusted {
		return nil, false
	}
	return repo, true
}

func (d *Daemon) restoreRepoTrackingIfLive(repo *config.RepoConfig, serverName, poolKey string) {
	if repo == nil {
		return
	}
	merged := config.MergeRepoConfig(d.configSnapshot(), repo, config.TrustStatusTrusted)
	srvCfg, ok := merged.Config.Servers[serverName]
	if !ok || !slices.Contains(merged.RepoServers, serverName) {
		return
	}
	for _, st := range d.pool.Status() {
		if st.Name == poolKey {
			d.trackRepoServer(poolKey, repo.Path, serverName, srvCfg, serverConfigToSpec(poolKey, srvCfg))
			return
		}
	}
}

func (d *Daemon) snapshotTrackedRepoServers() []trackedRepoServer {
	d.repoMu.Lock()
	defer d.repoMu.Unlock()
	out := make([]trackedRepoServer, 0, len(d.trackedRepo))
	for _, rec := range d.trackedRepo {
		out = append(out, rec)
	}
	return out
}

func (d *Daemon) snapshotTrackedReposByPath() map[string][]trackedRepoServer {
	d.repoMu.Lock()
	defer d.repoMu.Unlock()
	byRepo := make(map[string][]trackedRepoServer)
	for _, rec := range d.trackedRepo {
		byRepo[rec.repoPath] = append(byRepo[rec.repoPath], rec)
	}
	return byRepo
}

func (d *Daemon) trackRepoSessionUpstream(
	repoPath, sessionID, poolKey, serverName string,
	u *pool.Upstream,
) {
	if repoPath == "" || sessionID == "" || u == nil {
		return
	}
	d.repoMu.Lock()
	bySess := d.repoSessions[repoPath]
	if bySess == nil {
		bySess = make(map[string]map[string]repoSessionEntry)
		d.repoSessions[repoPath] = bySess
	}
	byKey := bySess[sessionID]
	if byKey == nil {
		byKey = make(map[string]repoSessionEntry)
		bySess[sessionID] = byKey
	}
	byKey[poolKey] = repoSessionEntry{
		repoPath:   repoPath,
		sessionID:  sessionID,
		poolKey:    poolKey,
		serverName: serverName,
		upstream:   u,
	}
	d.repoMu.Unlock()
}

func (d *Daemon) untrackRepoSession(sessionID string) {
	if sessionID == "" {
		return
	}
	d.repoMu.Lock()
	for repoPath, bySess := range d.repoSessions {
		delete(bySess, sessionID)
		if len(bySess) == 0 {
			delete(d.repoSessions, repoPath)
		}
	}
	d.repoMu.Unlock()
}

func (d *Daemon) detachRepoSessionUpstreams(repoPath, poolKeyFilter string) []repoSessionEntry {
	return d.detachRepoSessionUpstreamsWhere(repoPath, poolKeyFilter, nil)
}

func (d *Daemon) detachRepoSessionUpstreamsIfSpec(
	repoPath, poolKeyFilter string,
	spec pool.UpstreamSpec,
) []repoSessionEntry {
	return d.detachRepoSessionUpstreamsWhere(repoPath, poolKeyFilter, func(entry repoSessionEntry) bool {
		return entry.upstream == nil || entry.upstream.SpecEqual(spec)
	})
}

func (d *Daemon) detachRepoSessionUpstreamsWhere(
	repoPath, poolKeyFilter string,
	match func(repoSessionEntry) bool,
) []repoSessionEntry {
	if repoPath == "" {
		return nil
	}
	d.repoMu.Lock()
	defer d.repoMu.Unlock()

	bySess := d.repoSessions[repoPath]
	if len(bySess) == 0 {
		return nil
	}
	var detached []repoSessionEntry
	for sessionID, byKey := range bySess {
		for key, entry := range byKey {
			if poolKeyFilter != "" && key != poolKeyFilter {
				continue
			}
			if match != nil && !match(entry) {
				continue
			}
			detached = append(detached, entry)
			delete(byKey, key)
		}
		if len(byKey) == 0 {
			delete(bySess, sessionID)
		}
	}
	if len(bySess) == 0 {
		delete(d.repoSessions, repoPath)
	}
	return detached
}

func (d *Daemon) closeRepoSessionUpstreams(entries []repoSessionEntry) {
	for _, entry := range entries {
		if entry.upstream == nil {
			continue
		}
		if err := entry.upstream.Close(); err != nil {
			d.logger.Warn("failed to close untrusted or modified session repo upstream",
				"func", "daemon.closeRepoSessionUpstreams",
				"repo_path", entry.repoPath,
				"session_id", entry.sessionID,
				"server", entry.serverName,
				"error", err,
			)
		}
	}
}

func (d *Daemon) collectKnownRepoPaths(trackedByRepo map[string][]trackedRepoServer) []string {
	seen := make(map[string]struct{}, len(trackedByRepo))
	for repoPath := range trackedByRepo {
		seen[repoPath] = struct{}{}
	}
	d.repoMu.Lock()
	for repoPath := range d.repoSessions {
		seen[repoPath] = struct{}{}
	}
	d.repoMu.Unlock()
	d.catMu.RLock()
	for repoPath := range d.repoCats {
		seen[repoPath] = struct{}{}
	}
	d.catMu.RUnlock()
	d.oauthMu.Lock()
	for _, repoPath := range d.oauthRepoPaths {
		seen[repoPath] = struct{}{}
	}
	d.oauthMu.Unlock()

	paths := make([]string, 0, len(seen))
	for repoPath := range seen {
		paths = append(paths, repoPath)
	}
	slices.Sort(paths)
	return paths
}

func (d *Daemon) deleteRepoCatalog(repoPath string) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()
	d.catMu.Lock()
	delete(d.repoCats, repoPath)
	d.catMu.Unlock()
}

func (d *Daemon) deleteRepoCatalogServerIfHash(repoPath, serverName, staleHash string) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	d.catMu.Lock()
	defer d.catMu.Unlock()
	cur := d.repoCats[repoPath]
	if cur == nil {
		return
	}
	entry, ok := cur.Servers[serverName]
	if !ok || entry.StaticConfigHash != staleHash {
		return
	}
	next := cur.Clone()
	delete(next.Servers, serverName)
	if len(next.Servers) == 0 {
		delete(d.repoCats, repoPath)
		return
	}
	d.repoCats[repoPath] = next
}

func (d *Daemon) pruneRepoCatalog(repoPath string, activeRepo map[string]config.ServerConfig) {
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	d.catMu.Lock()
	defer d.catMu.Unlock()
	cur := d.repoCats[repoPath]
	if cur == nil {
		return
	}
	next := cur.Clone()
	changed := false
	for name, entry := range next.Servers {
		srvCfg, ok := activeRepo[name]
		if !ok || catalog.StaticConfigHash(srvCfg) != entry.StaticConfigHash {
			delete(next.Servers, name)
			changed = true
		}
	}
	if !changed {
		return
	}
	if len(next.Servers) == 0 {
		delete(d.repoCats, repoPath)
		return
	}
	d.repoCats[repoPath] = next
}

func (d *Daemon) setServerError(poolKey, msg string, authRequired bool) {
	d.errMu.Lock()
	d.serverErrors[poolKey] = msg
	if authRequired {
		d.serverAuthErrors[poolKey] = true
	} else {
		delete(d.serverAuthErrors, poolKey)
	}
	d.errMu.Unlock()
}

func (d *Daemon) clearServerError(poolKey string) {
	d.errMu.Lock()
	delete(d.serverErrors, poolKey)
	delete(d.serverAuthErrors, poolKey)
	d.errMu.Unlock()
}

func (d *Daemon) clearAuthRequiredError(poolKey string) {
	d.errMu.Lock()
	if d.serverAuthErrors[poolKey] {
		delete(d.serverErrors, poolKey)
		delete(d.serverAuthErrors, poolKey)
	}
	d.errMu.Unlock()
}

func (d *Daemon) pruneServerErrors(oldCfg, newCfg *config.Config) {
	d.errMu.Lock()
	defer d.errMu.Unlock()
	for name := range d.serverErrors {
		if isRepoPoolKey(name) {
			continue
		}
		newSrv, exists := newCfg.Servers[name]
		if !exists {
			delete(d.serverErrors, name)
			delete(d.serverAuthErrors, name)
			continue
		}
		if oldSrv, hadOld := oldCfg.Servers[name]; hadOld {
			if !serverConfigToSpec(name, oldSrv).Equal(serverConfigToSpec(name, newSrv)) {
				delete(d.serverErrors, name)
				delete(d.serverAuthErrors, name)
			}
		}
	}
}

func (d *Daemon) serverErrorsSnapshot() (errs map[string]string, authErrs map[string]bool) {
	d.errMu.RLock()
	defer d.errMu.RUnlock()
	errs = make(map[string]string, len(d.serverErrors))
	for k, v := range d.serverErrors {
		errs[k] = v
	}
	authErrs = make(map[string]bool, len(d.serverAuthErrors))
	for k, v := range d.serverAuthErrors {
		authErrs[k] = v
	}
	return errs, authErrs
}

func repoPoolKeyPrefix(repoPath string) string {
	trimmedRepo := strings.TrimSpace(repoPath)
	if trimmedRepo == "" {
		return ""
	}
	return repoKeyPrefix + shortSHA256(trimmedRepo) + ":"
}

// TokenStoreKey returns the OAuth token store key for a server.
// Global servers (empty repoPath) use serverName directly; repo-local servers
// are scoped by canonical repoPath hash to match internal pool keys and prevent
// cross-repo OAuth token collisions.
func TokenStoreKey(repoPath, serverName string) string {
	prefix := repoPoolKeyPrefix(repoPath)
	if prefix == "" {
		return serverName
	}
	return prefix + serverName
}

func poolServerKey(view effectiveView, serverName string) string {
	if view.isRepoServer(serverName) && view.repoPath != "" {
		return TokenStoreKey(view.repoPath, serverName)
	}
	return serverName
}

func isRepoPoolKey(poolKey string) bool {
	return strings.HasPrefix(poolKey, repoKeyPrefix)
}

func logicalServerName(poolKey string) string {
	if !strings.HasPrefix(poolKey, repoKeyPrefix) {
		return poolKey
	}
	rest := strings.TrimPrefix(poolKey, repoKeyPrefix)
	if _, logical, ok := strings.Cut(rest, ":"); ok && logical != "" {
		return logical
	}
	return poolKey
}

func shortSHA256(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:repoHashPrefixLen]
}

func sortedServerMapNames(m map[string]config.ServerConfig) []string {
	if len(m) == 0 {
		return nil
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func formatAuthRequiredMessage(serverName string, srvCfg config.ServerConfig, err error) string {
	redactedURL := config.RedactURL(srvCfg.URL)
	var authErr *auth.AuthRequiredError
	if errors.As(err, &authErr) && authErr != nil {
		if authErr.Server == serverName && authErr.Hint != "" {
			return redactServerErrorText(redactEmbeddedURLErrors(authErr.Error(), err), srvCfg.URL)
		}
		return auth.NewAuthRequiredError(
			serverName,
			redactedURL,
			actionableAuthHint(serverName, srvCfg),
			redactServerErrorText(redactEmbeddedURLErrors(authErr.Reason, err), srvCfg.URL),
		).Error()
	}
	reason := redactServerError(err, srvCfg.URL)
	return auth.NewAuthRequiredError(
		serverName,
		redactedURL,
		actionableAuthHint(serverName, srvCfg),
		reason,
	).Error()
}

func redactServerError(err error, rawURL string) string {
	if err == nil {
		return ""
	}
	msg := redactEmbeddedURLErrors(err.Error(), err)
	return redactServerErrorText(msg, rawURL)
}

func redactEmbeddedURLErrors(msg string, err error) string {
	for cur := err; cur != nil; {
		var urlErr *url.Error
		if !errors.As(cur, &urlErr) || urlErr == nil {
			break
		}
		if urlErr.URL != "" {
			msg = replaceRawURLWithRedacted(msg, urlErr.URL)
		}
		cur = urlErr.Err
	}
	return msg
}

func redactServerErrorText(text, rawURL string) string {
	if text == "" || rawURL == "" {
		return text
	}
	return replaceRawURLWithRedacted(text, rawURL)
}

func replaceRawURLWithRedacted(text, rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return text
	}
	redacted := config.RedactURL(trimmed)
	if redacted == trimmed {
		return text
	}
	text = strings.ReplaceAll(text, strconv.Quote(trimmed), strconv.Quote(redacted))
	return strings.ReplaceAll(text, trimmed, redacted)
}

func actionableAuthHint(serverName string, srvCfg config.ServerConfig) string {
	if srvCfg.Auth == config.AuthBearer && srvCfg.AuthEnv != "" {
		return "set environment variable " + srvCfg.AuthEnv
	}
	return "run `hub login " + serverName + "`"
}

func formatSessionResetMessage(serverName string, err error) string {
	return fmt.Sprintf("upstream HTTP session for server %q expired and was reset (%s); retry the call to reconnect", serverName, redactServerError(err, ""))
}

func untrustedServerMessage(serverName string, status config.TrustStatus) string {
	if status == config.TrustStatusChanged {
		return fmt.Sprintf("server %q is in a repo config that changed since it was last trusted; re-run `hub trust`", serverName)
	}
	return fmt.Sprintf("server %q is defined in an untrusted repo config; run `hub trust`", serverName)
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
