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
	"maps"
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
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

const (
	readHeaderTimeout   = 10 * time.Second
	idleTimeout         = 30 * time.Second
	shutdownTimeout     = 5 * time.Second
	maxHTTPRequestBytes = 1 << 20 // 1 MiB
)

// Options configures a Daemon instance.
type Options struct {
	RuntimeDir         string
	ConfigPath         string
	CacheDir           string
	AuthDir            string // default: config.AuthDir() (respects MCP_HUB_AUTH_DIR)
	TrustPath          string // default: config.TrustedPath(filepath.Dir(configPath))
	Version            string
	ListenAddr         string        // optional loopback TCP listen addr; overrides [daemon].listen when non-empty or ListenAddrOverride is true
	ListenAddrOverride bool          // when true, ListenAddr overrides [daemon].listen even when empty (disables listener)
	HTTPSessionTimeout time.Duration // optional idle timeout for Streamable HTTP sessions (0 = disabled)
	Logger             *slog.Logger
	PoolOpts           pool.Options
}

type daemonPaths struct {
	runtimeDir string
	configPath string
	cacheDir   string
	authDir    string
	trustPath  string
}

type oauthHandlerKey struct {
	storeKey string
	endpoint string
}

// Daemon serves the local mcp-hub HTTP/1.1 Unix socket API and proxies upgraded
// /v1/mcp sessions to upstream stdio and HTTP/SSE MCP servers managed by an internal pool.
type Daemon struct {
	runtimeDir         string
	configPath         string
	cacheDir           string
	authDir            string
	trustPath          string
	version            string
	listenAddr         string
	httpSessionTimeout time.Duration
	logger             *slog.Logger
	tokenStore         auth.Store
	trustStore         *config.TrustStore
	poolOpts           pool.Options
	pool               *pool.Pool
	subHub             *subscriptionHub
	bridges            *sessionBridgeManager
	bridgePageSize     int
	resultCache        *resultcache.ResultCache
	confirmer          *guard.Confirmer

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

	syncMu           sync.Mutex
	syncShuttingDown bool
	syncInflight     map[string]*inflightSync
	listReads        map[*pool.Upstream]*listRead
	syncWG           sync.WaitGroup

	errMu            sync.RWMutex
	serverErrors     map[string]string
	serverAuthErrors map[string]bool
	serverErrorAt    map[string]time.Time

	oauthMu        sync.Mutex
	oauthHandlers  map[oauthHandlerKey]*auth.DaemonOAuthHandler
	oauthRepoPaths map[string]string // storeKey -> canonical repoPath for repo-scoped OAuth handlers

	httpMu            sync.RWMutex
	boundHTTPAddr     string
	httpTokenPath     string
	httpToken         []byte
	streamableHandler *mcp.StreamableHTTPHandler

	sessionCtx    context.Context
	sessionCancel context.CancelFunc
	sessionSeq    atomic.Uint64

	sessionsMu         sync.Mutex
	shuttingDown       bool
	activeConns        map[net.Conn]struct{}
	activeHTTPSessions map[string]*mcp.ServerSession
	sessionWG          sync.WaitGroup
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

	listenAddr := resolveEffectiveListenAddr(opts, cfg)
	if listenAddr != "" {
		if _, _, err := netutil.ValidateLoopbackListenAddr(listenAddr); err != nil {
			return nil, fmt.Errorf("invalid loopback listen address: %w", err)
		}
	}

	cat := loadInitialCatalog(config.CatalogPath(paths.cacheDir), logger)
	poolOpts, tokenStore := resolvePoolOptions(opts.PoolOpts, paths.authDir, version, logger)
	trustStore := config.NewTrustStore(paths.trustPath)
	sessionCtx, sessionCancel := context.WithCancel(context.Background())

	d := &Daemon{
		runtimeDir:         paths.runtimeDir,
		configPath:         paths.configPath,
		cacheDir:           paths.cacheDir,
		authDir:            paths.authDir,
		trustPath:          paths.trustPath,
		version:            version,
		listenAddr:         listenAddr,
		httpSessionTimeout: max(opts.HTTPSessionTimeout, 0),
		logger:             logger,
		tokenStore:         tokenStore,
		trustStore:         trustStore,
		poolOpts:           poolOpts,
		resultCache: resultcache.NewResultCache(resultcache.ResultCacheOptions{
			TTL: cfg.Policy.ResultCacheTTLDuration(),
		}),
		confirmer:          guard.NewConfirmer(guard.ConfirmerOptions{}),
		startedAt:          time.Now(),
		ready:              make(chan struct{}),
		cfg:                cfg,
		cat:                cat,
		repoCats:           make(map[string]*catalog.Catalog),
		trackedRepo:        make(map[string]trackedRepoServer),
		repoSessions:       make(map[string]map[string]map[string]repoSessionEntry),
		syncInflight:       make(map[string]*inflightSync),
		listReads:          make(map[*pool.Upstream]*listRead),
		serverErrors:       make(map[string]string),
		serverAuthErrors:   make(map[string]bool),
		serverErrorAt:      make(map[string]time.Time),
		oauthHandlers:      make(map[oauthHandlerKey]*auth.DaemonOAuthHandler),
		oauthRepoPaths:     make(map[string]string),
		sessionCtx:         sessionCtx,
		sessionCancel:      sessionCancel,
		activeConns:        make(map[net.Conn]struct{}),
		activeHTTPSessions: make(map[string]*mcp.ServerSession),
	}
	if d.poolOpts.OAuthHandlerFactory == nil {
		d.poolOpts.OAuthHandlerFactory = d.oauthHandlerForSpec
	}
	d.subHub = newSubscriptionHub(d)
	d.bridges = newSessionBridgeManager(d)
	livePoolOpts := d.poolOpts
	livePoolOpts.Events = d.upstreamEventCallbacks(d.poolOpts.Events)
	// Keep d.poolOpts.Events nil so cold sync never opens background subscriptions/listen streams.
	d.poolOpts.Events = nil
	d.pool = pool.New(livePoolOpts)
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

	// Scope OAuth token lookups by spec.Name (TokenStoreKey for repo servers) while
	// displaying the logical server name in auth errors and sharing one refresh mutex
	// across concurrent sessions and syncs per (storeKey, endpoint).
	h := auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
		Server:     logicalServerName(spec.Name),
		TokenKey:   spec.Name,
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

// flushTokens is for the end of the process: it gives a token refresh in flight,
// and a token not saved yet, a bounded time to reach the store.
func (d *Daemon) flushTokens() {
	store, ok := d.tokenStore.(interface{ Flush(context.Context) error })
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := store.Flush(ctx); err != nil {
		d.logger.Warn("an OAuth token may be lost on shutdown",
			"func", "daemon.Daemon.flushTokens",
			"error", err,
		)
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

type serverExit struct {
	name string
	err  error
}

// Run acquires hubd.lock, binds api.sock (0600) and the optional loopback
// Streamable HTTP /mcp listener, serves until ctx is canceled, and performs
// graceful shutdown of active sessions, upstreams, and runtime files.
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
	// Runs after the lock is released, so a daemon that starts meanwhile need not wait for it.
	defer d.flushTokens()
	defer d.releaseLock(lock)

	sockPath := config.SocketPath(d.runtimeDir)
	ln, err := listenUnixSocket(ctx, sockPath)
	if err != nil {
		d.abortStartup()
		return err
	}

	tcpLn, tcpServer, err := d.prepareLoopbackHTTP(ctx)
	if err != nil {
		_ = ln.Close()
		_ = removeStaleSocket(sockPath)
		d.abortStartup()
		return err
	}

	d.startedAt = time.Now()
	udsServer := d.newHTTPServer()
	serveErrCh, expectedExits := startDaemonServers(udsServer, ln, tcpServer, tcpLn)

	d.markReady()
	d.logDaemonListening(sockPath)

	return d.waitForShutdown(ctx, udsServer, tcpServer, serveErrCh, expectedExits, sockPath)
}

func startDaemonServers(
	udsServer *http.Server,
	udsLn net.Listener,
	tcpServer *http.Server,
	tcpLn net.Listener,
) (<-chan serverExit, int) {
	serveErrCh := make(chan serverExit, 2)
	expectedExits := 1
	go func() {
		serveErrCh <- serverExit{name: "unix socket", err: udsServer.Serve(udsLn)}
	}()
	if tcpServer != nil && tcpLn != nil {
		expectedExits = 2
		go func() {
			serveErrCh <- serverExit{name: "loopback http", err: tcpServer.Serve(tcpLn)}
		}()
	}
	return serveErrCh, expectedExits
}

func (d *Daemon) logDaemonListening(sockPath string) {
	httpAddr, tokenPath := d.httpListenerSnapshot()
	if httpAddr != "" {
		d.logger.Info("daemon listening",
			"func", "daemon.Daemon.Run",
			"socket", sockPath,
			"http_listen_addr", httpAddr,
			"http_token_path", tokenPath,
			"version", d.version,
			"pid", os.Getpid(),
		)
		return
	}
	d.logger.Info("daemon listening",
		"func", "daemon.Daemon.Run",
		"socket", sockPath,
		"version", d.version,
		"pid", os.Getpid(),
	)
}

func (d *Daemon) abortStartup() {
	d.sessionCancel()
	d.markSyncShuttingDown()
	bridges := d.bridges.beginCloseAll()
	d.subHub.close()
	// Nothing has served a call yet, and nothing may wait here for ever.
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = d.pool.Close(ctx)
	waitClosedBridges(bridges)
	d.closeAllOAuthHandlers()
	d.cleanupHTTPToken()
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
	udsServer *http.Server,
	tcpServer *http.Server,
	serveErrCh <-chan serverExit,
	expectedExits int,
	sockPath string,
) error {
	select {
	case <-ctx.Done():
		d.logger.Info("daemon shutting down",
			"func", "daemon.Daemon.Run",
			"reason", ctx.Err(),
		)
		return d.shutdown(udsServer, tcpServer, serveErrCh, expectedExits, sockPath)
	case exit := <-serveErrCh:
		var runErr error
		if exit.err != nil && !errors.Is(exit.err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve %s: %w", exit.name, exit.err)
		}
		if err := d.shutdown(udsServer, tcpServer, serveErrCh, expectedExits-1, sockPath); err != nil && runErr == nil {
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
	return localListener{ln}, nil
}

func (d *Daemon) newHTTPServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", d.handleHealth)
	mux.HandleFunc("/v1/servers", d.handleServers)
	mux.HandleFunc("/v1/reload", d.handleReload)
	mux.HandleFunc("/v1/sync", d.handleSync)
	mux.HandleFunc("/v1/tools/discover", d.handleToolsDiscover)
	mux.HandleFunc("/v1/tools/call", d.handleToolsCall)
	mux.HandleFunc("/v1/tools/list", d.handleToolsList)
	mux.HandleFunc("/v1/results/", d.handleResults)
	mux.HandleFunc("/v1/mcp", d.handleMCP)

	srv := &http.Server{
		Handler:           mux,
		BaseContext:       func(net.Listener) context.Context { return d.sessionCtx },
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}
	attachNewConnShutdownHook(srv)
	return srv
}

func attachNewConnShutdownHook(srv *http.Server) {
	if srv == nil {
		return
	}
	var (
		mu           sync.Mutex
		shuttingDown bool
		newConns     = make(map[net.Conn]struct{})
	)
	srv.ConnState = func(c net.Conn, state http.ConnState) {
		mu.Lock()
		if state == http.StateNew {
			if shuttingDown {
				mu.Unlock()
				_ = c.Close()
				return
			}
			newConns[c] = struct{}{}
		} else {
			delete(newConns, c)
		}
		mu.Unlock()
	}
	// Go's http.Server.Shutdown skips closing StateNew connections younger than 5s,
	// stalling shutdown on speculative or pre-opened TCP sockets. Close StateNew
	// connections immediately on shutdown while leaving StateActive requests untouched.
	srv.RegisterOnShutdown(func() {
		mu.Lock()
		shuttingDown = true
		conns := make([]net.Conn, 0, len(newConns))
		for c := range newConns {
			conns = append(conns, c)
		}
		clear(newConns)
		mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
}

func (d *Daemon) shutdown(
	udsServer *http.Server,
	tcpServer *http.Server,
	serveErrCh <-chan serverExit,
	remainingExits int,
	sockPath string,
) error {
	d.sessionCancel()
	d.markSyncShuttingDown()
	d.markSessionsShuttingDown()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		d.closeActiveHTTPSessions()
	}()
	go func() {
		defer wg.Done()
		d.shutdownHTTPServers(udsServer, tcpServer)
	}()
	wg.Wait()

	for range remainingExits {
		exit := <-serveErrCh
		if exit.err != nil && !errors.Is(exit.err, http.ErrServerClosed) {
			d.logger.Warn("http server exited with error",
				"func", "daemon.Daemon.shutdown",
				"server", exit.name,
				"error", exit.err,
			)
		}
	}

	return d.shutdownResources(sockPath)
}

func (d *Daemon) shutdownHTTPServers(udsServer, tcpServer *http.Server) {
	httpCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var wg sync.WaitGroup
	stopServer := func(name string, srv *http.Server) {
		if srv == nil {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := srv.Shutdown(httpCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				d.logger.Warn("http server shutdown returned error",
					"func", "daemon.Daemon.shutdown",
					"server", name,
					"error", err,
				)
				_ = srv.Close()
			}
		}()
	}

	stopServer("unix socket", udsServer)
	stopServer("loopback http", tcpServer)
	wg.Wait()
}

func (d *Daemon) shutdownResources(sockPath string) error {
	d.sessionCancel()
	d.closeActiveConns()
	d.markSyncShuttingDown()
	if !waitGroupWithTimeout(&d.sessionWG, shutdownTimeout) {
		d.logger.Warn("timed out waiting for active MCP sessions to exit on shutdown",
			"func", "daemon.Daemon.shutdownResources",
			"timeout", shutdownTimeout,
		)
	}
	d.syncWG.Wait()
	bridges := d.bridges.beginCloseAll()
	d.subHub.close()

	poolCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := d.pool.Close(poolCtx); err != nil {
		d.logger.Warn("pool close returned error",
			"func", "daemon.Daemon.shutdownResources",
			"error", err,
		)
	}
	waitClosedBridges(bridges)
	d.closeAllOAuthHandlers()

	if err := removeStaleSocket(sockPath); err != nil {
		d.logger.Warn("failed to remove unix socket on shutdown",
			"func", "daemon.Daemon.shutdownResources",
			"socket", sockPath,
			"error", err,
		)
	}
	d.cleanupHTTPToken()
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
	httpAddr, tokenPath := d.httpListenerSnapshot()
	writeJSON(w, http.StatusOK, HealthResponse{
		Status:         "ok",
		Version:        d.version,
		PID:            os.Getpid(),
		UptimeSeconds:  uptime,
		HTTPListenAddr: httpAddr,
		HTTPTokenPath:  tokenPath,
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
		status := serverStatus(view, cat, name, source, byName, lastErrors, authErrors)
		status.Unmatched = catalog.UnmatchedPatterns(cat, name, srvCfg)
		servers = append(servers, status)
	}

	for _, name := range slices.Sorted(maps.Keys(view.untrustedServers)) {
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

// serverStatus is what is known now of a server of the view.
func serverStatus(
	view effectiveView,
	cat *catalog.Catalog,
	name, source string,
	byName map[string]aggregatedPoolStatus,
	lastErrors map[string]string,
	authErrors map[string]bool,
) ServerStatus {
	srvCfg := view.cfg.Servers[name]
	poolKey := poolServerKey(view, name)
	poolSt := byName[poolKey]
	poolSt.lastError = sanitizeRepoKeyMessage(poolSt.lastError, poolKey, name)
	catStatus, catEntry := catalog.ServerIndexStatus(cat, name, srvCfg)
	return buildServerStatus(
		name,
		source,
		srvCfg,
		poolSt,
		sanitizeRepoKeyMessage(lastErrors[poolKey], poolKey, name),
		authErrors[poolKey],
		catStatus,
		catEntry,
	)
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
		d.logBadRequest(r.Context(), doorHTTP, "")
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, status, errMsg := d.execHTTPToolCall(r.Context(), req)
	if errMsg != "" {
		code := ""
		if resp != nil {
			code = resp.errorCode
		}
		writeJSON(w, status, ErrorResponse{Error: errMsg, Code: code})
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
	case errors.Is(err, resultcache.ErrResultNotFound):
		return http.StatusNotFound
	case errors.Is(err, resultcache.ErrInvalidSlice), errors.Is(err, resultcache.ErrNotJSON):
		return http.StatusBadRequest
	case errors.Is(err, resultcache.ErrSelectTimeout):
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
		LastError:   UntrustedServerMessage(name, trustStatus),
	}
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

func (d *Daemon) setServerError(poolKey, msg string, authRequired bool) {
	msg = sanitizeRepoKeyMessage(msg, poolKey, logicalServerName(poolKey))
	d.errMu.Lock()
	d.serverErrors[poolKey] = msg
	d.serverErrorAt[poolKey] = time.Now().UTC()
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
	delete(d.serverErrorAt, poolKey)
	d.errMu.Unlock()
}

func (d *Daemon) clearNonAuthError(poolKey string) {
	d.errMu.Lock()
	if !d.serverAuthErrors[poolKey] {
		delete(d.serverErrors, poolKey)
		delete(d.serverErrorAt, poolKey)
	}
	d.errMu.Unlock()
}

func (d *Daemon) clearAuthRequiredError(poolKey string) {
	d.errMu.Lock()
	if d.serverAuthErrors[poolKey] {
		delete(d.serverErrors, poolKey)
		delete(d.serverAuthErrors, poolKey)
		delete(d.serverErrorAt, poolKey)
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
			delete(d.serverErrorAt, name)
			continue
		}
		if oldSrv, hadOld := oldCfg.Servers[name]; hadOld {
			if !serverConfigToSpec(name, oldSrv).Equal(serverConfigToSpec(name, newSrv)) {
				delete(d.serverErrors, name)
				delete(d.serverAuthErrors, name)
				delete(d.serverErrorAt, name)
			}
		}
	}
}

func (d *Daemon) clearRecoveredServerErrors(cfg *config.Config, cat *catalog.Catalog) {
	if cfg == nil || cat == nil {
		return
	}
	d.errMu.Lock()
	defer d.errMu.Unlock()
	for name := range d.serverErrors {
		if isRepoPoolKey(name) || d.serverAuthErrors[name] {
			continue
		}
		srvCfg, exists := cfg.Servers[name]
		if !exists {
			continue
		}
		status, entry := catalog.ServerIndexStatus(cat, name, srvCfg)
		if status != catalog.StatusIndexed || entry == nil {
			continue
		}
		recordedAt := d.serverErrorAt[name]
		if !recordedAt.IsZero() && (entry.SyncedAt.IsZero() || entry.SyncedAt.Before(recordedAt)) {
			continue
		}
		delete(d.serverErrors, name)
		delete(d.serverAuthErrors, name)
		delete(d.serverErrorAt, name)
	}
}

func (d *Daemon) serverErrorsSnapshot() (errs map[string]string, authErrs map[string]bool) {
	d.errMu.RLock()
	defer d.errMu.RUnlock()
	return maps.Clone(d.serverErrors), maps.Clone(d.serverAuthErrors)
}

func formatAuthRequiredMessage(serverName string, srvCfg config.ServerConfig, err error) string {
	redactedURL := config.RedactURL(srvCfg.URL)
	var authErr *auth.AuthRequiredError
	if errors.As(err, &authErr) && authErr != nil {
		if srvCfg.Auth == config.AuthOAuth && authErr.Server == serverName && authErr.Hint != "" {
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
	switch srvCfg.Auth {
	case config.AuthBearer:
		if srvCfg.AuthEnv != "" {
			return "set environment variable " + srvCfg.AuthEnv
		}
		return fmt.Sprintf("configure auth_env for bearer server %q in config.toml", serverName)
	case config.AuthOAuth:
		return "run `hub login " + serverName + "`"
	default:
		return fmt.Sprintf("configure auth = \"bearer\" or \"oauth\" for server %q in config.toml", serverName)
	}
}

func formatSessionResetMessage(serverName string, err error) string {
	return fmt.Sprintf("upstream HTTP session for server %q expired and was reset (%s); retry the call to reconnect", serverName, redactServerError(err, ""))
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

func (v effectiveView) rules() guard.Policy {
	out := configPolicyToGuard(v.cfg.Policy)
	out.RepoServers = v.repoServers
	return out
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

func (d *Daemon) markSyncShuttingDown() {
	d.syncMu.Lock()
	d.syncShuttingDown = true
	d.syncMu.Unlock()
}

func addShutdownCancelMiddleware(shutdownCtx context.Context, mcpServer *mcp.Server) {
	if mcpServer == nil || shutdownCtx == nil {
		return
	}
	// go-sdk wraps the jsonrpc2 connection root context in notDone{ctx}, so
	// canceling the daemon's sessionCtx does not reach in-flight MCP handlers
	// or server-initiated Elicit calls unless we bind each request context here.
	mcpServer.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if err := shutdownCtx.Err(); err != nil {
				return nil, err
			}
			callCtx, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(shutdownCtx, cancel)
			defer func() {
				stop()
				cancel()
			}()
			return next(callCtx, method, req)
		}
	})
}

func waitGroupWithTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	if timeout <= 0 {
		wg.Wait()
		return true
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func (d *Daemon) markSessionsShuttingDown() {
	d.sessionsMu.Lock()
	d.shuttingDown = true
	d.sessionsMu.Unlock()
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
	sessions := d.takeActiveHTTPSessionsLocked()
	d.sessionsMu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
	closeHTTPSessionsConcurrently(sessions, shutdownTimeout, d.logger)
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
