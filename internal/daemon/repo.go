package daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	repoKeyPrefix     = "repo:"
	repoHashPrefixLen = 16
)

var errRepoUntrusted = errors.New("repo server is no longer trusted")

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

func globalOnlyView(cfg *config.Config) effectiveView {
	return effectiveView{
		cfg:              cfg,
		repoServers:      map[string]struct{}{},
		untrustedServers: map[string]config.ServerConfig{},
	}
}

func (v effectiveView) isRepoServer(name string) bool {
	_, ok := v.repoServers[name]
	return ok
}

func (v effectiveView) isUntrustedServer(name string) bool {
	_, ok := v.untrustedServers[name]
	return ok
}

func (d *Daemon) resolveEffectiveView(cwd string) effectiveView {
	globalCfg := d.configSnapshot()
	trimmedCwd := strings.TrimSpace(cwd)
	if trimmedCwd == "" {
		return globalOnlyView(globalCfg)
	}

	repoPath, found, err := config.FindRepoConfig(trimmedCwd)
	if err != nil {
		d.logger.Warn("ignoring unreadable repo config path; falling back to global config",
			"func", "daemon.resolveEffectiveView",
			"cwd", trimmedCwd,
			"error", err,
		)
		return globalOnlyView(globalCfg)
	}
	if !found {
		return globalOnlyView(globalCfg)
	}

	repo, err := config.LoadRepoConfig(repoPath)
	if err != nil {
		d.logger.Warn("ignoring invalid or forbidden repo config; falling back to global config",
			"func", "daemon.resolveEffectiveView",
			"cwd", trimmedCwd,
			"error", err,
		)
		return globalOnlyView(globalCfg)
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
			return globalOnlyView(globalCfg)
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
	opts.Tokens = PoolTokens(opts, view.repoPath, view.repoServers)
	return opts
}

// PoolTokens is opts.Tokens for the daemon and for the commands that connect as
// it does. A server of the repo at repoPath, one of repoServers, reads the OAuth
// sign-in of its own key, never the global one of the same name, and errors name
// the server without that key's prefix.
func PoolTokens(
	opts pool.Options, repoPath string, repoServers map[string]struct{},
) func(pool.UpstreamSpec) auth.TokenSource {
	next := opts.Tokens
	if next == nil {
		next = opts.DefaultTokens
	}
	if repoPath == "" || len(repoServers) == 0 {
		return next
	}
	return func(spec pool.UpstreamSpec) auth.TokenSource {
		if _, isRepo := repoServers[spec.Name]; isRepo && spec.Auth == pool.AuthOAuth {
			spec.Label, spec.Name = spec.Name, TokenStoreKey(repoPath, spec.Name)
		}
		return next(spec)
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

func (d *Daemon) isRepoServerCurrent(repoPath, wantRepoHash, serverName string, srvCfg config.ServerConfig) bool {
	trustedRepo, ok := d.loadTrustedRepo(repoPath)
	if !ok {
		return false
	}
	activeSrv, stillActive := d.activeTrustedRepoServer(trustedRepo, serverName)
	if !stillActive {
		return false
	}
	wantStaticHash := catalog.StaticConfigHash(srvCfg)
	if wantRepoHash != "" && strings.EqualFold(trustedRepo.SHA256, wantRepoHash) {
		return catalog.StaticConfigHash(activeSrv) == wantStaticHash
	}
	// Repo file changed and was re-trusted; server remains current only when its
	// runtime spec and static catalog hash are both unchanged.
	return catalog.StaticConfigHash(activeSrv) == wantStaticHash &&
		serverConfigToSpec(serverName, activeSrv).Equal(serverConfigToSpec(serverName, srvCfg))
}

func (d *Daemon) isRepoServerHashCurrent(repoPath, serverName, wantStaticHash string) bool {
	trustedRepo, ok := d.loadTrustedRepo(repoPath)
	if !ok {
		return false
	}
	activeSrv, stillActive := d.activeTrustedRepoServer(trustedRepo, serverName)
	return stillActive && catalog.StaticConfigHash(activeSrv) == wantStaticHash
}

func (d *Daemon) isServerConfigCurrent(view effectiveView, serverName, wantHash string) bool {
	if view.isRepoServer(serverName) {
		return d.isRepoServerHashCurrent(view.repoPath, serverName, wantHash)
	}
	latestSrv, exists := d.configSnapshot().Servers[serverName]
	return exists && catalog.StaticConfigHash(latestSrv) == wantHash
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
	defer d.repoMu.Unlock()
	d.trackRepoServerLocked(poolKey, repoPath, serverName, srvCfg, spec)
}

// trackRepoServerIfAbsent leaves a record as it is: it may be of newer settings.
func (d *Daemon) trackRepoServerIfAbsent(
	poolKey, repoPath, serverName string,
	srvCfg config.ServerConfig,
	spec pool.UpstreamSpec,
) {
	d.repoMu.Lock()
	defer d.repoMu.Unlock()
	if _, ok := d.trackedRepo[poolKey]; !ok && repoPath != "" {
		d.trackRepoServerLocked(poolKey, repoPath, serverName, srvCfg, spec)
	}
}

func (d *Daemon) trackRepoServerLocked(
	poolKey, repoPath, serverName string,
	srvCfg config.ServerConfig,
	spec pool.UpstreamSpec,
) {
	d.trackedRepo[poolKey] = trackedRepoServer{
		poolKey:    poolKey,
		repoPath:   repoPath,
		serverName: serverName,
		srvCfg:     srvCfg,
		spec:       spec.Normalized(),
	}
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
	if repoPath == "" || d.trustStore == nil {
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

func (d *Daemon) activeTrustedRepoServer(repo *config.RepoConfig, serverName string) (config.ServerConfig, bool) {
	if repo == nil {
		return config.ServerConfig{}, false
	}
	if config.ShadowsRepoServer(d.configSnapshot(), serverName) {
		return config.ServerConfig{}, false
	}
	srvCfg, ok := repo.Servers[serverName]
	if !ok {
		return config.ServerConfig{}, false
	}
	return srvCfg.Normalized(), true
}

func (d *Daemon) restoreRepoTrackingIfLive(repo *config.RepoConfig, serverName, poolKey string) {
	srvCfg, ok := d.activeTrustedRepoServer(repo, serverName)
	if !ok {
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
	if len(entries) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, entry := range entries {
		if entry.upstream == nil {
			continue
		}
		wg.Add(1)
		go func(e repoSessionEntry) {
			defer wg.Done()
			if err := e.upstream.Close(); err != nil {
				d.logger.Warn("failed to close untrusted or modified session repo upstream",
					"func", "daemon.closeRepoSessionUpstreams",
					"repo_path", e.repoPath,
					"session_id", e.sessionID,
					"server", e.serverName,
					"error", err,
				)
			}
		}(entry)
	}
	wg.Wait()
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

	return slices.Sorted(maps.Keys(seen))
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
	return slices.Sorted(maps.Keys(m))
}

type sanitizedRepoError struct {
	msg string
	err error
}

func (e *sanitizedRepoError) Error() string { return e.msg }
func (e *sanitizedRepoError) Unwrap() error { return e.err }

func sanitizeRepoKeyMessage(msg, poolKey, serverName string) string {
	if msg == "" || poolKey == "" || poolKey == serverName {
		return msg
	}
	return strings.ReplaceAll(msg, poolKey, serverName)
}

func sanitizeRepoKeyError(err error, poolKey, serverName string) error {
	if err == nil || poolKey == "" || poolKey == serverName {
		return err
	}
	raw := err.Error()
	clean := strings.ReplaceAll(raw, poolKey, serverName)
	if clean == raw {
		return err
	}
	return &sanitizedRepoError{msg: clean, err: err}
}

// UntrustedServerMessage returns the actionable error message for a repo-local
// server whose repository configuration is untrusted or changed since trust.
func UntrustedServerMessage(serverName string, status config.TrustStatus) string {
	if status == config.TrustStatusChanged {
		return fmt.Sprintf("server %q is in a repo config that changed since it was last trusted; re-run `hub trust`", serverName)
	}
	return fmt.Sprintf("server %q is defined in an untrusted repo config; run `hub trust`", serverName)
}
