package daemon

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

type sharedEviction struct {
	name    string
	oldSpec pool.UpstreamSpec
}

type oauthTokenState int

const (
	oauthTokenPresent oauthTokenState = iota
	oauthTokenAbsent
	oauthTokenStoreError
)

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
	d.reloadCatalogFromDisk(newCfg)

	evictions := changedSharedServers(oldCfg, newCfg)
	d.evictSharedServers(evictions)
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

func (d *Daemon) reloadCatalogFromDisk(cfg *config.Config) {
	catPath := config.CatalogPath(d.cacheDir)
	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	loaded, err := catalog.Load(catPath)
	if err != nil {
		d.logger.Warn("failed to reload catalog.json; preserving in-memory catalog",
			"func", "daemon.reloadCatalogFromDisk",
			"catalog_path", catPath,
			"error", err,
		)
		return
	}
	d.catMu.Lock()
	d.cat = loaded
	d.catMu.Unlock()
	d.clearRecoveredServerErrors(cfg, loaded)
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
		d.untrackRepoServer(rec.poolKey)
		d.clearServerError(rec.poolKey)
	}
	d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreams(repoPath, ""))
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
		newSrv, stillActive := activeRepo[rec.serverName]
		if !stillActive {
			if rec.spec.Scope == config.ScopeShared {
				if err := d.pool.EvictShared(ctx, rec.poolKey); err != nil {
					d.logger.Warn("failed to evict removed or shadowed shared repo upstream",
						"func", "daemon.reconcileTrustedRepo",
						"repo_path", repo.Path,
						"server", rec.serverName,
						"error", err,
					)
				}
				evicted = append(evicted, rec.poolKey)
			}
			d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreams(repo.Path, rec.poolKey))
			d.untrackRepoServer(rec.poolKey)
			d.clearServerError(rec.poolKey)
			continue
		}

		newSpec := serverConfigToSpec(rec.poolKey, newSrv)
		if !rec.spec.Equal(newSpec) {
			if rec.spec.Scope == config.ScopeShared {
				if err := d.pool.EvictSharedIfSpec(ctx, rec.poolKey, rec.spec); err != nil {
					d.logger.Warn("failed to evict modified shared repo upstream",
						"func", "daemon.reconcileTrustedRepo",
						"repo_path", repo.Path,
						"server", rec.serverName,
						"error", err,
					)
				}
				evicted = append(evicted, rec.poolKey)
			}
			d.closeRepoSessionUpstreams(d.detachRepoSessionUpstreamsIfSpec(repo.Path, rec.poolKey, rec.spec))
			if d.untrackRepoServerIfSpec(rec.poolKey, rec.spec) {
				d.clearServerError(rec.poolKey)
			}
			continue
		}
		d.updateTrackedRepoServer(rec.poolKey, newSrv, newSpec)
	}

	d.pruneRepoCatalog(repo.Path, activeRepo)
	return evicted
}

func (d *Daemon) reconcileOAuthOnReload(newCfg *config.Config) []string {
	runningShared := d.runningSharedPoolKeys()
	evictCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var (
		evicted           []string
		clearGlobalAuth   []string
		clearRepoAuthByRP = make(map[string][]string)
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
				"func", "daemon.reconcileOAuthOnReload",
				"server", name,
				"error", storeErr,
			)
		case oauthTokenAbsent:
			if srvCfg.Scope == config.ScopeShared {
				if ev := d.evictLoggedOutOAuth(evictCtx, name, runningShared); ev != "" {
					evicted = append(evicted, ev)
				}
			}
		}
	}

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
				"func", "daemon.reconcileOAuthOnReload",
				"server", rec.serverName,
				"error", storeErr,
			)
		case oauthTokenAbsent:
			if rec.srvCfg.Scope == config.ScopeShared {
				if ev := d.evictLoggedOutOAuth(evictCtx, rec.poolKey, runningShared); ev != "" {
					evicted = append(evicted, ev)
				}
			}
		}
	}

	if len(clearGlobalAuth) > 0 {
		d.clearCatalogAuthRequired(clearGlobalAuth)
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
