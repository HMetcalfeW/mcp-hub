package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	lazySyncTimeout     = 30 * time.Second
	lazySyncConcurrency = 4
)

type inflightSync struct {
	configHash string
	started    time.Time
	cancel     context.CancelFunc
	done       chan struct{}
	err        error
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
			writeError(w, http.StatusForbidden, UntrustedServerMessage(serverFilter, view.trustStatus))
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
	mergedRepo, repoPruned := d.cloneRepoCatalogForSync(view, latestGlobal, serverFilter)
	globalCommitted, repoCommitted := d.mergeSyncedCatalogEntries(
		view, latestGlobal, mergedGlobal, mergedRepo, syncedCat, report,
	)

	if serverFilter == "" || len(globalCommitted) > 0 {
		if err := d.commitGlobalSyncCatalog(mergedGlobal); err != nil {
			return err
		}
	}
	if view.repoPath != "" && (len(repoCommitted) > 0 || repoPruned) {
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

func isActiveTrustedRepoServer(
	globalCfg *config.Config,
	repo *config.RepoConfig,
	serverName string,
) bool {
	if repo == nil {
		return false
	}
	if globalCfg != nil && config.ShadowsRepoServer(globalCfg, serverName) {
		return false
	}
	_, ok := repo.Servers[serverName]
	return ok
}

func (d *Daemon) cloneRepoCatalogForSync(
	view effectiveView,
	latestGlobal *config.Config,
	serverFilter string,
) (*catalog.Catalog, bool) {
	if view.repoPath == "" {
		return nil, false
	}
	d.catMu.RLock()
	existingRepo := d.repoCats[view.repoPath]
	d.catMu.RUnlock()
	if existingRepo == nil {
		return catalog.NewCatalog(), false
	}
	mergedRepo := existingRepo.Clone()
	if serverFilter != "" {
		return mergedRepo, false
	}
	if latestGlobal == nil {
		latestGlobal = d.configSnapshot()
	}
	trustedRepo, repoTrusted := d.loadTrustedRepo(view.repoPath)
	pruned := false
	for name := range mergedRepo.Servers {
		if !repoTrusted || !isActiveTrustedRepoServer(latestGlobal, trustedRepo, name) {
			delete(mergedRepo.Servers, name)
			pruned = true
		}
	}
	return mergedRepo, pruned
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
			if !d.isRepoServerHashCurrent(view.repoPath, srvRep.Server, entry.StaticConfigHash) {
				continue
			}
			mergedRepo.Servers[srvRep.Server] = catalog.KeepLists(mergedRepo.Servers[srvRep.Server], entry)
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
		mergedGlobal.Servers[srvRep.Server] = catalog.KeepLists(mergedGlobal.Servers[srvRep.Server], entry)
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
	if len(mergedRepo.Servers) == 0 {
		delete(d.repoCats, view.repoPath)
	} else {
		d.repoCats[view.repoPath] = mergedRepo
	}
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
			d.pool.RetryNow(poolKey) // it answers: do not wait out an earlier failure
			d.pool.ListAgain(poolKey, srvRep.Lists)
		case catalog.SyncStatusAuthRequired:
			d.setServerError(poolKey, srvRep.Error, true)
		default:
			d.setServerError(poolKey, srvRep.Error, false)
		}
	}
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
		if view.isRepoServer(srvRep.Server) && view.repoPath != "" {
			clean = sanitizeRepoKeyMessage(clean, poolServerKey(view, srvRep.Server), srvRep.Server)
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

// updateServerCatalogTools is for a read of the tool list alone: the catalog
// keeps the resources and prompts it has.
func (d *Daemon) updateServerCatalogTools(
	view effectiveView,
	serverName string,
	srvCfg config.ServerConfig,
	tools []*mcp.Tool,
) catalog.ServerEntry {
	entry := catalog.BuildServerEntry(serverName, srvCfg, tools, time.Now().UTC(), slog.Default())
	return d.commitServerCatalogEntryWithOptions(view, serverName, entry, "", false, true)
}

func (d *Daemon) updateServerCatalogSnapshot(
	view effectiveView,
	serverName string,
	srvCfg config.ServerConfig,
	u *pool.Upstream,
) {
	if u.Scope() == pool.ScopeSession {
		d.updateServerCatalogTools(view, serverName, srvCfg, u.Tools())
		return
	}
	lists := u.Lists()
	snap := catalog.ServerSnapshot{
		Capabilities:      catalog.SummarizeCapabilities(u.ServerCapabilities()),
		Tools:             lists.Tools(),
		Resources:         lists.Resources(),
		ResourceTemplates: lists.ResourceTemplates(),
		Prompts:           lists.Prompts(),
	}
	entry := catalog.BuildServerEntryFromSnapshot(serverName, srvCfg, snap, time.Now().UTC(), slog.Default())
	d.commitServerCatalogEntry(view, serverName, entry, "", false)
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
	d.commitServerCatalogEntryWithOptions(view, serverName, entry, syncErr, isAuthErr, false)
}

func preserveCatalogPrimitives(base *catalog.Catalog, serverName string, entry catalog.ServerEntry) catalog.ServerEntry {
	if base == nil {
		return entry
	}
	prev, ok := base.Servers[serverName]
	if !ok || prev.StaticConfigHash != entry.StaticConfigHash || !prev.CapabilitiesKnown {
		return entry
	}
	cloned := prev.Clone()
	entry.Capabilities = cloned.Capabilities
	// Those from before a failure are listed again by the next listing of them.
	entry.CapabilitiesKnown = !prev.ToolsStale
	entry.Resources = cloned.Resources
	entry.ResourceTemplates = cloned.ResourceTemplates
	entry.Prompts = cloned.Prompts
	return entry
}

func (d *Daemon) commitServerCatalogEntryWithOptions(
	view effectiveView,
	serverName string,
	entry catalog.ServerEntry,
	syncErr string,
	isAuthErr bool,
	preservePrimitives bool,
) catalog.ServerEntry {
	poolKey := poolServerKey(view, serverName)

	d.catUpdateMu.Lock()
	defer d.catUpdateMu.Unlock()

	if view.isRepoServer(serverName) && view.repoPath != "" {
		return d.commitRepoServerCatalogEntryLocked(view, poolKey, serverName, entry, syncErr, isAuthErr, preservePrimitives)
	}

	latestSrv, exists := d.configSnapshot().Servers[serverName]
	if !exists || catalog.StaticConfigHash(latestSrv) != entry.StaticConfigHash {
		d.logger.Debug("skipping stale catalog commit after concurrent config reload",
			"func", "daemon.commitServerCatalogEntry",
			"server", serverName,
		)
		return entry
	}

	next := d.catalogSnapshot().Clone()
	if next == nil {
		next = catalog.NewCatalog()
	}
	if preservePrimitives {
		entry = preserveCatalogPrimitives(next, serverName, entry)
	}
	entry = catalog.KeepLists(next.Servers[serverName], entry)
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
	return entry.Clone()
}

func (d *Daemon) commitRepoServerCatalogEntryLocked(
	view effectiveView,
	poolKey, serverName string,
	entry catalog.ServerEntry,
	syncErr string,
	isAuthErr bool,
	preservePrimitives bool,
) catalog.ServerEntry {
	if !d.isRepoServerHashCurrent(view.repoPath, serverName, entry.StaticConfigHash) {
		d.logger.Debug("skipping stale repo catalog commit after repo config or trust change",
			"func", "daemon.commitServerCatalogEntry",
			"repo_path", view.repoPath,
			"server", serverName,
		)
		return entry
	}
	d.catMu.Lock()
	nextRepo := d.repoCats[view.repoPath].Clone()
	if nextRepo == nil {
		nextRepo = catalog.NewCatalog()
	}
	if preservePrimitives {
		entry = preserveCatalogPrimitives(nextRepo, serverName, entry)
	}
	entry = catalog.KeepLists(nextRepo.Servers[serverName], entry)
	nextRepo.Servers[serverName] = entry
	d.repoCats[view.repoPath] = nextRepo
	d.catMu.Unlock()

	if srvCfg, ok := view.cfg.Servers[serverName]; ok {
		d.trackRepoServer(poolKey, view.repoPath, serverName, srvCfg, serverConfigToSpec(poolKey, srvCfg))
	}
	d.updateServerErrorState(poolKey, syncErr, isAuthErr)
	return entry.Clone()
}

func (d *Daemon) updateServerErrorState(poolKey, syncErr string, isAuthErr bool) {
	if syncErr != "" {
		d.setServerError(poolKey, syncErr, isAuthErr)
		return
	}
	d.clearServerError(poolKey)
	d.pool.RetryNow(poolKey) // it answers: do not wait out an earlier failure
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
	// At the same time, so that a search waits once for the servers that failed.
	var stale sync.WaitGroup
	stale.Go(func() { d.relistStale(ctx, view, req.IDs, cwd) })
	d.ensureServersIndexed(ctx, view, targets, cwd)
	stale.Wait()
	cat := d.catalogForView(view)
	resp := catalog.SearchWithUntrusted(cat, view.cfg, view.untrustedServers, req.Profile, searchReq)
	d.markSignInNeeded(view, resp.Servers)
	return resp
}

// relistStale lists again, before their definitions are shown, the servers named
// by ids whose tools are stale.
func (d *Daemon) relistStale(ctx context.Context, view effectiveView, ids []string, cwd string) {
	cat := d.catalogForView(view)
	if cat == nil || len(ids) == 0 {
		return
	}
	names := slices.Sorted(maps.Keys(view.cfg.Servers))
	var stale []string
	for _, id := range ids {
		name, _, _, err := catalog.ResolveToolID(id, names)
		if err == nil && cat.Servers[name].ToolsStale {
			stale = append(stale, name)
		}
	}
	// A failure leaves the entry stale, and a later lookup or use lists again.
	d.ensureServersIndexedForCapabilities(ctx, view, stale, cwd)
}

// manifestCatalog is cat as the server manifest should show it: a server whose
// token was rejected reads as needing sign-in.
func (d *Daemon) manifestCatalog(view effectiveView, cat *catalog.Catalog) *catalog.Catalog {
	shown := cat.Clone()
	if shown == nil {
		return nil
	}
	_, authErrs := d.serverErrorsSnapshot()
	for name, entry := range shown.Servers {
		if authErrs[poolServerKey(view, name)] {
			entry.AuthRequired = true
			shown.Servers[name] = entry
		}
	}
	return shown
}

// markSignInNeeded shows a server whose token was rejected as needing sign-in,
// although its tools are still indexed.
func (d *Daemon) markSignInNeeded(view effectiveView, servers []catalog.ServerSummary) {
	errs, authErrs := d.serverErrorsSnapshot()
	for i := range servers {
		key := poolServerKey(view, servers[i].Name)
		if servers[i].Status == catalog.StatusIndexed && authErrs[key] {
			servers[i].Status = catalog.StatusAuthRequired
			servers[i].LastError = errs[key]
		}
	}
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

	return slices.Sorted(maps.Keys(selected))
}

// listAgainAfter is how long searches and listings leave a server alone that
// could not be listed.
const listAgainAfter = 30 * time.Second

func (d *Daemon) needsServerSync(
	view effectiveView,
	cat *catalog.Catalog,
	serverName string,
	srvCfg config.ServerConfig,
	requireCapabilities bool,
) bool {
	status, entry := catalog.ServerIndexStatus(cat, serverName, srvCfg)
	if status == catalog.StatusUnindexed {
		return true
	}
	poolKey := poolServerKey(view, serverName)
	if status == catalog.StatusIndexed {
		if !requireCapabilities || (entry.CapabilitiesKnown && !entry.ToolsStale) {
			return false
		}
		// Where lists are held, a refused sign-in is tried at each use of them.
		if d.signInNeeded(poolKey) {
			return true
		}
	}
	// A failure from before this daemon started has no time here.
	return !d.failedLately(poolKey)
}

// listFailed reports that the last read of a server's lists failed: its entry
// says why, or holds the lists read before, marked stale.
func listFailed(cat *catalog.Catalog, serverName string, srvCfg config.ServerConfig) bool {
	status, entry := catalog.ServerIndexStatus(cat, serverName, srvCfg)
	return status != catalog.StatusUnindexed && (status != catalog.StatusIndexed || entry.ToolsStale)
}

func (d *Daemon) ensureServersIndexed(
	ctx context.Context,
	view effectiveView,
	serverNames []string,
	cwd string,
) *catalog.Catalog {
	return d.ensureServersIndexedInternal(ctx, view, serverNames, cwd, false)
}

func (d *Daemon) ensureServersIndexedForCapabilities(
	ctx context.Context,
	view effectiveView,
	serverNames []string,
	cwd string,
) *catalog.Catalog {
	return d.ensureServersIndexedInternal(ctx, view, serverNames, cwd, true)
}

func (d *Daemon) ensureServersIndexedInternal(
	ctx context.Context,
	view effectiveView,
	serverNames []string,
	cwd string,
	requireCapabilities bool,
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
		if d.needsServerSync(view, cat, name, srvCfg, requireCapabilities) {
			unindexed = append(unindexed, name)
		}
	}
	if len(unindexed) == 0 {
		return cat
	}

	if len(unindexed) == 1 {
		_ = d.syncServerSingleflightInternal(ctx, view, unindexed[0], cwd, requireCapabilities)
		return d.catalogForView(view)
	}

	sem := make(chan struct{}, lazySyncConcurrency)
	var wg sync.WaitGroup
	for _, name := range unindexed {
		wg.Add(1)
		go func(srvName string) {
			defer wg.Done()
			// One that failed before is waited for briefly. Taking turns would add those waits up.
			if !listFailed(cat, srvName, view.cfg.Servers[srvName]) {
				sem <- struct{}{}
				defer func() { <-sem }()
			}
			_ = d.syncServerSingleflightInternal(ctx, view, srvName, cwd, requireCapabilities)
		}(name)
	}
	wg.Wait()
	return d.catalogForView(view)
}

func (d *Daemon) syncServerSingleflightInternal(
	ctx context.Context,
	view effectiveView,
	serverName, cwd string,
	requireCapabilities bool,
) error {
	srvCfg, ok := view.cfg.Servers[serverName]
	if !ok {
		return nil
	}
	wantHash := catalog.StaticConfigHash(srvCfg)
	poolKey := poolServerKey(view, serverName)
	failed := listFailed(d.catalogForView(view), serverName, srvCfg)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		d.syncMu.Lock()
		if d.syncShuttingDown {
			d.syncMu.Unlock()
			if err := d.sessionCtx.Err(); err != nil {
				return err
			}
			return context.Canceled
		}
		if !d.isServerConfigCurrent(view, serverName, wantHash) {
			d.syncMu.Unlock()
			return nil
		}
		if !d.needsServerSync(view, d.catalogForView(view), serverName, srvCfg, requireCapabilities) {
			d.syncMu.Unlock()
			return nil
		}
		in, running := d.syncInflight[poolKey]
		if running && in.configHash != wantHash {
			in.cancel() // a read of older settings, which nobody can use
		}
		if !running {
			readCtx, cancel := context.WithTimeout(d.sessionCtx, lazySyncTimeout)
			in = &inflightSync{
				configHash: wantHash,
				started:    time.Now(),
				cancel:     cancel,
				done:       make(chan struct{}),
			}
			d.syncInflight[poolKey] = in
			d.syncWG.Add(1)
			go d.runLazyServerSync(readCtx, view, poolKey, serverName, srvCfg, view.cfg.Policy, cwd, in)
		}
		d.syncMu.Unlock()

		// A server that failed before is waited for until relistWait after its read
		// began, so a hung one holds up one search and not each. The read goes on.
		var giveUp <-chan time.Time
		if failed {
			giveUp = time.After(time.Until(in.started.Add(relistWait)))
		}
		select {
		case <-in.done:
		case <-giveUp:
			return context.DeadlineExceeded
		case <-ctx.Done():
			return ctx.Err()
		}
		if in.configHash == wantHash {
			return in.err
		}
		// That read was of older settings: loop to read these.
	}
}

func (d *Daemon) runLazyServerSync(
	syncCtx context.Context,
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

	defer in.cancel()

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
		if view.isRepoServer(serverName) {
			clean = sanitizeRepoKeyMessage(clean, poolKey, serverName)
		}
		clean = redactServerErrorText(clean, srvCfg.URL)
		report.Error = clean
		entry.LastError = clean
	}
	d.commitServerCatalogEntry(view, serverName, entry, report.Error, isAuthErr)
	if report.Status == catalog.SyncStatusOK {
		d.pool.ListAgain(poolKey, report.Lists)
	}
	in.err = report.Err
}
