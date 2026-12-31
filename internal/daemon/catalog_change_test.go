package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// A failed save is not lost: it is logged, and the daemon goes on with what it has
// read. A sync answers it to its caller.
func TestACatalogThatCannotBeSaved(t *testing.T) {
	t.Parallel()

	srv := config.ServerConfig{
		Transport: config.TransportHTTP, URL: "http://127.0.0.1:1/mcp", Auth: config.AuthOAuth, Scope: config.ScopeShared,
	}
	cfg := config.Default()
	cfg.Servers["a"] = srv
	runtimeDir := shortTempDir(t)
	var logged lockedBuffer
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: writeTestConfig(t, runtimeDir, cfg),
		Logger:     slog.New(slog.NewTextHandler(&logged, nil)),
	})
	srv = d.configSnapshot().Servers["a"]
	view := d.resolveEffectiveView("")
	// A folder in the file's place makes every save fail.
	require.NoError(t, os.MkdirAll(config.CatalogPath(d.cacheDir), 0o700))

	d.recordAuthRequired(view, "a", srv, "sign in")
	assert.True(t, d.catalogSnapshot().Servers["a"].AuthRequired)
	assert.True(t, d.signInNeeded("a"))
	assert.Contains(t, logged.String(), "failed to persist updated catalog.json")

	require.NoError(t, d.tokenStore.Put(auth.TokenRecord{
		Server:   "a",
		Endpoint: srv.URL,
		Token:    &oauth2.Token{AccessToken: "token", Expiry: time.Now().Add(time.Hour)},
	}))
	d.reconcileOAuthOnReload(d.configSnapshot())
	assert.NotContains(t, d.catalogSnapshot().Servers, "a")
	assert.Contains(t, logged.String(), "failed to persist catalog after")

	synced := catalog.NewCatalog()
	synced.Servers["a"] = syncedEntry("a", srv, time.Now().UTC(), "tool")
	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "a", Status: catalog.SyncStatusOK}}}
	assert.Error(t, d.applySyncResult(context.Background(), view, "", synced, report))
}

// Readers hold a catalog without a lock, so a change is made to a copy.
func TestACatalogChangeLeavesTheCatalogAReaderHolds(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	view := d.resolveEffectiveView("")
	d.commitServerCatalogEntry(view, "a", syncedEntry("a", servers["a"], time.Now().UTC(), "old_tool"), "", false)
	held := d.catalogSnapshot()

	d.commitServerCatalogEntry(view, "a", syncedEntry("a", servers["a"], time.Now().UTC(), "old_tool", "new_tool"), "", false)
	assert.Len(t, held.Servers["a"].Tools, 1)
	assert.Len(t, d.catalogSnapshot().Servers["a"].Tools, 2)
}

// What was read with settings that have since changed is not stored, and says
// nothing about the server as it is now.
func TestAResultOfOlderSettingsRecordsNothing(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	view := d.resolveEffectiveView("")
	old := servers["a"]
	old.Args = append(old.Args, "--older")
	entry := syncedEntry("a", old, time.Now().UTC(), "tool")
	synced := catalog.NewCatalog()
	synced.Servers["a"] = entry
	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "a", Status: catalog.SyncStatusError, Error: "gone"}}}

	d.commitServerCatalogEntry(view, "a", entry, "gone", false)
	require.NoError(t, d.applySyncResult(context.Background(), view, "a", synced, report))

	assert.NotContains(t, d.catalogSnapshot().Servers, "a")
	assert.False(t, d.failedLately("a"), "an error of the older settings is recorded")
}

// A sync whose caller has left by the time it may write changes nothing.
func TestACanceledSyncChangesNothing(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	view := d.resolveEffectiveView("")
	synced := catalog.NewCatalog()
	synced.Servers["a"] = syncedEntry("a", servers["a"], time.Now().UTC(), "tool")
	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "a", Status: catalog.SyncStatusOK}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, d.applySyncResult(ctx, view, "", synced, report), context.Canceled)
	assert.NotContains(t, d.catalogSnapshot().Servers, "a")
}

// An empty path names no repository. It must not reach the global catalog.
func TestDeletingNoRepositoryKeepsTheGlobalCatalog(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	d.commitServerCatalogEntry(d.resolveEffectiveView(""), "a", syncedEntry("a", servers["a"], time.Now().UTC(), "tool"), "", false)

	d.deleteRepoCatalog("")
	assert.Contains(t, d.catalogSnapshot().Servers, "a")
}

// A reload that has nothing to forget, and a result that is not stored, leave the
// file alone.
func TestAnUnchangedCatalogIsNotWritten(t *testing.T) {
	t.Parallel()

	srv := config.ServerConfig{
		Transport: config.TransportHTTP, URL: "http://127.0.0.1:1/mcp", Auth: config.AuthOAuth, Scope: config.ScopeShared,
	}
	cfg := config.Default()
	cfg.Servers["a"] = srv
	runtimeDir := shortTempDir(t)
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg)})
	require.NoError(t, d.tokenStore.Put(auth.TokenRecord{
		Server:   "a",
		Endpoint: srv.URL,
		Token:    &oauth2.Token{AccessToken: "token", Expiry: time.Now().Add(time.Hour)},
	}))

	d.reconcileOAuthOnReload(d.configSnapshot())
	old := srv
	old.URL += "/older"
	d.commitServerCatalogEntry(d.resolveEffectiveView(""), "a", syncedEntry("a", old, time.Now().UTC(), "tool"), "", false)

	assert.NoFileExists(t, config.CatalogPath(d.cacheDir))
}

// A repository's server that was synced and never connected to is still one a
// reload looks at.
func TestAReloadForgetsTheSignInASyncedRepositoryServerAskedFor(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(runtimeDir)
	repoDir := createTestGitRepo(t, "synced-sign-in")
	srv := config.ServerConfig{
		Transport: config.TransportHTTP, URL: "http://127.0.0.1:1/mcp", Auth: config.AuthOAuth, Scope: config.ScopeShared,
	}
	trustRepoConfig(t, trustPath, writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"r": srv}))
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, TrustPath: trustPath})
	view := d.resolveEffectiveView(repoDir)

	synced := catalog.NewCatalog()
	synced.Servers["r"] = catalog.ServerEntry{
		Name: "r", StaticConfigHash: catalog.StaticConfigHash(view.cfg.Servers["r"]), AuthRequired: true,
	}
	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "r", Status: catalog.SyncStatusAuthRequired}}}
	require.NoError(t, d.applySyncResult(context.Background(), view, "r", synced, report))
	require.Contains(t, d.catalogForView(view).Servers, "r")

	require.NoError(t, d.tokenStore.Put(auth.TokenRecord{
		Server:   TokenStoreKey(view.repoPath, "r"),
		Endpoint: srv.URL,
		Token:    &oauth2.Token{AccessToken: "token", Expiry: time.Now().Add(time.Hour)},
	}))
	d.reconcileOAuthOnReload(d.configSnapshot())
	assert.NotContains(t, d.catalogForView(view).Servers, "r")
}

// Removals run one after another, as every change does, so none undoes another.
// A repository with nothing left has no catalog.
func TestRemovalsThatEndTogetherAllHold(t *testing.T) {
	t.Parallel()

	d, _ := syncTestDaemon(t)
	const repo = "/a/repository/.mcp-hub.toml"
	// Many tools, so that a copy takes long enough for removals to overlap.
	tools := make([]string, 100)
	for i := range tools {
		tools[i] = fmt.Sprintf("tool%d", i)
	}
	entry := syncedEntry("s", config.ServerConfig{}, time.Now().UTC(), tools...)
	// One round can pass by luck without the lock, so there are several.
	for round := range 20 {
		seeded := catalog.NewCatalog()
		for i := range 8 {
			seeded.Servers[fmt.Sprintf("s%d", i)] = entry
		}
		d.catMu.Lock()
		d.repoCats[repo] = seeded
		d.catMu.Unlock()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for name := range seeded.Servers {
			wg.Go(func() {
				<-start
				d.deleteRepoCatalogServerIfHash(repo, name, entry.StaticConfigHash)
			})
		}
		close(start)
		wg.Wait()
		d.catMu.RLock()
		left := d.repoCats[repo]
		d.catMu.RUnlock()
		require.Nil(t, left, "round %d", round)
	}
}

// Signing in to a server forgets that it asked for that, and nothing else.
func TestAReloadForgetsOnlyTheSignInThatWasMade(t *testing.T) {
	t.Parallel()

	srv := config.ServerConfig{
		Transport: config.TransportHTTP, URL: "http://127.0.0.1:1/mcp", Auth: config.AuthOAuth, Scope: config.ScopeShared,
	}
	cfg := config.Default()
	cfg.Servers["asked"], cfg.Servers["listed"], cfg.Servers["not_signed_in"] = srv, srv, srv
	runtimeDir := shortTempDir(t)
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg)})
	view := d.resolveEffectiveView("")
	d.recordAuthRequired(view, "asked", view.cfg.Servers["asked"], "sign in")
	d.recordAuthRequired(view, "not_signed_in", view.cfg.Servers["not_signed_in"], "sign in")
	d.commitServerCatalogEntry(view, "listed", syncedEntry("listed", view.cfg.Servers["listed"], time.Now().UTC(), "tool"), "", false)
	for _, name := range []string{"asked", "listed"} {
		require.NoError(t, d.tokenStore.Put(auth.TokenRecord{
			Server:   name,
			Endpoint: srv.URL,
			Token:    &oauth2.Token{AccessToken: "token", Expiry: time.Now().Add(time.Hour)},
		}))
	}

	d.reconcileOAuthOnReload(d.configSnapshot())

	assert.ElementsMatch(t, []string{"listed", "not_signed_in"}, slices.Collect(maps.Keys(d.catalogSnapshot().Servers)))
}

// Only a sync of every server drops the entry of a server that is gone.
func TestOnlyASyncOfEveryServerDropsOneThatIsGone(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	view := d.resolveEffectiveView("")
	held := catalog.NewCatalog()
	held.Servers["gone"] = catalog.ServerEntry{Name: "gone"}
	d.catMu.Lock()
	d.cat = held
	d.catMu.Unlock()

	synced := catalog.NewCatalog()
	synced.Servers["a"] = syncedEntry("a", servers["a"], time.Now().UTC(), "tool")
	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "a", Status: catalog.SyncStatusOK}}}

	require.NoError(t, d.applySyncResult(context.Background(), view, "a", synced, report))
	assert.Contains(t, d.catalogSnapshot().Servers, "gone")
	require.NoError(t, d.applySyncResult(context.Background(), view, "", synced, report))
	assert.NotContains(t, d.catalogSnapshot().Servers, "gone")
}

// Of a repository's entries only those that no longer hold are removed.
func TestOnlyTheOutdatedEntriesOfARepositoryAreRemoved(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	srv := servers["a"]
	hash := catalog.StaticConfigHash(srv)
	const repo = "/a/repository/.mcp-hub.toml"
	seeded := catalog.NewCatalog()
	seeded.Servers["same"] = catalog.ServerEntry{StaticConfigHash: hash}
	seeded.Servers["also"] = catalog.ServerEntry{StaticConfigHash: hash}
	seeded.Servers["changed"] = catalog.ServerEntry{StaticConfigHash: "older"}
	seeded.Servers["removed"] = catalog.ServerEntry{StaticConfigHash: hash}
	d.catMu.Lock()
	d.repoCats[repo] = seeded
	d.catMu.Unlock()
	names := func() []string {
		d.catMu.RLock()
		defer d.catMu.RUnlock()
		return slices.Sorted(maps.Keys(d.repoCats[repo].Servers))
	}

	d.pruneRepoCatalog(repo, map[string]config.ServerConfig{"same": srv, "also": srv, "changed": srv})
	assert.Equal(t, []string{"also", "same"}, names())

	d.deleteRepoCatalogServerIfHash(repo, "same", "older")
	assert.Equal(t, []string{"also", "same"}, names())
	d.deleteRepoCatalogServerIfHash(repo, "same", hash)
	assert.Equal(t, []string{"also"}, names())
}

// bothSynced is a daemon with the global server "a" and a repository's "r", seen
// from inside the repository, and what a sync of both has read.
func bothSynced(t *testing.T) (*Daemon, effectiveView, *catalog.Catalog, *catalog.SyncReport) {
	t.Helper()
	srv := mockUpstreamConfig(config.ScopeShared, "rich")
	opts, cwd := sameFiles(t, map[string]config.ServerConfig{"a": srv}), createTestGitRepo(t, "both-synced")
	trustRepoConfig(t, opts.TrustPath, writeRepoConfig(t, cwd, map[string]config.ServerConfig{"r": srv}))
	d := newTestDaemonDirect(t, opts)
	view := d.resolveEffectiveView(cwd)
	synced, report := catalog.NewCatalog(), &catalog.SyncReport{}
	for _, name := range []string{"a", "r"} {
		synced.Servers[name] = syncedEntry(name, view.cfg.Servers[name], time.Now().UTC(), "tool")
		report.Servers = append(report.Servers, catalog.ServerSyncReport{Server: name, Status: catalog.SyncStatusOK})
	}
	return d, view, synced, report
}

// A sync that cannot be saved is answered with the error, and nothing it read is
// used, for the global servers and for the repository's: the lists in use are what
// the next sync compares with, so it shows a changed tool again.
func TestASyncThatCannotBeSavedChangesNothing(t *testing.T) {
	t.Parallel()

	d, view, synced, report := bothSynced(t)
	require.NoError(t, d.applySyncResult(t.Context(), view, "", synced, report))
	require.NoError(t, os.Remove(config.CatalogPath(d.cacheDir)))
	require.NoError(t, os.MkdirAll(config.CatalogPath(d.cacheDir), 0o700))
	for name := range synced.Servers {
		d.setServerError(poolServerKey(view, name), "down", false)
		synced.Servers[name] = syncedEntry(name, view.cfg.Servers[name], time.Now().UTC(), "tool", "new_tool")
	}

	require.Error(t, d.applySyncResult(t.Context(), view, "", synced, report))

	for name := range synced.Servers {
		assert.Len(t, d.catalogForView(view).Servers[name].Tools, 1, name)
		assert.True(t, d.failedLately(poolServerKey(view, name)), name)
	}
}

// A sync can drop one server of a repository and store another. A reload stops
// the noted servers that the repository no longer has, so a global one is not noted.
func TestASyncInARepositoryStoresAndNotesItsServers(t *testing.T) {
	t.Parallel()

	d, view, synced, report := bothSynced(t)
	held := catalog.NewCatalog()
	held.Servers["gone"] = catalog.ServerEntry{Name: "gone"}
	d.catMu.Lock()
	d.repoCats[view.repoPath] = held
	d.catMu.Unlock()

	require.NoError(t, d.applySyncResult(t.Context(), view, "", synced, report))

	d.catMu.RLock()
	stored := slices.Collect(maps.Keys(d.repoCats[view.repoPath].Servers))
	d.catMu.RUnlock()
	assert.Equal(t, []string{"r"}, stored)
	noted := d.snapshotTrackedRepoServers()
	require.Len(t, noted, 1)
	assert.Equal(t, "r", noted[0].serverName)

	// Its failures are its own, not those of a global server of the same name.
	d.commitServerCatalogEntry(view, "r", synced.Servers["r"], "down", false)
	assert.True(t, d.failedLately(poolServerKey(view, "r")))
	assert.False(t, d.failedLately("r"))
}
