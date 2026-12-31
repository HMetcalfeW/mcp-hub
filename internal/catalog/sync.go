package catalog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	syncTeardownTimeout = 5 * time.Second
	syncMaxConcurrency  = 4
)

// SyncServer performs a cold introspection of a single configured upstream server
// using a dedicated short-lived pool that is torn down immediately via defer so
// zero idle upstream processes remain after sync.
func SyncServer(
	ctx context.Context,
	name string,
	srv servercfg.ServerConfig,
	policy servercfg.PolicyConfig,
	prev *ServerEntry,
	cwd string,
	poolOpts pool.Options,
) (ServerEntry, ServerSyncReport) {
	norm := srv.Normalized()
	now := time.Now().UTC()
	logger := syncLogger(poolOpts.Logger)

	if norm.Transport != servercfg.TransportStdio && norm.Transport != servercfg.TransportHTTP {
		errMsg := fmt.Sprintf("unsupported transport %q", norm.Transport)
		logger.Warn("cold sync skipped unsupported transport",
			"func", "catalog.SyncServer",
			"server", name,
			"transport", norm.Transport,
		)
		return failedSyncResult(name, norm, now, errMsg)
	}

	lists, snap, err := introspectServerSnapshot(ctx, name, norm, cwd, poolOpts, logger)
	if err != nil {
		entry, report := handleSyncAcquireError(logger, name, norm, now, err)
		report.Err = err
		return entry, report
	}

	// The cold sync is the command's and the daemon's, and this warning has
	// always gone to their global logger.
	entry := BuildServerEntryFromSnapshot(name, norm, snap, now, slog.Default())
	tiers, candidates := summarizeEntryTools(name, entry, policy.EffectiveStrictDestructive(name), norm.ReadOnlyOverrides)
	added, removed, drift := CompareDrift(name, prev, entry, policy, norm.ReadOnlyOverrides)

	logger.Info("cold sync completed",
		"func", "catalog.SyncServer",
		"server", name,
		"tools", len(entry.Tools),
		"resources", len(entry.Resources),
		"resource_templates", len(entry.ResourceTemplates),
		"prompts", len(entry.Prompts),
		"added", added,
		"removed", removed,
		"drift", len(drift),
	)

	patterns := unmatched(entry, norm)
	if len(patterns) > 0 {
		logger.Warn(UnmatchedWarning, "func", "catalog.SyncServer", "server", name, "patterns", patterns)
	}

	report := ServerSyncReport{
		Lists:                 lists,
		Unmatched:             patterns,
		Server:                name,
		Status:                SyncStatusOK,
		ToolCount:             len(entry.Tools),
		ResourceCount:         len(entry.Resources),
		ResourceTemplateCount: len(entry.ResourceTemplates),
		PromptCount:           len(entry.Prompts),
		Tiers:                 tiers,
		Added:                 added,
		Removed:               removed,
		Drift:                 drift,
		CandidateOverrides:    candidates,
	}
	return entry, report
}

func introspectServerSnapshot(
	ctx context.Context,
	name string,
	norm servercfg.ServerConfig,
	cwd string,
	poolOpts pool.Options,
	logger *slog.Logger,
) (*pool.Lists, ServerSnapshot, error) {
	spec := serverToUpstreamSpec(name, norm)
	// Keep Events nil and Fresh negative during cold sync so go-sdk never opens
	// background subscriptions/listen streams on protocol version 2026-07-28.
	poolOpts.Events, poolOpts.Fresh = nil, -1
	syncPool := pool.New(poolOpts)
	defer func() {
		// Use a fresh context so upstream process groups are still reaped when ctx cancels.
		teardownCtx, cancel := context.WithTimeout(context.Background(), syncTeardownTimeout)
		defer cancel()
		if closeErr := syncPool.Close(teardownCtx); closeErr != nil {
			logger.Warn("failed to close cold sync pool",
				"func", "catalog.introspectServerSnapshot",
				"server", name,
				"err", closeErr,
			)
		}
	}()

	sessionID := ""
	if spec.Scope == pool.ScopeSession {
		sessionID = "sync-" + name
	}

	upstream, err := syncPool.Acquire(ctx, sessionID, cwd, spec)
	if err != nil {
		return nil, ServerSnapshot{}, err
	}
	lists := upstream.Lists()
	return lists, ServerSnapshot{
		Capabilities:      SummarizeCapabilities(upstream.ServerCapabilities()),
		Tools:             lists.Tools(),
		Resources:         lists.Resources(),
		ResourceTemplates: lists.ResourceTemplates(),
		Prompts:           lists.Prompts(),
	}, nil
}

func handleSyncAcquireError(
	logger *slog.Logger,
	name string,
	norm servercfg.ServerConfig,
	now time.Time,
	err error,
) (ServerEntry, ServerSyncReport) {
	errMsg := scrubSyncError(err, norm.URL)
	if errors.Is(err, auth.ErrAuthRequired) {
		logger.Warn("cold sync requires authentication",
			"func", "catalog.SyncServer",
			"server", name,
			"err", errMsg,
		)
		return authRequiredSyncResult(name, norm, now, errMsg)
	}
	logger.Warn("cold sync failed",
		"func", "catalog.SyncServer",
		"server", name,
		"err", errMsg,
	)
	return failedSyncResult(name, norm, now, errMsg)
}

// scrubSyncError redacts userinfo, query parameters, and fragments from any URLs
// embedded in err (via *url.Error wrappers or raw serverURL references) so
// secrets in upstream URLs are never persisted to catalog.json or logs.
func scrubSyncError(err error, serverURL string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	for cur := err; cur != nil; {
		var urlErr *url.Error
		if !errors.As(cur, &urlErr) {
			break
		}
		if urlErr.URL != "" {
			msg = replaceURLInError(msg, urlErr.URL)
		}
		cur = urlErr.Err
	}
	if serverURL != "" {
		msg = replaceURLInError(msg, serverURL)
	}
	return msg
}

func replaceURLInError(msg, rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	redacted := servercfg.RedactURL(trimmed)
	if redacted == "" || redacted == rawURL {
		return msg
	}
	msg = strings.ReplaceAll(msg, strconv.Quote(rawURL), strconv.Quote(redacted))
	msg = strings.ReplaceAll(msg, rawURL, redacted)
	if trimmed != rawURL && trimmed != redacted {
		msg = strings.ReplaceAll(msg, strconv.Quote(trimmed), strconv.Quote(redacted))
		msg = strings.ReplaceAll(msg, trimmed, redacted)
	}
	return msg
}

// SyncAll cold-syncs all configured servers (or a single server when serverFilter
// is non-empty) with bounded concurrency, merges results into a cloned Catalog,
// prunes removed servers on full syncs, and returns a server-sorted SyncReport.
func SyncAll(
	ctx context.Context,
	cfg *servercfg.Config,
	existing *Catalog,
	serverFilter, cwd string,
	poolOpts pool.Options,
) (*Catalog, *SyncReport, error) {
	if cfg == nil {
		return nil, nil, errors.New("config is nil")
	}

	targets, err := resolveSyncTargets(cfg, serverFilter)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	nextCat := prepareNextCatalog(existing, cfg, serverFilter == "")
	if len(targets) == 0 {
		return nextCat, &SyncReport{
			SyncedAt: time.Now().UTC(),
			Servers:  []ServerSyncReport{},
		}, nil
	}

	entries, reports := runSyncBatch(ctx, cfg, existing, targets, cwd, poolOpts)
	// Never return a partial or wiped catalog when the caller canceled or timed out the sync.
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	failed := 0
	for i, name := range targets {
		nextCat.Servers[name] = KeepLists(nextCat.Servers[name], entries[i])
		if reports[i].Status != SyncStatusOK {
			failed++
		}
	}

	return nextCat, &SyncReport{
		SyncedAt: time.Now().UTC(),
		Servers:  reports,
		Failed:   failed,
	}, nil
}

func resolveSyncTargets(cfg *servercfg.Config, serverFilter string) ([]string, error) {
	if serverFilter == "" {
		return cfg.SortedServerNames(), nil
	}
	if _, ok := cfg.Servers[serverFilter]; !ok {
		return nil, fmt.Errorf("%w: %q", ErrServerNotFound, serverFilter)
	}
	return []string{serverFilter}, nil
}

func prepareNextCatalog(existing *Catalog, cfg *servercfg.Config, pruneRemoved bool) *Catalog {
	nextCat := existing.Clone()
	if nextCat == nil {
		nextCat = NewCatalog()
	}
	nextCat.Version = CurrentVersion
	if nextCat.Servers == nil {
		nextCat.Servers = make(map[string]ServerEntry)
	}
	if pruneRemoved {
		for name := range nextCat.Servers {
			if _, ok := cfg.Servers[name]; !ok {
				delete(nextCat.Servers, name)
			}
		}
	}
	return nextCat
}

func runSyncBatch(
	ctx context.Context,
	cfg *servercfg.Config,
	existing *Catalog,
	targets []string,
	cwd string,
	poolOpts pool.Options,
) ([]ServerEntry, []ServerSyncReport) {
	entries := make([]ServerEntry, len(targets))
	reports := make([]ServerSyncReport, len(targets))
	sem := make(chan struct{}, syncMaxConcurrency)

	var wg sync.WaitGroup
	for i, name := range targets {
		wg.Add(1)
		go func(idx int, srvName string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			if ctx.Err() != nil {
				return
			}

			var prev *ServerEntry
			if existing != nil {
				if pe, ok := existing.Servers[srvName]; ok {
					copied := cloneServerEntry(pe)
					prev = &copied
				}
			}
			entries[idx], reports[idx] = SyncServer(ctx, srvName, cfg.Servers[srvName], cfg.Policy, prev, cwd, poolOpts)
		}(i, name)
	}
	wg.Wait()
	return entries, reports
}

func serverToUpstreamSpec(name string, srv servercfg.ServerConfig) pool.UpstreamSpec {
	return pool.UpstreamSpec{
		Name:        name,
		Transport:   srv.Transport,
		Command:     srv.Command,
		Args:        slices.Clone(srv.Args),
		URL:         srv.URL,
		Auth:        srv.Auth,
		AuthEnv:     srv.AuthEnv,
		Scope:       srv.Scope,
		Env:         slices.Clone(srv.Env),
		MaxInflight: srv.MaxInflight,
	}
}

// KeepLists is what the catalog holds after a read of a server's lists: entry,
// or the lists of prev where that read failed and the settings are the same.
// They are marked stale: what a server offers after a failure is not assumed.
//
// A stale entry is what an earlier call of KeepLists made of a failed read, so
// it does not take the place of lists stored since.
func KeepLists(prev, entry ServerEntry) ServerEntry {
	failed := func(e ServerEntry) bool { return e.AuthRequired || e.LastError != "" }
	unread := failed(entry) || entry.ToolsStale
	if !unread || failed(prev) || prev.StaticConfigHash != entry.StaticConfigHash {
		return entry
	}
	kept := prev.Clone()
	kept.ToolsStale = true
	return kept
}

func authRequiredSyncResult(name string, srv servercfg.ServerConfig, syncedAt time.Time, errMsg string) (ServerEntry, ServerSyncReport) {
	entry := ServerEntry{
		Name:             name,
		StaticConfigHash: StaticConfigHash(srv),
		SyncedAt:         syncedAt,
		AuthRequired:     true,
		LastError:        errMsg,
	}
	report := ServerSyncReport{
		Server: name,
		Status: SyncStatusAuthRequired,
		Error:  errMsg,
	}
	return entry, report
}

func failedSyncResult(name string, srv servercfg.ServerConfig, syncedAt time.Time, errMsg string) (ServerEntry, ServerSyncReport) {
	entry := ServerEntry{
		Name:             name,
		StaticConfigHash: StaticConfigHash(srv),
		SyncedAt:         syncedAt,
		LastError:        errMsg,
	}
	report := ServerSyncReport{
		Server: name,
		Status: SyncStatusError,
		Error:  errMsg,
	}
	return entry, report
}

func summarizeEntryTools(
	serverName string,
	entry ServerEntry,
	strictDestructive bool,
	overrides []servercfg.ReadOnlyOverride,
) (TierCounts, []CandidateOverride) {
	var counts TierCounts
	var candidates []CandidateOverride

	for _, te := range entry.Tools {
		tier, defHash, _, _, err := ClassifyTool(te.Tool, strictDestructive, overrides)
		if err != nil {
			continue
		}
		switch tier {
		case guard.TierRead:
			counts.Read++
		case guard.TierWrite:
			counts.Write++
		case guard.TierDestructive:
			counts.Destructive++
		}
		if IsReadOnlyCandidate(te.Name, te.Tool, tier) {
			candidates = append(candidates, CandidateOverride{
				Server:         serverName,
				Tool:           te.Name,
				ToolID:         CanonicalToolID(serverName, te.Name),
				DefinitionHash: defHash,
			})
		}
	}
	return counts, candidates
}

func syncLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return logger
}
