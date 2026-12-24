package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const shortHashPrefixLen = 12

type syncArgs struct {
	server  string
	jsonOut bool
}

func runSync(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseSyncArgs(args, streams)
	if done {
		return code
	}

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, syncedViaDaemon, err := executeSync(sigCtx, parsed.server)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if !syncedViaDaemon {
		bestEffortReload(sigCtx, streams.stderr)
	}

	if code := writeSyncOutput(streams, report, parsed.jsonOut); code != exitOK {
		return code
	}
	if report.Failed > 0 {
		if syncedViaDaemon {
			writeString(streams.stderr, daemonEnvironmentNote)
		}
		return exitError
	}
	return exitOK
}

// daemonEnvironmentNote goes with a failed sync that a daemon did: a variable set only
// in this shell does not reach the server, and nothing else in the output says so.
const daemonEnvironmentNote = "note: the running daemon did this sync with its own environment and working folder, not this shell's; restart it after changing a variable a server needs\n"

func parseSyncArgs(args []string, streams appIO) (syncArgs, int, bool) {
	fs := newFlagSet("sync")
	jsonOut := fs.Bool("json", false, "output sync report as JSON")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printSyncUsage(streams.stdout)
			return syncArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printSyncUsage(streams.stderr)
		return syncArgs{}, exitUsage, true
	}

	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
		printSyncUsage(streams.stderr)
		return syncArgs{}, exitUsage, true
	}

	var server string
	if len(positionals) == 1 {
		server = positionals[0]
	}
	return syncArgs{
		server:  server,
		jsonOut: *jsonOut,
	}, exitOK, false
}

const tokenFlushTimeout = 5 * time.Second

// daemonReloadTimeout is how long a daemon has to answer before the sync goes on
// without it. A reload can take a while: it closes the upstreams that changed.
var daemonReloadTimeout = 15 * time.Second

func executeSync(ctx context.Context, serverFilter string) (*catalog.SyncReport, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	cfgPath, cacheDir, authDir, err := resolveSyncPaths()
	if err != nil {
		return nil, false, err
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, false, err
	}
	catPath := config.CatalogPath(cacheDir)
	existing, err := catalog.Load(catPath)
	if err != nil {
		return nil, false, err
	}

	cwd := currentWorkingDir()
	merged, err := resolveSyncRepoView(cfg, cwd, serverFilter)
	if err != nil {
		return nil, false, err
	}
	if serverFilter != "" {
		if _, isUntrusted := merged.UntrustedServers[serverFilter]; isUntrusted {
			return nil, false, errors.New(daemon.UntrustedServerMessage(serverFilter, merged.TrustStatus))
		}
		if _, known := merged.Config.Servers[serverFilter]; !known {
			return nil, false, fmt.Errorf("%w: %q", catalog.ErrServerNotFound, serverFilter)
		}
	}

	// A running daemon writes its whole catalog over catalog.json, so the sync is its
	// to do: what is saved here beside it can be lost.
	report, ok, err := tryDaemonSync(ctx, serverFilter, cwd)
	if err != nil || ok {
		return report, ok, err
	}

	tokens := auth.NewFileStore(config.TokensPath(authDir))
	defer func() {
		// A token refreshed during the sync may still be waiting to be saved.
		ctx, cancel := context.WithTimeout(context.Background(), tokenFlushTimeout)
		defer cancel()
		_ = tokens.Flush(ctx) // Flush logs what is lost
	}()
	poolOpts := pool.Options{
		Logger:     slog.New(slog.DiscardHandler),
		ClientInfo: &mcp.Implementation{Name: "mcp-hub", Version: Version},
		TokenStore: tokens,
	}

	if len(merged.RepoServers) > 0 {
		if serverFilter == "" {
			report, err := executeOfflineMergedSync(ctx, cfg, merged, existing, catPath, cwd, poolOpts)
			return report, false, err
		}
		if slices.Contains(merged.RepoServers, serverFilter) {
			report, err := executeOfflineRepoServerSync(ctx, merged.Config, merged.RepoPath, serverFilter, cwd, poolOpts)
			return report, false, err
		}
	}

	nextCat, report, err := catalog.SyncAll(ctx, cfg, existing, serverFilter, cwd, poolOpts)
	if err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := catalog.Save(catPath, nextCat); err != nil {
		return nil, false, err
	}
	return report, false, nil
}

func resolveSyncPaths() (cfgPath, cacheDir, authDir string, err error) {
	cfgPath, err = config.ConfigPath()
	if err != nil {
		return "", "", "", fmt.Errorf("resolve config path: %w", err)
	}
	cacheDir, err = config.CacheDir()
	if err != nil {
		return "", "", "", fmt.Errorf("resolve cache dir: %w", err)
	}
	authDir, err = config.AuthDir()
	if err != nil {
		return "", "", "", fmt.Errorf("resolve auth dir: %w", err)
	}
	return cfgPath, cacheDir, authDir, nil
}

func resolveSyncRepoView(global *config.Config, cwd, serverFilter string) (*config.MergedConfig, error) {
	var store *config.TrustStore
	if trustPath, err := config.DefaultTrustedPath(); err == nil {
		store = config.NewTrustStore(trustPath)
	}
	merged, err := config.ResolveRepoConfig(global, cwd, store)
	if err == nil {
		return merged, nil
	}
	// If the caller explicitly targeted a non-global server, surface the repo config error.
	if serverFilter != "" {
		if _, inGlobal := global.Servers[serverFilter]; !inGlobal {
			return nil, err
		}
	}
	return config.MergeRepoConfig(global, nil, ""), nil
}

func tryDaemonSync(ctx context.Context, serverFilter, cwd string) (*catalog.SyncReport, bool, error) {
	runtimeDir, err := config.RuntimeDir()
	if err != nil {
		return nil, false, nil
	}
	sockPath := config.SocketPath(runtimeDir)
	if _, statErr := os.Stat(sockPath); statErr != nil {
		return nil, false, nil
	}
	client := daemon.NewClient(sockPath)
	// Reload first so the daemon syncs against fresh on-disk config.toml edits.
	reloadCtx, cancel := context.WithTimeout(ctx, daemonReloadTimeout)
	defer cancel()
	if _, err := client.Reload(reloadCtx); err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if isDaemonUnreachable(err) || errors.Is(err, context.DeadlineExceeded) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("reload daemon before sync: %w", err)
	}

	report, err := client.Sync(ctx, daemon.SyncRequest{
		Server: serverFilter,
		Cwd:    cwd,
	})
	if err == nil {
		return report, true, nil
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if isDaemonUnreachable(err) {
		return nil, false, nil
	}
	return nil, false, err
}

func executeOfflineRepoServerSync(
	ctx context.Context,
	effectiveCfg *config.Config,
	repoPath, serverName, cwd string,
	poolOpts pool.Options,
) (*catalog.SyncReport, error) {
	repoPoolOpts := repoAwarePoolOptions(poolOpts, repoPath, map[string]struct{}{serverName: {}})

	// Offline repo sync runs without writing repo servers into global catalog.json.
	_, report, err := catalog.SyncAll(ctx, effectiveCfg, catalog.NewCatalog(), serverName, cwd, repoPoolOpts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return report, nil
}

func executeOfflineMergedSync(
	ctx context.Context,
	globalCfg *config.Config,
	merged *config.MergedConfig,
	existing *catalog.Catalog,
	catPath, cwd string,
	poolOpts pool.Options,
) (*catalog.SyncReport, error) {
	repoSet := make(map[string]struct{}, len(merged.RepoServers))
	for _, name := range merged.RepoServers {
		repoSet[name] = struct{}{}
	}
	mergedPoolOpts := repoAwarePoolOptions(poolOpts, merged.RepoPath, repoSet)

	syncExisting := existing.Clone()
	if syncExisting != nil {
		for name := range repoSet {
			delete(syncExisting.Servers, name)
		}
	}

	nextCat, report, err := catalog.SyncAll(ctx, merged.Config, syncExisting, "", cwd, mergedPoolOpts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Persist only global servers to global catalog.json so repo-local tools stay isolated.
	globalOnlyCat := nextCat.Clone()
	for name := range globalOnlyCat.Servers {
		if _, isGlobal := globalCfg.Servers[name]; !isGlobal {
			delete(globalOnlyCat.Servers, name)
		}
	}
	if err := catalog.Save(catPath, globalOnlyCat); err != nil {
		return nil, err
	}
	return report, nil
}

// repoAwarePoolOptions scopes offline OAuth lookups for repo servers by
// TokenStoreKey(repoPath, name) while keeping global servers on their logical
// name and preserving logical server names in user-facing auth errors.
func repoAwarePoolOptions(base pool.Options, repoPath string, repoSet map[string]struct{}) pool.Options {
	opts := base
	opts.OAuthHandlerFactory = func(spec pool.UpstreamSpec) mcpauth.OAuthHandler {
		tokenKey := spec.Name
		if _, isRepo := repoSet[spec.Name]; isRepo {
			tokenKey = daemon.TokenStoreKey(repoPath, spec.Name)
		}
		return auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
			Server:     spec.Name,
			TokenKey:   tokenKey,
			Endpoint:   spec.URL,
			Store:      opts.TokenStore,
			HTTPClient: opts.HTTPClient,
			Logger:     opts.Logger,
		})
	}
	return opts
}

func writeSyncOutput(streams appIO, report *catalog.SyncReport, jsonOut bool) int {
	if jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(report); err != nil {
			writef(streams.stderr, "error: encode sync report: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeSyncReport(streams.stdout, report); err != nil {
		writef(streams.stderr, "error: write sync report: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeSyncReport(w io.Writer, report *catalog.SyncReport) error {
	if report == nil || len(report.Servers) == 0 {
		_, err := fmt.Fprintln(w, "no servers configured")
		return err
	}
	if err := writeSyncTable(w, report.Servers); err != nil {
		return err
	}
	if err := writeSyncAuthHints(w, report.Servers); err != nil {
		return err
	}
	if err := writeSyncDrift(w, report.Servers); err != nil {
		return err
	}
	for _, srv := range report.Servers {
		writeUnmatched(w, srv.Server, srv.Unmatched)
	}
	return writeSyncCandidates(w, report.Servers)
}

type syncTableColumns struct {
	resources bool
	templates bool
	prompts   bool
	errors    bool
}

func detectSyncTableColumns(servers []catalog.ServerSyncReport) syncTableColumns {
	var cols syncTableColumns
	for _, srv := range servers {
		if srv.ResourceCount > 0 {
			cols.resources = true
		}
		if srv.ResourceTemplateCount > 0 {
			cols.templates = true
		}
		if srv.PromptCount > 0 {
			cols.prompts = true
		}
		if srv.Error != "" {
			cols.errors = true
		}
	}
	return cols
}

func writeSyncTable(w io.Writer, servers []catalog.ServerSyncReport) error {
	cols := detectSyncTableColumns(servers)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)

	headers := []string{"SERVER", "STATUS", "TOOLS", "READ/WRITE/DESTRUCTIVE"}
	if cols.resources {
		headers = append(headers, "RESOURCES")
	}
	if cols.templates {
		headers = append(headers, "TEMPLATES")
	}
	if cols.prompts {
		headers = append(headers, "PROMPTS")
	}
	headers = append(headers, "CHANGES")
	if cols.errors {
		headers = append(headers, "ERROR")
	}
	if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
		return err
	}

	row := make([]string, 0, len(headers))
	for _, srv := range servers {
		row = append(row[:0],
			srv.Server,
			srv.Status,
			strconv.Itoa(srv.ToolCount),
			formatTierCounts(srv.Tiers),
		)
		if cols.resources {
			row = append(row, strconv.Itoa(srv.ResourceCount))
		}
		if cols.templates {
			row = append(row, strconv.Itoa(srv.ResourceTemplateCount))
		}
		if cols.prompts {
			row = append(row, strconv.Itoa(srv.PromptCount))
		}
		row = append(row, formatSyncChanges(srv))
		if cols.errors {
			row = append(row, sanitizeTableError(srv.Error))
		}
		if _, err := fmt.Fprintln(tw, strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeSyncAuthHints(w io.Writer, servers []catalog.ServerSyncReport) error {
	var authServers []catalog.ServerSyncReport
	for _, srv := range servers {
		if srv.Status == catalog.SyncStatusAuthRequired {
			authServers = append(authServers, srv)
		}
	}
	if len(authServers) == 0 {
		return nil
	}

	if _, err := fmt.Fprintln(w, "\nAUTH REQUIRED:"); err != nil {
		return err
	}
	for _, srv := range authServers {
		if _, err := fmt.Fprintf(w, "  %s: %s\n", srv.Server, formatAuthRequiredHint(srv)); err != nil {
			return err
		}
	}
	return nil
}

func formatAuthRequiredHint(srv catalog.ServerSyncReport) string {
	if idx := strings.LastIndex(srv.Error, "; "); idx >= 0 {
		if hint := sanitizeTableError(srv.Error[idx+2:]); hint != "" {
			if cmd, ok := strings.CutPrefix(hint, "run `"); ok && strings.HasSuffix(cmd, "`") {
				if trimmed := strings.TrimSpace(strings.TrimSuffix(cmd, "`")); trimmed != "" {
					return "run: " + trimmed
				}
			}
			return hint
		}
	}
	if strings.Contains(srv.Error, "environment variable") {
		return sanitizeTableError(srv.Error)
	}
	return "run: hub login " + srv.Server
}

func formatTierCounts(t catalog.TierCounts) string {
	return strconv.Itoa(t.Read) + "/" + strconv.Itoa(t.Write) + "/" + strconv.Itoa(t.Destructive)
}

func formatSyncChanges(srv catalog.ServerSyncReport) string {
	var parts []string
	if srv.Added > 0 {
		parts = append(parts, "+"+strconv.Itoa(srv.Added))
	}
	if srv.Removed > 0 {
		parts = append(parts, "-"+strconv.Itoa(srv.Removed))
	}
	if len(srv.Drift) > 0 {
		parts = append(parts, "~"+strconv.Itoa(len(srv.Drift))+" drift")
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, " ")
}

func writeSyncDrift(w io.Writer, servers []catalog.ServerSyncReport) error {
	var drifts []catalog.DriftEntry
	for _, srv := range servers {
		drifts = append(drifts, srv.Drift...)
	}
	if len(drifts) == 0 {
		return nil
	}

	if _, err := fmt.Fprintln(w, "\nDRIFT WARNINGS:"); err != nil {
		return err
	}
	for _, d := range drifts {
		if _, err := fmt.Fprintln(w, formatDriftLine(d)); err != nil {
			return err
		}
	}
	return nil
}

func formatDriftLine(d catalog.DriftEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  %s (%s): ", d.ToolID, d.Kind)
	if d.OldHash != "" {
		fmt.Fprintf(&b, "hash %s -> %s", shortHash(d.OldHash), shortHash(d.NewHash))
	} else {
		fmt.Fprintf(&b, "hash %s", shortHash(d.NewHash))
	}
	if d.OldTier != "" && d.NewTier != "" {
		fmt.Fprintf(&b, ", tier %s -> %s", d.OldTier, d.NewTier)
	} else if d.NewTier != "" {
		fmt.Fprintf(&b, ", tier %s", d.NewTier)
	}
	if d.OverrideInvalidated {
		b.WriteString(" [read_only_override invalidated]")
	}
	return b.String()
}

func writeSyncCandidates(w io.Writer, servers []catalog.ServerSyncReport) error {
	var candidates []catalog.CandidateOverride
	for _, srv := range servers {
		candidates = append(candidates, srv.CandidateOverrides...)
	}
	if len(candidates) == 0 {
		return nil
	}

	if _, err := fmt.Fprintln(w, "\nCANDIDATE read_only_overrides (paste into config.toml after review):"); err != nil {
		return err
	}
	for _, c := range candidates {
		if _, err := fmt.Fprintf(w, "[[servers.%s.read_only_overrides]]\ntool = %q\ndefinition_hash = %q\n",
			formatTOMLKey(c.Server), c.Tool, c.DefinitionHash); err != nil {
			return err
		}
	}
	return nil
}

func formatTOMLKey(key string) string {
	if key == "" {
		return `""`
	}
	for i := range len(key) {
		ch := key[i]
		bare := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-'
		if !bare {
			return strconv.Quote(key)
		}
	}
	return key
}

func shortHash(h string) string {
	if len(h) > shortHashPrefixLen {
		return h[:shortHashPrefixLen]
	}
	return h
}

func printSyncUsage(w io.Writer) {
	writeString(w, `Usage: hub sync [<name>] [--json]

Options:
  --json    Output sync report as JSON
`)
}
