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
		return exitError
	}
	return exitOK
}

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
			return nil, false, errors.New(formatUntrustedServerError(serverFilter, merged.TrustStatus))
		}
	}

	poolOpts := pool.Options{
		Logger:     slog.New(slog.DiscardHandler),
		ClientInfo: &mcp.Implementation{Name: "mcp-hub", Version: Version},
		TokenStore: auth.NewFileStore(config.TokensPath(authDir)),
	}

	if serverFilter != "" && slices.Contains(merged.RepoServers, serverFilter) {
		return executeRepoServerSync(ctx, merged.Config, merged.RepoPath, serverFilter, cwd, poolOpts)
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

func executeRepoServerSync(
	ctx context.Context,
	effectiveCfg *config.Config,
	repoPath, serverName, cwd string,
	poolOpts pool.Options,
) (*catalog.SyncReport, bool, error) {
	if runtimeDir, err := config.RuntimeDir(); err == nil {
		sockPath := config.SocketPath(runtimeDir)
		if _, statErr := os.Stat(sockPath); statErr == nil {
			report, err := daemon.NewClient(sockPath).Sync(ctx, daemon.SyncRequest{
				Server: serverName,
				Cwd:    cwd,
			})
			if err == nil {
				return report, true, nil
			}
			if !isDaemonUnreachable(err) {
				return nil, false, err
			}
		}
	}

	// Scope offline repo OAuth lookups by TokenStoreKey(repoPath, serverName)
	// so offline `hub sync` reads the same isolated key written by `hub login`.
	repoPoolOpts := poolOpts
	repoPoolOpts.OAuthHandlerFactory = func(spec pool.UpstreamSpec) mcpauth.OAuthHandler {
		return auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
			Server:     daemon.TokenStoreKey(repoPath, spec.Name),
			Endpoint:   spec.URL,
			Store:      repoPoolOpts.TokenStore,
			HTTPClient: repoPoolOpts.HTTPClient,
			Logger:     repoPoolOpts.Logger,
		})
	}

	// Offline repo sync runs without writing repo servers into global catalog.json.
	_, report, err := catalog.SyncAll(ctx, effectiveCfg, catalog.NewCatalog(), serverName, cwd, repoPoolOpts)
	if err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	// Display logical server names rather than internal repo token keys in auth errors.
	storeKey := daemon.TokenStoreKey(repoPath, serverName)
	if storeKey != serverName {
		for i := range report.Servers {
			if report.Servers[i].Error != "" {
				report.Servers[i].Error = strings.ReplaceAll(report.Servers[i].Error, storeKey, serverName)
			}
		}
	}
	return report, false, nil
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
	return writeSyncCandidates(w, report.Servers)
}

func writeSyncTable(w io.Writer, servers []catalog.ServerSyncReport) error {
	hasErrors := false
	for _, srv := range servers {
		if srv.Error != "" {
			hasErrors = true
			break
		}
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if hasErrors {
		if _, err := fmt.Fprintln(tw, "SERVER\tSTATUS\tTOOLS\tREAD/WRITE/DESTRUCTIVE\tCHANGES\tERROR"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(tw, "SERVER\tSTATUS\tTOOLS\tREAD/WRITE/DESTRUCTIVE\tCHANGES"); err != nil {
			return err
		}
	}

	for _, srv := range servers {
		tiers := formatTierCounts(srv.Tiers)
		changes := formatSyncChanges(srv)
		var err error
		if hasErrors {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\n",
				srv.Server, srv.Status, srv.ToolCount, tiers, changes, sanitizeTableError(srv.Error))
		} else {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n",
				srv.Server, srv.Status, srv.ToolCount, tiers, changes)
		}
		if err != nil {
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
	if strings.Contains(srv.Error, "environment variable") {
		if _, hint, ok := strings.Cut(srv.Error, "; "); ok && strings.TrimSpace(hint) != "" {
			return strings.TrimSpace(hint)
		}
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
