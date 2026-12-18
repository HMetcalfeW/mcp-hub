package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

const (
	daemonRPCClientTimeout = 3 * time.Second
	maxTableErrorBytes     = 200
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

type addArgs struct {
	name string
	srv  config.ServerConfig
}

type rawAddFlags struct {
	transport   string
	url         string
	auth        string
	authEnv     string
	scope       string
	maxInflight int
	profiles    []string
	tags        []string
	envVars     []string
}

func runAdd(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseAddArgs(args, streams)
	if done {
		return code
	}

	cfgPath, err := config.ConfigPath()
	if err != nil {
		writef(streams.stderr, "error: resolve config path: %v\n", err)
		return exitError
	}

	var saved config.ServerConfig
	if _, err := config.Update(cfgPath, func(cfg *config.Config) error {
		if err := cfg.AddServer(parsed.name, parsed.srv); err != nil {
			return err
		}
		saved = cfg.Servers[parsed.name]
		return nil
	}); err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	bestEffortReload(ctx, streams.stderr)

	if err := writeAddConfirmation(streams.stdout, parsed.name, saved); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeAddConfirmation(w io.Writer, name string, saved config.ServerConfig) error {
	if saved.Transport == config.TransportHTTP {
		_, err := fmt.Fprintf(w, "added server %s (%s, scope=%s, auth=%s)\n", name, saved.Transport, saved.Scope, saved.Auth)
		return err
	}
	_, err := fmt.Fprintf(w, "added server %s (%s, scope=%s)\n", name, saved.Transport, saved.Scope)
	return err
}

func parseAddArgs(args []string, streams appIO) (addArgs, int, bool) {
	beforeDash, afterDash, hasDash := splitAtDoubleDash(args)

	fs := newFlagSet("add")
	transport := fs.String("transport", "", "upstream transport (stdio|http)")
	urlFlag := fs.String("url", "", "remote MCP endpoint URL (implies --transport http)")
	authFlag := fs.String("auth", "", "HTTP auth mode (none|bearer|oauth)")
	authEnvFlag := fs.String("auth-env", "", "environment variable name for bearer auth token")
	scope := fs.String("scope", "", "upstream lifecycle scope (session|shared)")
	maxInflight := fs.Int("max-inflight", 0, "maximum concurrent tool calls (default: 8)")
	var profiles, tags, envVars stringSliceFlag
	fs.Var(&profiles, "profile", "profile name (repeatable)")
	fs.Var(&tags, "tag", "tag label (repeatable)")
	fs.Var(&envVars, "env", "forwarded environment variable name (repeatable)")

	positionals, err := parseInterspersedFlags(fs, beforeDash)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printAddUsage(streams.stdout)
			return addArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printAddUsage(streams.stderr)
		return addArgs{}, exitUsage, true
	}

	if code, failed := validateAddPositionals(positionals, streams); failed {
		return addArgs{}, code, true
	}

	flags := rawAddFlags{
		transport:   strings.TrimSpace(*transport),
		url:         strings.TrimSpace(*urlFlag),
		auth:        strings.TrimSpace(*authFlag),
		authEnv:     *authEnvFlag,
		scope:       strings.TrimSpace(*scope),
		maxInflight: *maxInflight,
		profiles:    []string(profiles),
		tags:        []string(tags),
		envVars:     []string(envVars),
	}
	// Reject '=' in --auth-env up front without echoing the secret portion regardless of other flags.
	if key, _, hasEq := strings.Cut(flags.authEnv, "="); hasEq {
		writef(streams.stderr, "error: auth_env for %q must be a variable name only (no '=')\n", key)
		return addArgs{}, exitError, true
	}

	srv, code, failed := buildAddServerConfig(flags, afterDash, hasDash, streams)
	if failed {
		return addArgs{}, code, true
	}
	return addArgs{name: positionals[0], srv: srv}, exitOK, false
}

func validateAddPositionals(positionals []string, streams appIO) (int, bool) {
	if len(positionals) == 0 {
		writeString(streams.stderr, "error: server name is required\n\n")
		printAddUsage(streams.stderr)
		return exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q (use -- before the server command)\n\n", positionals[1])
		printAddUsage(streams.stderr)
		return exitUsage, true
	}
	return exitOK, false
}

func buildAddServerConfig(flags rawAddFlags, afterDash []string, hasDash bool, streams appIO) (config.ServerConfig, int, bool) {
	transport := flags.transport
	if transport == "" {
		if flags.url != "" {
			transport = config.TransportHTTP
		} else {
			transport = config.TransportStdio
		}
	}

	srv := config.ServerConfig{
		Transport:   transport,
		URL:         flags.url,
		Auth:        flags.auth,
		AuthEnv:     flags.authEnv,
		Scope:       flags.scope,
		Profiles:    flags.profiles,
		Tags:        flags.tags,
		Env:         flags.envVars,
		MaxInflight: flags.maxInflight,
	}

	switch transport {
	case config.TransportStdio:
		if flags.url != "" {
			writeString(streams.stderr, "error: --url cannot be used with --transport stdio\n\n")
			printAddUsage(streams.stderr)
			return config.ServerConfig{}, exitUsage, true
		}
		if !hasDash || len(afterDash) == 0 {
			writeString(streams.stderr, "error: command is required after --\n\n")
			printAddUsage(streams.stderr)
			return config.ServerConfig{}, exitUsage, true
		}
		srv.Command = afterDash[0]
		if len(afterDash) > 1 {
			srv.Args = slices.Clone(afterDash[1:])
		}
		if srv.Scope == "" {
			srv.Scope = config.ScopeSession
		}
	case config.TransportHTTP:
		if hasDash || len(afterDash) > 0 {
			writeString(streams.stderr, "error: http server must not specify a command after --\n\n")
			printAddUsage(streams.stderr)
			return config.ServerConfig{}, exitUsage, true
		}
		if flags.url == "" {
			writeString(streams.stderr, "error: --url is required for http transport\n\n")
			printAddUsage(streams.stderr)
			return config.ServerConfig{}, exitUsage, true
		}
		if srv.Scope == "" {
			srv.Scope = config.ScopeShared
		}
	}
	return srv, exitOK, false
}

// parseInterspersedFlags allows positional arguments (such as the server name
// in `hub add`) to appear either before or after flags while preserving stdlib
// flag parsing semantics.
func parseInterspersedFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var positionals []string
	rem := args
	for len(rem) > 0 {
		if err := fs.Parse(rem); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			break
		}
		positionals = append(positionals, rest[0])
		rem = rest[1:]
	}
	return positionals, nil
}

func splitAtDoubleDash(args []string) (before, after []string, found bool) {
	for i, arg := range args {
		if arg == "--" {
			return args[:i], args[i+1:], true
		}
	}
	return args, nil, false
}

func runRm(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("rm")
	if code, done := parseFlags(fs, args, streams, printRmUsage); done {
		return code
	}
	if fs.NArg() != 1 {
		writeString(streams.stderr, "error: exactly one server name is required\n\n")
		printRmUsage(streams.stderr)
		return exitUsage
	}

	name := fs.Arg(0)
	cfgPath, err := config.ConfigPath()
	if err != nil {
		writef(streams.stderr, "error: resolve config path: %v\n", err)
		return exitError
	}

	if _, err := config.Update(cfgPath, func(cfg *config.Config) error {
		return cfg.RemoveServer(name)
	}); err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	bestEffortReload(ctx, streams.stderr)

	if _, err := fmt.Fprintf(streams.stdout, "removed server %s\n", name); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

func runLs(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("ls")
	jsonOut := fs.Bool("json", false, "output server list as JSON")
	profileFlag := fs.String("profile", "", "filter servers matching profile")

	if code, done := parseFlags(fs, args, streams, printLsUsage); done {
		return code
	}
	if fs.NArg() > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(0))
		printLsUsage(streams.stderr)
		return exitUsage
	}

	profile := strings.TrimSpace(*profileFlag)
	resp, err := queryServers(ctx, profile)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if *jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(resp); err != nil {
			writef(streams.stderr, "error: encode servers: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeServersTable(streams.stdout, resp.Servers); err != nil {
		writef(streams.stderr, "error: write server table: %v\n", err)
		return exitError
	}
	return exitOK
}

func queryServers(ctx context.Context, profile string) (*daemon.ServersResponse, error) {
	cwd := currentWorkingDir()
	if runtimeDir, err := config.RuntimeDir(); err == nil {
		sockPath := config.SocketPath(runtimeDir)
		if _, statErr := os.Stat(sockPath); statErr == nil {
			rpcCtx, cancel := context.WithTimeout(ctx, daemonRPCClientTimeout)
			defer cancel()

			resp, err := daemon.NewClient(sockPath).ServersForCwd(rpcCtx, profile, cwd)
			if err == nil {
				return resp, nil
			}
			if !isDaemonUnreachable(err) {
				return nil, err
			}
		}
	}

	return loadStoppedServers(profile, cwd)
}

func loadStoppedServers(profile, cwd string) (*daemon.ServersResponse, error) {
	cfgPath, err := config.ConfigPath()
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, err
	}

	merged := resolveOfflineRepoView(cfg, cwd)
	repoSet := make(map[string]struct{}, len(merged.RepoServers))
	for _, name := range merged.RepoServers {
		repoSet[name] = struct{}{}
	}
	cat := loadCatalogBestEffort()

	servers := make([]daemon.ServerStatus, 0, len(merged.Config.Servers)+len(merged.UntrustedServers))
	for _, name := range merged.Config.SortedServerNames() {
		srv := merged.Config.Servers[name]
		if profile != "" && !srv.MatchesProfile(profile) {
			continue
		}
		_, isRepo := repoSet[name]
		servers = append(servers, buildOfflineServerStatus(name, srv, isRepo, cat))
	}

	for name, srv := range merged.UntrustedServers {
		if profile != "" && !srv.MatchesProfile(profile) {
			continue
		}
		servers = append(servers, daemon.ServerStatus{
			Name:        name,
			Transport:   srv.Transport,
			URL:         config.RedactURL(srv.URL),
			Auth:        srv.Auth,
			Scope:       srv.Scope,
			Source:      "repo",
			Profiles:    slices.Clone(srv.Profiles),
			Tags:        slices.Clone(srv.Tags),
			MaxInflight: srv.MaxInflight,
			State:       daemon.StateUntrusted,
			LastError:   formatUntrustedServerError(name, merged.TrustStatus),
		})
	}

	slices.SortFunc(servers, func(a, b daemon.ServerStatus) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return &daemon.ServersResponse{Servers: servers}, nil
}

func buildOfflineServerStatus(name string, srv config.ServerConfig, isRepo bool, cat *catalog.Catalog) daemon.ServerStatus {
	source := "global"
	if isRepo {
		source = "repo"
	}
	redactedURL := config.RedactURL(srv.URL)
	st := daemon.ServerStatus{
		Name:        name,
		Transport:   srv.Transport,
		URL:         redactedURL,
		Auth:        srv.Auth,
		Scope:       srv.Scope,
		Source:      source,
		Profiles:    slices.Clone(srv.Profiles),
		Tags:        slices.Clone(srv.Tags),
		MaxInflight: srv.MaxInflight,
		State:       "stopped",
	}
	// Global catalog.json never stores repo-local servers; check auth_required only for global servers.
	if !isRepo && cat != nil {
		if status, entry := catalog.ServerIndexStatus(cat, name, srv); status == catalog.StatusAuthRequired {
			st.State = daemon.StateAuthRequired
			if entry != nil {
				st.LastError = redactRawURLInText(entry.LastError, srv.URL, redactedURL)
			}
		}
	}
	return st
}

func redactRawURLInText(text, rawURL, redactedURL string) string {
	if text == "" || rawURL == "" || rawURL == redactedURL {
		return text
	}
	return strings.ReplaceAll(text, rawURL, redactedURL)
}

func resolveOfflineRepoView(global *config.Config, cwd string) *config.MergedConfig {
	var store *config.TrustStore
	if trustPath, err := config.DefaultTrustedPath(); err == nil {
		store = config.NewTrustStore(trustPath)
	}
	merged, err := config.ResolveRepoConfig(global, cwd, store)
	if err != nil {
		// Mirror daemon.resolveEffectiveView: invalid/forbidden repo config falls back to global.
		return config.MergeRepoConfig(global, nil, "")
	}
	return merged
}

func loadCatalogBestEffort() *catalog.Catalog {
	cacheDir, err := config.CacheDir()
	if err != nil {
		return nil
	}
	cat, err := catalog.Load(config.CatalogPath(cacheDir))
	if err != nil {
		return nil
	}
	return cat
}

func formatUntrustedServerError(serverName string, status config.TrustStatus) string {
	if status == config.TrustStatusChanged {
		return fmt.Sprintf("server %q is in a repo config that changed since it was last trusted; re-run `hub trust`", serverName)
	}
	return fmt.Sprintf("server %q is defined in an untrusted repo config; run `hub trust`", serverName)
}

func currentWorkingDir() string {
	cwd, err := os.Getwd()
	if err != nil {
		return ""
	}
	return cwd
}

func writeServersTable(w io.Writer, servers []daemon.ServerStatus) error {
	if len(servers) == 0 {
		_, err := fmt.Fprintln(w, "no servers configured")
		return err
	}

	hasErrors, hasRepoSource := inspectServerTableColumns(servers)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if err := writeServersHeader(tw, hasRepoSource, hasErrors); err != nil {
		return err
	}
	for _, srv := range servers {
		if err := writeServerRow(tw, srv, hasRepoSource, hasErrors); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func inspectServerTableColumns(servers []daemon.ServerStatus) (hasErrors, hasRepoSource bool) {
	for _, srv := range servers {
		if srv.LastError != "" {
			hasErrors = true
		}
		if srv.Source == "repo" {
			hasRepoSource = true
		}
	}
	return hasErrors, hasRepoSource
}

func writeServersHeader(w io.Writer, hasRepoSource, hasErrors bool) error {
	cols := []string{"NAME", "TRANSPORT", "SCOPE"}
	if hasRepoSource {
		cols = append(cols, "SOURCE")
	}
	cols = append(cols, "STATE", "TOOLS", "INFLIGHT", "PROFILES")
	if hasErrors {
		cols = append(cols, "ERROR")
	}
	_, err := fmt.Fprintln(w, strings.Join(cols, "\t"))
	return err
}

func writeServerRow(w io.Writer, srv daemon.ServerStatus, hasRepoSource, hasErrors bool) error {
	profiles := "-"
	if len(srv.Profiles) > 0 {
		profiles = strings.Join(srv.Profiles, ",")
	}
	source := srv.Source
	if source == "" {
		source = "global"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s\t%s\t%s", srv.Name, srv.Transport, srv.Scope)
	if hasRepoSource {
		fmt.Fprintf(&b, "\t%s", source)
	}
	fmt.Fprintf(&b, "\t%s\t%d\t%d\t%s", srv.State, srv.ToolCount, srv.Inflight, profiles)
	if hasErrors {
		fmt.Fprintf(&b, "\t%s", sanitizeTableError(srv.LastError))
	}
	_, err := fmt.Fprintln(w, b.String())
	return err
}

// sanitizeTableError collapses embedded whitespace (including \r, \n, and \t)
// into single spaces and bounds length on a UTF-8 boundary so multi-line errors
// never corrupt tabwriter column alignment.
func sanitizeTableError(raw string) string {
	collapsed := strings.Join(strings.Fields(raw), " ")
	if len(collapsed) <= maxTableErrorBytes {
		return collapsed
	}
	const suffix = "..."
	end := maxTableErrorBytes - len(suffix)
	for end > 0 && !utf8.RuneStart(collapsed[end]) {
		end--
	}
	return collapsed[:end] + suffix
}

func bestEffortReload(ctx context.Context, stderr io.Writer) {
	runtimeDir, err := config.RuntimeDir()
	if err != nil {
		return
	}
	sockPath := config.SocketPath(runtimeDir)
	if _, err := os.Stat(sockPath); err != nil {
		return
	}

	rpcCtx, cancel := context.WithTimeout(ctx, daemonRPCClientTimeout)
	defer cancel()

	if _, err := daemon.NewClient(sockPath).Reload(rpcCtx); err != nil && !isDaemonUnreachable(err) {
		writef(stderr, "warning: daemon reload failed: %v\n", err)
	}
}

func isDaemonUnreachable(err error) bool {
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func printAddUsage(w io.Writer) {
	writeString(w, `Usage: hub add <name> [options] -- <cmd> [args...]
       hub add <name> --url <url> [--auth none|bearer|oauth] [--auth-env <VAR>] [options]

Options:
  --transport       Upstream transport: stdio or http (auto-inferred as http when --url is set)
  --url             Remote MCP endpoint URL (https:// or loopback http://)
  --auth            HTTP auth mode: none, bearer, or oauth (default: none)
  --auth-env        Environment variable name holding Bearer token (--auth bearer only)
  --scope           Lifecycle scope: session or shared (default: session for stdio, shared for http)
  --profile         Profile name (repeatable)
  --tag             Tag label (repeatable)
  --env             Environment variable name to forward (repeatable, stdio session scope only)
  --max-inflight    Maximum concurrent tool calls (default: 8)
`)
}

func printRmUsage(w io.Writer) {
	writeString(w, `Usage: hub rm <name>
`)
}

func printLsUsage(w io.Writer) {
	writeString(w, `Usage: hub ls [--json] [--profile <name>]

Options:
  --json       Output server list as JSON
  --profile    Filter servers active for the given profile
`)
}
