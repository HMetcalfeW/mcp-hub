package main

import (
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

	if _, err := fmt.Fprintf(streams.stdout, "added server %s (%s, scope=%s)\n", parsed.name, saved.Transport, saved.Scope); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

func parseAddArgs(args []string, streams appIO) (addArgs, int, bool) {
	beforeDash, afterDash, hasDash := splitAtDoubleDash(args)

	fs := newFlagSet("add")
	transport := fs.String("transport", config.TransportStdio, "upstream transport (stdio)")
	scope := fs.String("scope", config.ScopeSession, "upstream lifecycle scope (session|shared)")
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

	if len(positionals) == 0 {
		writeString(streams.stderr, "error: server name is required\n\n")
		printAddUsage(streams.stderr)
		return addArgs{}, exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q (use -- before the server command)\n\n", positionals[1])
		printAddUsage(streams.stderr)
		return addArgs{}, exitUsage, true
	}
	if !hasDash || len(afterDash) == 0 {
		writeString(streams.stderr, "error: command is required after --\n\n")
		printAddUsage(streams.stderr)
		return addArgs{}, exitUsage, true
	}

	var cmdArgs []string
	if len(afterDash) > 1 {
		cmdArgs = slices.Clone(afterDash[1:])
	}

	return addArgs{
		name: positionals[0],
		srv: config.ServerConfig{
			Transport:   *transport,
			Command:     afterDash[0],
			Args:        cmdArgs,
			Scope:       *scope,
			Profiles:    []string(profiles),
			Tags:        []string(tags),
			Env:         []string(envVars),
			MaxInflight: *maxInflight,
		},
	}, exitOK, false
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
	if runtimeDir, err := config.RuntimeDir(); err == nil {
		sockPath := config.SocketPath(runtimeDir)
		if _, statErr := os.Stat(sockPath); statErr == nil {
			rpcCtx, cancel := context.WithTimeout(ctx, daemonRPCClientTimeout)
			defer cancel()

			resp, err := daemon.NewClient(sockPath).Servers(rpcCtx, profile)
			if err == nil {
				return resp, nil
			}
			if !isDaemonUnreachable(err) {
				return nil, err
			}
		}
	}

	return loadStoppedServers(profile)
}

func loadStoppedServers(profile string) (*daemon.ServersResponse, error) {
	cfgPath, err := config.ConfigPath()
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, err
	}

	names := cfg.SortedServerNames()
	servers := make([]daemon.ServerStatus, 0, len(names))
	for _, name := range names {
		srv := cfg.Servers[name]
		if profile != "" && !srv.MatchesProfile(profile) {
			continue
		}
		servers = append(servers, daemon.ServerStatus{
			Name:        name,
			Transport:   srv.Transport,
			Scope:       srv.Scope,
			Profiles:    slices.Clone(srv.Profiles),
			Tags:        slices.Clone(srv.Tags),
			MaxInflight: srv.MaxInflight,
			State:       "stopped",
		})
	}
	return &daemon.ServersResponse{Servers: servers}, nil
}

func writeServersTable(w io.Writer, servers []daemon.ServerStatus) error {
	if len(servers) == 0 {
		_, err := fmt.Fprintln(w, "no servers configured")
		return err
	}

	hasErrors := false
	for _, srv := range servers {
		if srv.LastError != "" {
			hasErrors = true
			break
		}
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if hasErrors {
		if _, err := fmt.Fprintln(tw, "NAME\tTRANSPORT\tSCOPE\tSTATE\tTOOLS\tINFLIGHT\tPROFILES\tERROR"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(tw, "NAME\tTRANSPORT\tSCOPE\tSTATE\tTOOLS\tINFLIGHT\tPROFILES"); err != nil {
			return err
		}
	}

	for _, srv := range servers {
		profiles := "-"
		if len(srv.Profiles) > 0 {
			profiles = strings.Join(srv.Profiles, ",")
		}
		var err error
		if hasErrors {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%s\t%s\n",
				srv.Name, srv.Transport, srv.Scope, srv.State, srv.ToolCount, srv.Inflight, profiles, sanitizeTableError(srv.LastError))
		} else {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%s\n",
				srv.Name, srv.Transport, srv.Scope, srv.State, srv.ToolCount, srv.Inflight, profiles)
		}
		if err != nil {
			return err
		}
	}
	return tw.Flush()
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

Options:
  --transport       Upstream transport (default: stdio)
  --scope           Lifecycle scope: session or shared (default: session)
  --profile         Profile name (repeatable)
  --tag             Tag label (repeatable)
  --env             Environment variable name to forward (repeatable, session scope only)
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
