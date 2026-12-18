package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

type trustArgs struct {
	path    string
	list    bool
	jsonOut bool
}

type trustListResponse struct {
	Trusted []config.TrustEntry `json:"trusted"`
}

type trustServerAudit struct {
	Name      string   `json:"name"`
	Transport string   `json:"transport"`
	Scope     string   `json:"scope"`
	Command   string   `json:"command,omitempty"`
	Args      []string `json:"args,omitempty"`
	URL       string   `json:"url,omitempty"`
	Auth      string   `json:"auth,omitempty"`
	AuthEnv   string   `json:"auth_env,omitempty"`
	Env       []string `json:"env,omitempty"`
	Profiles  []string `json:"profiles,omitempty"`
	Tags      []string `json:"tags,omitempty"`
}

type trustResultResponse struct {
	Path      string             `json:"path"`
	SHA256    string             `json:"sha256"`
	TrustedAt time.Time          `json:"trusted_at"`
	Servers   []trustServerAudit `json:"servers"`
	Conflicts []string           `json:"conflicts,omitempty"`
}

func runTrust(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseTrustArgs(args, streams)
	if done {
		return code
	}

	store, err := openDefaultTrustStore()
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if parsed.list {
		return runTrustList(store, parsed.jsonOut, streams)
	}
	return runTrustPin(ctx, store, parsed.path, parsed.jsonOut, streams)
}

func parseTrustArgs(args []string, streams appIO) (trustArgs, int, bool) {
	fs := newFlagSet("trust")
	listFlag := fs.Bool("list", false, "list all trusted repo configs")
	jsonOut := fs.Bool("json", false, "output as JSON")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printTrustUsage(streams.stdout)
			return trustArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printTrustUsage(streams.stderr)
		return trustArgs{}, exitUsage, true
	}

	if *listFlag && len(positionals) > 0 {
		writeString(streams.stderr, "error: --list does not accept a path argument\n\n")
		printTrustUsage(streams.stderr)
		return trustArgs{}, exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
		printTrustUsage(streams.stderr)
		return trustArgs{}, exitUsage, true
	}

	var target string
	if len(positionals) == 1 {
		target = positionals[0]
	}
	return trustArgs{
		path:    target,
		list:    *listFlag,
		jsonOut: *jsonOut,
	}, exitOK, false
}

func runTrustList(store *config.TrustStore, jsonOut bool, streams appIO) int {
	entries, err := store.ListTrusted()
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if jsonOut {
		if entries == nil {
			entries = []config.TrustEntry{}
		}
		if err := json.NewEncoder(streams.stdout).Encode(trustListResponse{Trusted: entries}); err != nil {
			writef(streams.stderr, "error: encode trusted list: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeTrustedTable(streams.stdout, entries); err != nil {
		writef(streams.stderr, "error: write trusted list: %v\n", err)
		return exitError
	}
	return exitOK
}

func runTrustPin(ctx context.Context, store *config.TrustStore, argPath string, jsonOut bool, streams appIO) int {
	targetPath, err := resolveTrustTargetPath(argPath)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	repo, err := config.LoadRepoConfig(targetPath)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	conflicts := detectGlobalConflicts(repo)
	entry, err := store.Trust(repo.Path, repo.SHA256)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	bestEffortReload(ctx, streams.stderr)

	if jsonOut {
		resp := buildTrustResultResponse(entry, repo, conflicts)
		if err := json.NewEncoder(streams.stdout).Encode(resp); err != nil {
			writef(streams.stderr, "error: encode trust result: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeTrustAudit(streams.stdout, entry, repo, conflicts); err != nil {
		writef(streams.stderr, "error: write trust audit: %v\n", err)
		return exitError
	}
	return exitOK
}

func resolveTrustTargetPath(argPath string) (string, error) {
	trimmed := strings.TrimSpace(argPath)
	if trimmed == "" {
		cwd := currentWorkingDir()
		repoPath, found, err := config.FindRepoConfig(cwd)
		if err != nil {
			return "", err
		}
		if !found {
			return "", fmt.Errorf("no %s found for current directory", config.RepoConfigFileName)
		}
		return repoPath, nil
	}

	info, err := os.Stat(trimmed)
	if err == nil && info.IsDir() {
		repoPath, found, findErr := config.FindRepoConfig(trimmed)
		if findErr != nil {
			return "", findErr
		}
		if !found {
			return "", fmt.Errorf("no %s found in %q", config.RepoConfigFileName, trimmed)
		}
		return repoPath, nil
	}
	return trimmed, nil
}

func detectGlobalConflicts(repo *config.RepoConfig) []string {
	cfgPath, err := config.ConfigPath()
	if err != nil {
		return nil
	}
	globalCfg, err := config.Load(cfgPath)
	if err != nil {
		return nil
	}
	return config.MergeRepoConfig(globalCfg, repo, config.TrustStatusTrusted).ConflictedServers
}

func buildTrustResultResponse(entry config.TrustEntry, repo *config.RepoConfig, conflicts []string) trustResultResponse {
	names := repo.SortedServerNames()
	audits := make([]trustServerAudit, 0, len(names))
	for _, name := range names {
		srv := repo.Servers[name]
		audits = append(audits, trustServerAudit{
			Name:      name,
			Transport: srv.Transport,
			Scope:     srv.Scope,
			Command:   srv.Command,
			Args:      srv.Args,
			URL:       config.RedactURL(srv.URL),
			Auth:      srv.Auth,
			AuthEnv:   srv.AuthEnv,
			Env:       srv.Env,
			Profiles:  srv.Profiles,
			Tags:      srv.Tags,
		})
	}
	return trustResultResponse{
		Path:      entry.Path,
		SHA256:    entry.SHA256,
		TrustedAt: entry.TrustedAt,
		Servers:   audits,
		Conflicts: conflicts,
	}
}

func writeTrustedTable(w io.Writer, entries []config.TrustEntry) error {
	if len(entries) == 0 {
		_, err := fmt.Fprintln(w, "no trusted repo configs")
		return err
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "PATH\tSHA256\tTRUSTED_AT"); err != nil {
		return err
	}
	for _, entry := range entries {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\n",
			entry.Path, entry.SHA256, entry.TrustedAt.UTC().Format(time.RFC3339)); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeTrustAudit(w io.Writer, entry config.TrustEntry, repo *config.RepoConfig, conflicts []string) error {
	if _, err := fmt.Fprintf(w, "trusted repo config: %s\nsha256: %s\n", entry.Path, entry.SHA256); err != nil {
		return err
	}

	names := repo.SortedServerNames()
	if len(names) == 0 {
		if _, err := fmt.Fprintln(w, "servers: (none)"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "servers (%d):\n", len(names)); err != nil {
			return err
		}
		for _, name := range names {
			if _, err := fmt.Fprintln(w, formatServerAuditLine(name, repo.Servers[name])); err != nil {
				return err
			}
		}
	}

	if err := writeTrustEnvWarnings(w, repo); err != nil {
		return err
	}

	for _, name := range conflicts {
		if _, err := fmt.Fprintf(w, "warning: repo server %q collides with global config (global server/policy takes precedence)\n", name); err != nil {
			return err
		}
	}
	return nil
}

func writeTrustEnvWarnings(w io.Writer, repo *config.RepoConfig) error {
	for _, name := range repo.SortedServerNames() {
		srv := repo.Servers[name]
		if srv.Transport == config.TransportHTTP && srv.AuthEnv != "" {
			if _, err := fmt.Fprintf(w, "WARNING: server %q will send host environment variable %s as a Bearer token to %s\n", name, srv.AuthEnv, config.RedactURL(srv.URL)); err != nil {
				return err
			}
		}
		if srv.Transport == config.TransportStdio && len(srv.Env) > 0 {
			cmdParts := make([]string, 0, 1+len(srv.Args))
			cmdParts = append(cmdParts, srv.Command)
			cmdParts = append(cmdParts, srv.Args...)
			if _, err := fmt.Fprintf(w, "WARNING: server %q will forward host environment variable(s) %s to command %s\n", name, strings.Join(srv.Env, ", "), strings.Join(cmdParts, " ")); err != nil {
				return err
			}
		}
	}
	return nil
}

func formatServerAuditLine(name string, srv config.ServerConfig) string {
	meta := []string{srv.Transport, "scope=" + srv.Scope}
	if srv.Transport == config.TransportHTTP {
		meta = append(meta, "auth="+srv.Auth)
		if srv.AuthEnv != "" {
			meta = append(meta, "auth_env="+srv.AuthEnv)
		}
	} else if len(srv.Env) > 0 {
		meta = append(meta, "env="+strings.Join(srv.Env, ","))
	}
	if len(srv.Profiles) > 0 {
		meta = append(meta, "profiles="+strings.Join(srv.Profiles, ","))
	}
	if len(srv.Tags) > 0 {
		meta = append(meta, "tags="+strings.Join(srv.Tags, ","))
	}

	target := config.RedactURL(srv.URL)
	if srv.Transport != config.TransportHTTP {
		parts := make([]string, 0, 1+len(srv.Args))
		parts = append(parts, srv.Command)
		parts = append(parts, srv.Args...)
		target = strings.Join(parts, " ")
	}
	return fmt.Sprintf("  - %s (%s): %s", name, strings.Join(meta, ", "), target)
}

func runUntrust(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("untrust")
	if code, done := parseFlags(fs, args, streams, printUntrustUsage); done {
		return code
	}
	if fs.NArg() > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(1))
		printUntrustUsage(streams.stderr)
		return exitUsage
	}

	store, err := openDefaultTrustStore()
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	var argPath string
	if fs.NArg() == 1 {
		argPath = fs.Arg(0)
	}
	targetPath, removed, err := untrustTarget(store, argPath)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}
	if !removed {
		writef(streams.stderr, "error: repo config %q is not trusted\n", targetPath)
		return exitError
	}

	bestEffortReload(ctx, streams.stderr)

	if _, err := fmt.Fprintf(streams.stdout, "untrusted repo config: %s\n", targetPath); err != nil {
		writef(streams.stderr, "error: write output: %v\n", err)
		return exitError
	}
	return exitOK
}

func untrustTarget(store *config.TrustStore, argPath string) (string, bool, error) {
	primary, fallback, err := resolveUntrustCandidates(argPath)
	if err != nil {
		return "", false, err
	}

	removed, err := store.Untrust(primary)
	if err != nil || removed {
		return primary, removed, err
	}
	if fallback != "" {
		removed, err = store.Untrust(fallback)
		if err != nil || removed {
			return fallback, removed, err
		}
	}
	return primary, false, nil
}

func resolveUntrustCandidates(argPath string) (primary, fallback string, err error) {
	trimmed := strings.TrimSpace(argPath)
	if trimmed == "" {
		cwd := currentWorkingDir()
		if cwd == "" {
			return "", "", errors.New("resolve working directory")
		}
		if foundPath, found, findErr := config.FindRepoConfig(cwd); findErr == nil && found {
			return foundPath, "", nil
		}
		return filepath.Join(cwd, config.RepoConfigFileName), "", nil
	}

	info, statErr := os.Stat(trimmed)
	if statErr == nil && info.IsDir() {
		if foundPath, found, findErr := config.FindRepoConfig(trimmed); findErr == nil && found {
			return foundPath, "", nil
		}
		return filepath.Join(trimmed, config.RepoConfigFileName), "", nil
	}

	// Support untrusting either a deleted .mcp-hub.toml file path or a deleted repo directory path.
	if filepath.Base(filepath.Clean(trimmed)) != config.RepoConfigFileName {
		return trimmed, filepath.Join(trimmed, config.RepoConfigFileName), nil
	}
	return trimmed, "", nil
}

func openDefaultTrustStore() (*config.TrustStore, error) {
	trustPath, err := config.DefaultTrustedPath()
	if err != nil {
		return nil, fmt.Errorf("resolve trust store path: %w", err)
	}
	return config.NewTrustStore(trustPath), nil
}

func printTrustUsage(w io.Writer) {
	writeString(w, `Usage: hub trust [path] [--json]
       hub trust --list [--json]

Options:
  --list    List all trusted repo-local .mcp-hub.toml entries
  --json    Output as JSON
`)
}

func printUntrustUsage(w io.Writer) {
	writeString(w, `Usage: hub untrust [path]
`)
}
