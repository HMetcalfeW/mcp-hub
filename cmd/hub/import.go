package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/BurntSushi/toml"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

const maxImportFileBytes = 8 << 20 // 8 MiB

var (
	importEnvNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	importValidSources   = []string{"claude", "cursor", "codex"}
)

type importArgs struct {
	from     []string
	filePath string
	dryRun   bool
	jsonOut  bool
}

type importTarget struct {
	kind            string
	path            string
	explicit        bool
	includeProjects bool
}

type importSource struct {
	Kind string `json:"kind"`
	Path string `json:"path"`
}

type importedServer struct {
	Name      string   `json:"name"`
	Source    string   `json:"source"`
	Transport string   `json:"transport"`
	Scope     string   `json:"scope"`
	Command   string   `json:"command,omitempty"`
	Args      []string `json:"args,omitempty"`
	URL       string   `json:"url,omitempty"`
	Auth      string   `json:"auth,omitempty"`
	AuthEnv   string   `json:"auth_env,omitempty"`
	Env       []string `json:"env,omitempty"`
}

type skippedServer struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	Reason string `json:"reason"`
}

type importReport struct {
	DryRun   bool             `json:"dry_run"`
	Sources  []importSource   `json:"sources"`
	Imported []importedServer `json:"imported"`
	Skipped  []skippedServer  `json:"skipped"`
	Warnings []string         `json:"warnings,omitempty"`
}

type rawImportEntry struct {
	name              string
	sourceLabel       string
	command           string
	args              []string
	envNames          []string
	envAllowlist      []string
	url               string
	bearerTokenEnvVar string
	headers           map[string]string
	envHTTPHeaders    map[string]string
	disabled          bool
}

type pendingImport struct {
	name   string
	srv    config.ServerConfig
	record importedServer
}

type jsonMCPFile struct {
	MCPServers map[string]jsonMCPServer     `json:"mcpServers"`
	Projects   map[string]jsonClaudeProject `json:"projects"`
}

type jsonClaudeProject struct {
	MCPServers map[string]jsonMCPServer `json:"mcpServers"`
}

type jsonMCPServer struct {
	Type      string         `json:"type"`
	Command   string         `json:"command"`
	Args      []string       `json:"args"`
	Env       map[string]any `json:"env"`
	URL       string         `json:"url"`
	ServerURL string         `json:"serverUrl"`
	Headers   map[string]any `json:"headers"`
	Disabled  bool           `json:"disabled"`
}

type codexConfigFile struct {
	MCPServers map[string]codexMCPServer `toml:"mcp_servers"`
}

type codexMCPServer struct {
	Command           string            `toml:"command"`
	Args              []string          `toml:"args"`
	Env               map[string]any    `toml:"env"`
	EnvVars           []string          `toml:"env_vars"`
	URL               string            `toml:"url"`
	BearerTokenEnvVar string            `toml:"bearer_token_env_var"`
	HTTPHeaders       map[string]string `toml:"http_headers"`
	EnvHTTPHeaders    map[string]string `toml:"env_http_headers"`
	Enabled           *bool             `toml:"enabled"`
}

func runImport(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseImportArgs(args, streams)
	if done {
		return code
	}

	cfgPath, err := config.ConfigPath()
	if err != nil {
		writef(streams.stderr, "error: resolve config path: %v\n", err)
		return exitError
	}
	existingCfg, err := config.Load(cfgPath)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	report, pending, err := planImport(parsed, existingCfg)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if !parsed.dryRun && len(pending) > 0 {
		sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()

		if err := persistImportedServers(cfgPath, pending, report); err != nil {
			writef(streams.stderr, "error: %v\n", err)
			return exitError
		}
		if len(report.Imported) > 0 {
			bestEffortReload(sigCtx, streams.stderr)
		}
	}

	return writeImportOutput(streams, report, parsed.jsonOut)
}

func parseImportArgs(args []string, streams appIO) (importArgs, int, bool) {
	fs := newFlagSet("import")
	fromFlag := fs.String("from", "", "comma-separated sources to scan (claude,cursor,codex)")
	fileFlag := fs.String("file", "", "explicit source config file path")
	dryRun := fs.Bool("dry-run", false, "preview import without modifying config.toml")
	jsonOut := fs.Bool("json", false, "output import report as JSON")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printImportUsage(streams.stdout)
			return importArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printImportUsage(streams.stderr)
		return importArgs{}, exitUsage, true
	}
	if len(positionals) > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[0])
		printImportUsage(streams.stderr)
		return importArgs{}, exitUsage, true
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	return validateImportFlags(visited, *fromFlag, *fileFlag, *dryRun, *jsonOut, streams)
}

func validateImportFlags(
	visited map[string]bool,
	rawFrom, rawFile string,
	dryRun, jsonOut bool,
	streams appIO,
) (importArgs, int, bool) {
	var sources []string
	if visited["from"] {
		var err error
		sources, err = parseFromSources(rawFrom)
		if err != nil {
			writef(streams.stderr, "error: %v\n\n", err)
			printImportUsage(streams.stderr)
			return importArgs{}, exitUsage, true
		}
	}

	filePath := strings.TrimSpace(rawFile)
	if visited["file"] && filePath == "" {
		writeString(streams.stderr, "error: --file must not be empty\n\n")
		printImportUsage(streams.stderr)
		return importArgs{}, exitUsage, true
	}
	if filePath != "" && len(sources) > 1 {
		writeString(streams.stderr, "error: --file accepts at most one --from source\n\n")
		printImportUsage(streams.stderr)
		return importArgs{}, exitUsage, true
	}

	return importArgs{
		from:     sources,
		filePath: filePath,
		dryRun:   dryRun,
		jsonOut:  jsonOut,
	}, exitOK, false
}

func parseFromSources(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("--from must specify at least one source (claude, cursor, or codex)")
	}

	seen := make(map[string]struct{})
	var out []string
	for part := range strings.SplitSeq(trimmed, ",") {
		src := strings.ToLower(strings.TrimSpace(part))
		if !slices.Contains(importValidSources, src) {
			return nil, fmt.Errorf("unknown --from source %q (supported: claude, cursor, codex)", src)
		}
		if _, dup := seen[src]; dup {
			continue
		}
		seen[src] = struct{}{}
		out = append(out, src)
	}
	return out, nil
}

func planImport(parsed importArgs, existingCfg *config.Config) (*importReport, []pendingImport, error) {
	cwd := currentWorkingDir()
	home, _ := os.UserHomeDir()

	targets, err := resolveImportTargets(parsed, home)
	if err != nil {
		return nil, nil, err
	}

	report := &importReport{
		DryRun:   parsed.dryRun,
		Sources:  []importSource{},
		Imported: []importedServer{},
		Skipped:  []skippedServer{},
	}

	existingNames := make(map[string]struct{}, len(existingCfg.Servers))
	for name := range existingCfg.Servers {
		existingNames[name] = struct{}{}
	}
	seenImported := make(map[string]struct{})
	var pending []pendingImport

	for _, target := range targets {
		entries, found, err := loadImportTarget(target, cwd)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			continue
		}
		report.Sources = append(report.Sources, importSource{Kind: target.kind, Path: target.path})
		for _, raw := range entries {
			if item, ok := processImportEntry(raw, existingNames, seenImported, report); ok {
				pending = append(pending, item)
			}
		}
	}
	return report, pending, nil
}

func resolveImportTargets(parsed importArgs, home string) ([]importTarget, error) {
	if parsed.filePath != "" {
		kind, err := resolveExplicitFileKind(parsed.filePath, parsed.from)
		if err != nil {
			return nil, err
		}
		return []importTarget{{
			kind:            kind,
			path:            parsed.filePath,
			explicit:        true,
			includeProjects: kind != "codex",
		}}, nil
	}

	sources := parsed.from
	if len(sources) == 0 {
		sources = importValidSources
	}

	var targets []importTarget
	seenPaths := make(map[string]struct{})
	addCandidate := func(t importTarget) {
		key := canonicalComparePath(t.path)
		if _, dup := seenPaths[key]; dup {
			return
		}
		seenPaths[key] = struct{}{}
		targets = append(targets, t)
	}

	for _, src := range sources {
		for _, t := range defaultTargetsForSource(src, home) {
			addCandidate(t)
		}
	}
	return targets, nil
}

func resolveExplicitFileKind(filePath string, from []string) (string, error) {
	if len(from) == 1 {
		return from[0], nil
	}
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".toml":
		return "codex", nil
	case ".json":
		return "json", nil
	default:
		return "", fmt.Errorf("cannot infer format for %q; specify --from claude|cursor|codex", filePath)
	}
}

// defaultTargetsForSource returns only user-owned home configs; repo-controlled
// project files (.mcp.json, .cursor/mcp.json, .codex/config.toml) are never
// auto-imported into global config.toml without an explicit --file flag.
func defaultTargetsForSource(src, home string) []importTarget {
	if home == "" {
		return nil
	}
	switch src {
	case "claude":
		return []importTarget{{kind: "claude", path: filepath.Join(home, ".claude.json"), includeProjects: true}}
	case "cursor":
		return []importTarget{{kind: "cursor", path: filepath.Join(home, ".cursor", "mcp.json")}}
	case "codex":
		return []importTarget{{kind: "codex", path: filepath.Join(home, ".codex", "config.toml")}}
	default:
		return nil
	}
}

func loadImportTarget(target importTarget, cwd string) ([]rawImportEntry, bool, error) {
	data, found, err := readBoundedImportFile(target.path, target.explicit)
	if err != nil || !found {
		return nil, found, err
	}
	if target.kind == "codex" {
		entries, err := parseCodexConfig(data, target.kind)
		if err != nil {
			return nil, true, fmt.Errorf("parse %s: %w", target.path, err)
		}
		return entries, true, nil
	}
	entries, err := parseJSONMCPConfig(data, target.kind, target.includeProjects, cwd)
	if err != nil {
		return nil, true, fmt.Errorf("parse %s: %w", target.path, err)
	}
	return entries, true, nil
}

func readBoundedImportFile(path string, explicit bool) ([]byte, bool, error) {
	//nolint:gosec // G304: import config paths are known local client configs or explicit user --file paths
	f, err := os.Open(path)
	if err != nil {
		if !explicit && errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxImportFileBytes+1))
	if err != nil {
		return nil, true, fmt.Errorf("read %q: %w", path, err)
	}
	if len(data) > maxImportFileBytes {
		return nil, true, fmt.Errorf("file %q exceeds %d byte limit", path, maxImportFileBytes)
	}
	return data, true, nil
}

func parseJSONMCPConfig(data []byte, kind string, includeProjects bool, cwd string) ([]rawImportEntry, error) {
	var doc jsonMCPFile
	if err := json.Unmarshal(bytes.TrimSpace(data), &doc); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	var entries []rawImportEntry
	if includeProjects && cwd != "" && len(doc.Projects) > 0 {
		wantPath := canonicalComparePath(cwd)
		for _, projPath := range slices.Sorted(maps.Keys(doc.Projects)) {
			if canonicalComparePath(projPath) != wantPath {
				continue
			}
			entries = appendJSONServerEntries(entries, doc.Projects[projPath].MCPServers, kind)
		}
	}
	entries = appendJSONServerEntries(entries, doc.MCPServers, kind)
	return entries, nil
}

func appendJSONServerEntries(dst []rawImportEntry, servers map[string]jsonMCPServer, kind string) []rawImportEntry {
	for _, name := range slices.Sorted(maps.Keys(servers)) {
		srv := servers[name]
		rawURL := strings.TrimSpace(srv.URL)
		if rawURL == "" {
			rawURL = strings.TrimSpace(srv.ServerURL)
		}
		// Immediately discard inline env map values; retain sorted variable names only.
		envNames := slices.Sorted(maps.Keys(srv.Env))
		headers := extractStringHeaders(srv.Headers)

		dst = append(dst, rawImportEntry{
			name:        name,
			sourceLabel: kind,
			command:     strings.TrimSpace(srv.Command),
			args:        slices.Clone(srv.Args),
			envNames:    envNames,
			url:         rawURL,
			headers:     headers,
			disabled:    srv.Disabled,
		})
	}
	return dst
}

func extractStringHeaders(raw map[string]any) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		} else {
			out[k] = ""
		}
	}
	return out
}

func parseCodexConfig(data []byte, kind string) ([]rawImportEntry, error) {
	var doc codexConfigFile
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return nil, fmt.Errorf("invalid TOML: %w", err)
	}

	entries := make([]rawImportEntry, 0, len(doc.MCPServers))
	for _, name := range slices.Sorted(maps.Keys(doc.MCPServers)) {
		srv := doc.MCPServers[name]
		// Immediately discard inline env map values; retain sorted variable names only.
		envNames := slices.Sorted(maps.Keys(srv.Env))
		disabled := srv.Enabled != nil && !*srv.Enabled

		entries = append(entries, rawImportEntry{
			name:              name,
			sourceLabel:       kind,
			command:           strings.TrimSpace(srv.Command),
			args:              slices.Clone(srv.Args),
			envNames:          envNames,
			envAllowlist:      slices.Clone(srv.EnvVars),
			url:               strings.TrimSpace(srv.URL),
			bearerTokenEnvVar: strings.TrimSpace(srv.BearerTokenEnvVar),
			headers:           maps.Clone(srv.HTTPHeaders),
			envHTTPHeaders:    maps.Clone(srv.EnvHTTPHeaders),
			disabled:          disabled,
		})
	}
	return entries, nil
}

func processImportEntry(
	raw rawImportEntry,
	existingNames, seenImported map[string]struct{},
	report *importReport,
) (pendingImport, bool) {
	if raw.disabled {
		report.Skipped = append(report.Skipped, skippedServer{Name: raw.name, Source: raw.sourceLabel, Reason: "disabled in source config"})
		return pendingImport{}, false
	}
	if raw.command != "" && isSelfReferentialHub(raw.command, raw.args) {
		report.Skipped = append(report.Skipped, skippedServer{Name: raw.name, Source: raw.sourceLabel, Reason: "self-referential mcp-hub entry"})
		return pendingImport{}, false
	}

	name, renamed, ok := sanitizeServerName(raw.name)
	if !ok {
		report.Skipped = append(report.Skipped, skippedServer{Name: raw.name, Source: raw.sourceLabel, Reason: "invalid server name"})
		return pendingImport{}, false
	}
	if _, exists := existingNames[name]; exists {
		report.Skipped = append(report.Skipped, skippedServer{Name: name, Source: raw.sourceLabel, Reason: "already exists in config.toml"})
		return pendingImport{}, false
	}
	if _, dup := seenImported[name]; dup {
		report.Skipped = append(report.Skipped, skippedServer{Name: name, Source: raw.sourceLabel, Reason: "already imported from earlier source"})
		return pendingImport{}, false
	}

	srv, warnings, skipReason := convertImportEntry(name, raw)
	report.Warnings = append(report.Warnings, warnings...)
	if skipReason != "" {
		report.Skipped = append(report.Skipped, skippedServer{Name: name, Source: raw.sourceLabel, Reason: skipReason})
		return pendingImport{}, false
	}
	if renamed {
		report.Warnings = append(report.Warnings, fmt.Sprintf("renamed server %q to %q", raw.name, name))
	}

	normalized := srv.Normalized()
	rec := buildImportedServerRecord(name, raw.sourceLabel, normalized)
	seenImported[name] = struct{}{}
	report.Imported = append(report.Imported, rec)
	return pendingImport{name: name, srv: normalized, record: rec}, true
}

func buildImportedServerRecord(name, source string, srv config.ServerConfig) importedServer {
	return importedServer{
		Name:      name,
		Source:    source,
		Transport: srv.Transport,
		Scope:     srv.Scope,
		Command:   srv.Command,
		Args:      slices.Clone(srv.Args),
		URL:       config.RedactURL(srv.URL),
		Auth:      srv.Auth,
		AuthEnv:   srv.AuthEnv,
		Env:       slices.Clone(srv.Env),
	}
}

func convertImportEntry(name string, raw rawImportEntry) (config.ServerConfig, []string, string) {
	if raw.command != "" && raw.url != "" {
		return config.ServerConfig{}, nil, "ambiguous server config: specifies both command and url"
	}
	if raw.command == "" && raw.url == "" {
		return config.ServerConfig{}, nil, "missing command or url"
	}
	if raw.command != "" {
		return convertStdioImport(name, raw)
	}
	return convertHTTPImport(name, raw)
}

func convertStdioImport(name string, raw rawImportEntry) (config.ServerConfig, []string, string) {
	if flagLabel, hasSecret := detectSecretStdioArg(raw.command, raw.args); hasSecret {
		warn := fmt.Sprintf("skipped server %q: stdio args contain inline credentials (%s); pass secrets via --env VAR_NAME instead", name, flagLabel)
		return config.ServerConfig{}, []string{warn}, fmt.Sprintf("stdio args contain inline credentials (%s)", flagLabel)
	}

	envVars, warnings := collectStdioImportEnv(name, raw.envNames, raw.envAllowlist)
	srv := config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   raw.command,
		Args:      slices.Clone(raw.args),
		Scope:     config.ScopeSession,
		Env:       envVars,
	}
	if err := config.ValidateServer(name, srv); err != nil {
		return config.ServerConfig{}, warnings, err.Error()
	}
	if len(srv.Env) > 0 {
		warnings = append(warnings, fmt.Sprintf("security: server %q will forward host environment variable(s) %s to command %s", name, strings.Join(srv.Env, ", "), srv.Command))
	}
	return srv, warnings, ""
}

func collectStdioImportEnv(name string, inlineNames, allowlist []string) ([]string, []string) {
	var warnings []string
	envSet := make(map[string]struct{}, len(inlineNames)+len(allowlist))
	var strippedInline []string

	for _, k := range inlineNames {
		if !importEnvNamePattern.MatchString(k) {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted invalid inline env entry (must be a valid environment variable name)", name))
			continue
		}
		envSet[k] = struct{}{}
		strippedInline = append(strippedInline, k)
	}
	for _, k := range allowlist {
		trimmed := strings.TrimSpace(k)
		if !importEnvNamePattern.MatchString(trimmed) {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted invalid env_vars entry (must be a valid environment variable name)", name))
			continue
		}
		envSet[trimmed] = struct{}{}
	}
	if len(strippedInline) > 0 {
		slices.Sort(strippedInline)
		warnings = append(warnings, fmt.Sprintf("server %q: stripped inline env values for %s (export them in your shell environment)", name, strings.Join(strippedInline, ", ")))
	}
	return slices.Sorted(maps.Keys(envSet)), warnings
}

func detectSecretStdioArg(command string, args []string) (string, bool) {
	if strings.EqualFold(filepath.Base(strings.TrimSpace(command)), "env") {
		for _, a := range args {
			if strings.HasPrefix(a, "-") {
				continue
			}
			if strings.Contains(a, "=") {
				return "env assignment", true
			}
			break
		}
	}
	for i := 0; i < len(args); i++ {
		if label, found := inspectStdioArgAt(args, i); found {
			return label, true
		}
	}
	return "", false
}

func inspectStdioArgAt(args []string, i int) (string, bool) {
	arg := args[i]
	flagPart, inlineVal, hasEq := strings.Cut(arg, "=")
	if flagPart == "-e" || flagPart == "--env" {
		if hasEq && strings.Contains(inlineVal, "=") {
			return "flag " + flagPart, true
		}
		if !hasEq && i+1 < len(args) && strings.Contains(args[i+1], "=") {
			return "flag " + flagPart, true
		}
	}
	if isSecretFlagName(flagPart) {
		if hasEq && strings.TrimSpace(inlineVal) != "" {
			return "flag " + flagPart, true
		}
		if !hasEq && i+1 < len(args) && (!strings.HasPrefix(args[i+1], "-") || looksLikeInlineSecretValue(args[i+1])) {
			return "flag " + flagPart, true
		}
	}
	if flagPart == "-H" || strings.EqualFold(flagPart, "--header") {
		val := inlineVal
		if !hasEq && i+1 < len(args) {
			val = args[i+1]
		}
		if isSecretHeaderArgValue(val) {
			return "flag " + flagPart, true
		}
	}
	if looksLikeInlineSecretValue(arg) || (hasEq && looksLikeInlineSecretValue(inlineVal)) {
		return "inline credential argument", true
	}
	return "", false
}

func isSecretFlagName(raw string) bool {
	if !strings.HasPrefix(raw, "-") {
		return false
	}
	trimmed := strings.ToLower(strings.TrimLeft(raw, "-"))
	if trimmed == "" {
		return false
	}
	normalized := strings.ReplaceAll(trimmed, "_", "-")
	for _, suffix := range []string{
		"token", "api-key", "apikey", "secret", "password", "passwd",
		"auth", "authorization", "bearer", "credential", "credentials",
		"passphrase", "private-key",
	} {
		if normalized == suffix || strings.HasSuffix(normalized, "-"+suffix) {
			return true
		}
	}
	return false
}

func isSecretHeaderArgValue(val string) bool {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return false
	}
	if looksLikeInlineSecretValue(trimmed) {
		return true
	}
	hdrKey, hdrVal, hasColon := strings.Cut(trimmed, ":")
	if !hasColon {
		return false
	}
	lowerKey := strings.ToLower(strings.TrimSpace(hdrKey))
	for _, kw := range []string{"authorization", "token", "secret", "key", "auth", "cookie", "password"} {
		if strings.Contains(lowerKey, kw) {
			return true
		}
	}
	return looksLikeInlineSecretValue(strings.TrimSpace(hdrVal))
}

func looksLikeInlineSecretValue(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	if (strings.HasPrefix(lower, "bearer ") && strings.TrimSpace(s[len("bearer "):]) != "") ||
		(strings.HasPrefix(lower, "basic ") && strings.TrimSpace(s[len("basic "):]) != "") {
		return true
	}
	for _, prefix := range []string{"sk-", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "xoxb-", "xoxp-", "xoxa-", "xoxr-", "AIza", "AKIA", "ASIA"} {
		if strings.HasPrefix(s, prefix) && len(s) > len(prefix) {
			return true
		}
	}
	if strings.HasPrefix(s, "eyJ") && len(s) >= 10 {
		return true
	}
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		if u, err := url.Parse(s); err == nil && u.User != nil {
			return true
		}
	}
	return false
}

func convertHTTPImport(name string, raw rawImportEntry) (config.ServerConfig, []string, string) {
	var warnings []string

	cleanURL, urlWarnings, skipReason := validateImportedHTTPURL(name, raw.url)
	warnings = append(warnings, urlWarnings...)
	if skipReason != "" {
		return config.ServerConfig{}, warnings, skipReason
	}

	authMode, authEnv, authWarnings := resolveImportedHTTPAuth(name, raw)
	warnings = append(warnings, authWarnings...)
	if len(raw.envNames) > 0 {
		warnings = append(warnings, formatOmittedHTTPEnvWarning(name, raw.envNames))
	}

	srv := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       cleanURL,
		Auth:      authMode,
		AuthEnv:   authEnv,
		Scope:     config.ScopeShared,
	}
	if err := config.ValidateServer(name, srv); err != nil {
		return config.ServerConfig{}, warnings, fmt.Sprintf("invalid http server %s: %v", config.RedactURL(cleanURL), err)
	}
	if srv.AuthEnv != "" && isNonLoopbackHTTPURL(srv.URL) {
		warnings = append(warnings, fmt.Sprintf("security: server %q will send host environment variable %s as a Bearer token to %s", name, srv.AuthEnv, config.RedactURL(srv.URL)))
	}
	return srv, warnings, ""
}

func formatOmittedHTTPEnvWarning(name string, envNames []string) string {
	validNames := make([]string, 0, len(envNames))
	for _, k := range envNames {
		if importEnvNamePattern.MatchString(k) {
			validNames = append(validNames, k)
		}
	}
	if len(validNames) == 0 {
		return fmt.Sprintf("server %q: omitted inline env (http servers do not forward stdio env)", name)
	}
	return fmt.Sprintf("server %q: omitted inline env for %s (http servers do not forward stdio env)", name, strings.Join(validNames, ", "))
}

func isNonLoopbackHTTPURL(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := u.Hostname()
	if host == "" || strings.EqualFold(host, "localhost") {
		return false
	}
	if addr, err := netip.ParseAddr(host); err == nil && addr.IsLoopback() {
		return false
	}
	return true
}

func validateImportedHTTPURL(name, rawURL string) (cleanURL string, warnings []string, skipReason string) {
	redacted := config.RedactURL(rawURL)
	probe := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       rawURL,
		Scope:     config.ScopeShared,
	}
	if err := config.ValidateServer(name, probe); err != nil {
		msg := fmt.Sprintf("invalid url %s: %v", redacted, err)
		return "", []string{fmt.Sprintf("server %q: skipped (%s)", name, msg)}, msg
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		msg := "invalid url " + redacted
		return "", []string{fmt.Sprintf("server %q: skipped (%s)", name, msg)}, msg
	}
	if u.RawQuery != "" || u.ForceQuery {
		// Strip query strings so query-borne API keys never enter config.toml or logs.
		warnings = append(warnings, fmt.Sprintf(
			"server %q: stripped query parameters from %s (avoid secrets in URLs; configure auth = \"bearer\" with auth_env instead)",
			name, redacted,
		))
		return redacted, warnings, ""
	}
	return rawURL, nil, ""
}

func resolveImportedHTTPAuth(name string, raw rawImportEntry) (authMode, authEnv string, warnings []string) {
	if raw.bearerTokenEnvVar != "" {
		if importEnvNamePattern.MatchString(raw.bearerTokenEnvVar) {
			authMode = config.AuthBearer
			authEnv = raw.bearerTokenEnvVar
		} else {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted invalid bearer_token_env_var (must be a valid environment variable name, not a literal token)", name))
		}
	}

	authMode, authEnv, warnings = applyEnvHTTPHeaders(name, raw.envHTTPHeaders, authMode, authEnv, warnings)
	authMode, authEnv, warnings = applyLiteralHTTPHeaders(name, raw.headers, authMode, authEnv, warnings)
	if authMode == "" {
		authMode = config.AuthNone
	}
	return authMode, authEnv, warnings
}

func applyEnvHTTPHeaders(
	name string,
	envHeaders map[string]string,
	authMode, authEnv string,
	warnings []string,
) (string, string, []string) {
	for _, k := range slices.Sorted(maps.Keys(envHeaders)) {
		if !strings.EqualFold(k, "Authorization") {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted unsupported header %q", name, k))
			continue
		}
		if authMode != "" {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted duplicate header %q (auth already configured)", name, k))
			continue
		}
		v := strings.TrimSpace(envHeaders[k])
		if !importEnvNamePattern.MatchString(v) {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted invalid env_http_headers.%s entry (must be a valid environment variable name, not a literal token)", name, k))
			continue
		}
		authMode = config.AuthBearer
		authEnv = v
		warnings = append(warnings, fmt.Sprintf("server %q: mapped env_http_headers.%s to auth_env=%s (mcp-hub prepends \"Bearer \" automatically)", name, k, v))
	}
	return authMode, authEnv, warnings
}

func applyLiteralHTTPHeaders(
	name string,
	headers map[string]string,
	authMode, authEnv string,
	warnings []string,
) (string, string, []string) {
	for _, k := range slices.Sorted(maps.Keys(headers)) {
		if !strings.EqualFold(k, "Authorization") {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted unsupported header %q", name, k))
			continue
		}
		if authMode != "" {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted duplicate header %q (auth already configured)", name, k))
			continue
		}
		val := strings.TrimSpace(headers[k])
		if len(val) < len("Bearer ") || !strings.EqualFold(val[:len("Bearer ")], "Bearer ") {
			warnings = append(warnings, fmt.Sprintf("server %q: omitted unsupported header %q", name, k))
			continue
		}
		rest := strings.TrimSpace(val[len("Bearer "):])
		if ref, ok := extractEnvVarRef(rest); ok {
			authMode = config.AuthBearer
			authEnv = ref
			continue
		}
		// Never echo inline literal Bearer secrets; suggest a shell env var name instead.
		suggested := suggestedEnvVar(name)
		authMode = config.AuthBearer
		authEnv = suggested
		warnings = append(warnings, fmt.Sprintf("server %q: stripped inline Bearer token from %s header; set %s in your environment", name, k, suggested))
	}
	return authMode, authEnv, warnings
}

func extractEnvVarRef(s string) (string, bool) {
	var candidate string
	switch {
	case strings.HasPrefix(s, "${env:") && strings.HasSuffix(s, "}"):
		candidate = s[len("${env:") : len(s)-1]
	case strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}"):
		candidate = s[len("${") : len(s)-1]
	case strings.HasPrefix(s, "$"):
		candidate = s[1:]
	default:
		return "", false
	}
	if !importEnvNamePattern.MatchString(candidate) {
		return "", false
	}
	return candidate, true
}

func suggestedEnvVar(serverName string) string {
	var b strings.Builder
	prevUnderscore := true
	for _, r := range strings.ToUpper(serverName) {
		isAlnum := (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
		if isAlnum {
			b.WriteRune(r)
			prevUnderscore = false
			continue
		}
		if !prevUnderscore {
			b.WriteByte('_')
			prevUnderscore = true
		}
	}
	base := strings.Trim(b.String(), "_")
	if base == "" || (base[0] >= '0' && base[0] <= '9') {
		base = "MCP_" + base
	}
	return strings.TrimRight(base, "_") + "_TOKEN"
}

func isSelfReferentialHub(command string, args []string) bool {
	base := strings.ToLower(filepath.Base(strings.TrimSpace(command)))
	if base == "env" {
		i := 0
		for i < len(args) && (strings.HasPrefix(args[i], "-") || strings.Contains(args[i], "=")) {
			i++
		}
		if i >= len(args) {
			return false
		}
		base = strings.ToLower(filepath.Base(strings.TrimSpace(args[i])))
		args = args[i+1:]
	}
	if base != "hub" && base != "hub.exe" && base != "mcp-hub" && base != "mcp-hub.exe" {
		return false
	}
	return len(args) > 0 && strings.TrimSpace(args[0]) == "stdio"
}

func sanitizeServerName(raw string) (sanitized string, renamed, ok bool) {
	if config.ValidateServerName(raw) == nil {
		return raw, false, true
	}

	var b strings.Builder
	for _, r := range raw {
		valid := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-'
		if valid {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	s := b.String()
	for strings.Contains(s, "__") {
		s = strings.ReplaceAll(s, "__", "-")
	}
	s = strings.TrimLeft(s, "._-")
	s = strings.TrimRight(s, "-")
	if len(s) > config.MaxServerNameLen {
		s = strings.TrimRight(s[:config.MaxServerNameLen], "-")
	}
	if config.ValidateServerName(s) != nil {
		return "", false, false
	}
	return s, s != raw, true
}

func canonicalComparePath(p string) string {
	cleaned := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	return cleaned
}

func persistImportedServers(cfgPath string, pending []pendingImport, report *importReport) error {
	var finalImported []importedServer
	_, err := config.Update(cfgPath, func(cfg *config.Config) error {
		finalImported = make([]importedServer, 0, len(pending))
		for _, item := range pending {
			if _, exists := cfg.Servers[item.name]; exists {
				report.Skipped = append(report.Skipped, skippedServer{
					Name:   item.name,
					Source: item.record.Source,
					Reason: "already exists in config.toml",
				})
				continue
			}
			if err := cfg.AddServer(item.name, item.srv); err != nil {
				return err
			}
			finalImported = append(finalImported, item.record)
		}
		return nil
	})
	if err != nil {
		return err
	}
	report.Imported = finalImported
	return nil
}

func writeImportOutput(streams appIO, report *importReport, jsonOut bool) int {
	if jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(report); err != nil {
			writef(streams.stderr, "error: encode import report: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeImportReport(streams.stdout, report); err != nil {
		writef(streams.stderr, "error: write import report: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeImportReport(w io.Writer, report *importReport) error {
	if len(report.Sources) == 0 {
		_, err := fmt.Fprintln(w, "no source configs found")
		return err
	}

	verb := "imported"
	if report.DryRun {
		verb = "dry run: would import"
	}
	if _, err := fmt.Fprintf(w, "%s %d server(s) (skipped %d)\n", verb, len(report.Imported), len(report.Skipped)); err != nil {
		return err
	}
	for _, srv := range report.Imported {
		if _, err := fmt.Fprintln(w, formatImportedServerLine(srv)); err != nil {
			return err
		}
	}
	if len(report.Skipped) > 0 {
		if _, err := fmt.Fprintln(w, "\nskipped:"); err != nil {
			return err
		}
		for _, sk := range report.Skipped {
			if _, err := fmt.Fprintf(w, "  - %s (%s): %s\n", sk.Name, sk.Source, sk.Reason); err != nil {
				return err
			}
		}
	}
	if len(report.Warnings) > 0 {
		if _, err := fmt.Fprintln(w, "\nwarnings:"); err != nil {
			return err
		}
		for _, warn := range report.Warnings {
			if _, err := fmt.Fprintf(w, "  ! %s\n", warn); err != nil {
				return err
			}
		}
	}
	return nil
}

func formatImportedServerLine(srv importedServer) string {
	meta := []string{srv.Transport, "scope=" + srv.Scope}
	if srv.Transport == config.TransportHTTP {
		meta = append(meta, "auth="+srv.Auth)
		if srv.AuthEnv != "" {
			meta = append(meta, "auth_env="+srv.AuthEnv)
		}
	} else if len(srv.Env) > 0 {
		meta = append(meta, "env="+strings.Join(srv.Env, ","))
	}
	meta = append(meta, "source="+srv.Source)
	return fmt.Sprintf("  + %s (%s)", srv.Name, strings.Join(meta, ", "))
}

func printImportUsage(w io.Writer) {
	writeString(w, `Usage: hub import [--from claude,cursor,codex] [--file <path>] [--dry-run] [--json]

Options:
  --from       Comma-separated sources to scan: claude, cursor, codex (default: all)
  --file       Import from a specific JSON or TOML config file
  --dry-run    Preview imported servers and warnings without modifying config.toml
  --json       Output import report as JSON
`)
}
