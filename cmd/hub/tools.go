package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

const maxCallArgsBytes = 4 << 20 // 4 MiB

var overflowOffsetPattern = regexp.MustCompile(`call_read\([^)]*result_id="([^"]+)"[^)]*offset=(\d+)`)

type discoverArgs struct {
	query   string
	server  string
	profile string
	limit   int
	jsonOut bool
}

type schemaArgs struct {
	toolID  string
	profile string
	jsonOut bool
}

type callArgs struct {
	toolID     string
	argsJSON   string
	hasArgs    bool
	argsFile   string
	argPairs   []string
	resultID   string
	selectExpr string
	offset     int
	maxBytes   int
	profile    string
	jsonOut    bool
}

func ensureDaemonClient(ctx context.Context, stderr io.Writer) (*daemon.Client, string, error) {
	runtimeDir, err := config.RuntimeDir()
	if err != nil {
		return nil, "", fmt.Errorf("resolve runtime dir: %w", err)
	}
	configPath, err := config.ConfigPath()
	if err != nil {
		return nil, "", fmt.Errorf("resolve config path: %w", err)
	}
	cacheDir, err := config.CacheDir()
	if err != nil {
		return nil, "", fmt.Errorf("resolve cache dir: %w", err)
	}
	authDir, err := config.AuthDir()
	if err != nil {
		return nil, "", fmt.Errorf("resolve auth dir: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
	if _, err := daemon.EnsureRunning(ctx, daemon.EnsureOptions{
		RuntimeDir:    runtimeDir,
		ConfigPath:    configPath,
		CacheDir:      cacheDir,
		AuthDir:       authDir,
		ClientVersion: Version,
		Logger:        logger,
	}); err != nil {
		return nil, "", err
	}

	return daemon.NewClient(config.SocketPath(runtimeDir)), currentWorkingDir(), nil
}

func writeAPIError(stderr io.Writer, err error) {
	var apiErr *daemon.APIError
	if errors.As(err, &apiErr) && strings.TrimSpace(apiErr.Message) != "" {
		writef(stderr, "error: %s\n", apiErr.Message)
		return
	}
	writef(stderr, "error: %v\n", err)
}

func runDiscover(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseDiscoverArgs(args, streams)
	if done {
		return code
	}

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, cwd, err := ensureDaemonClient(sigCtx, streams.stderr)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	resp, err := client.DiscoverTools(sigCtx, daemon.DiscoverRequest{
		Query:   parsed.query,
		Server:  parsed.server,
		Limit:   parsed.limit,
		Profile: parsed.profile,
		Cwd:     cwd,
	})
	if err != nil {
		writeAPIError(streams.stderr, err)
		return exitError
	}

	return writeDiscoverOutput(streams, resp, parsed)
}

func parseDiscoverArgs(args []string, streams appIO) (discoverArgs, int, bool) {
	fs := newFlagSet("discover")
	serverFlag := fs.String("server", "", "filter to a single server name, or '*' to list servers")
	profileFlag := fs.String("profile", "", "optional server profile filter")
	limitFlag := fs.Int("limit", 0, "maximum number of tool matches to return")
	jsonOut := fs.Bool("json", false, "output discovery response as JSON")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printDiscoverUsage(streams.stdout)
			return discoverArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printDiscoverUsage(streams.stderr)
		return discoverArgs{}, exitUsage, true
	}

	if *limitFlag < 0 {
		writeString(streams.stderr, "error: --limit must be >= 0\n\n")
		printDiscoverUsage(streams.stderr)
		return discoverArgs{}, exitUsage, true
	}

	return discoverArgs{
		query:   strings.TrimSpace(strings.Join(positionals, " ")),
		server:  strings.TrimSpace(*serverFlag),
		profile: strings.TrimSpace(*profileFlag),
		limit:   *limitFlag,
		jsonOut: *jsonOut,
	}, exitOK, false
}

func writeDiscoverOutput(streams appIO, resp *catalog.SearchResponse, parsed discoverArgs) int {
	if parsed.jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(resp); err != nil {
			writef(streams.stderr, "error: encode discover response: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if parsed.server == "*" {
		if err := writeDiscoverServersTable(streams.stdout, resp.Servers); err != nil {
			writef(streams.stderr, "error: write server table: %v\n", err)
			return exitError
		}
		if parsed.query == "" {
			return exitOK
		}
		if _, err := fmt.Fprintln(streams.stdout); err != nil {
			writef(streams.stderr, "error: write output: %v\n", err)
			return exitError
		}
	}

	if err := writeDiscoverMatchesTable(streams.stdout, resp.Matches, resp.TotalMatches); err != nil {
		writef(streams.stderr, "error: write tool matches: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeDiscoverServersTable(w io.Writer, servers []catalog.ServerSummary) error {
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
	header := "SERVER\tSTATUS\tTOOLS\tTAGS"
	if hasErrors {
		header += "\tERROR"
	}
	if _, err := fmt.Fprintln(tw, header); err != nil {
		return err
	}

	for _, srv := range servers {
		tags := "-"
		if len(srv.Tags) > 0 {
			tags = strings.Join(srv.Tags, ",")
		}
		var err error
		if hasErrors {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n",
				srv.Name, srv.Status, srv.ToolCount, tags, sanitizeTableError(srv.LastError))
		} else {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n",
				srv.Name, srv.Status, srv.ToolCount, tags)
		}
		if err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeDiscoverMatchesTable(w io.Writer, matches []catalog.ToolMatch, total int) error {
	if len(matches) == 0 {
		_, err := fmt.Fprintln(w, "no matching tools")
		return err
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, m := range matches {
		params := extractSignatureParams(m)
		summary := strings.Join(strings.Fields(m.Summary), " ")
		if _, err := fmt.Fprintf(tw, "%s\t[%s]\t%s\t%s\n", m.ID, m.Tier, params, summary); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	if total > len(matches) {
		_, err := fmt.Fprintf(w, "showing %d of %d matches (use --limit to see more)\n", len(matches), total)
		return err
	}
	return nil
}

// extractSignatureParams isolates the "(...)" parameter portion of catalog.FormatSignature
// so human discover rows never duplicate the tool ID or safety tier.
func extractSignatureParams(m catalog.ToolMatch) string {
	s := strings.TrimSpace(m.Signature)
	if s == "" {
		return "()"
	}
	if m.ID != "" && strings.HasPrefix(s, m.ID) {
		s = strings.TrimPrefix(s, m.ID)
	} else if idx := strings.IndexByte(s, '('); idx >= 0 {
		s = s[idx:]
	}
	tierSuffix := " [" + string(m.Tier) + "]"
	if m.Tier != "" && strings.HasSuffix(s, tierSuffix) {
		s = strings.TrimSuffix(s, tierSuffix)
	} else if idx := strings.LastIndex(s, " ["); idx >= 0 && strings.HasSuffix(s, "]") {
		s = s[:idx]
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return "()"
	}
	return s
}

func runSchema(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseSchemaArgs(args, streams)
	if done {
		return code
	}

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, cwd, err := ensureDaemonClient(sigCtx, streams.stderr)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	resp, err := client.DiscoverTools(sigCtx, daemon.DiscoverRequest{
		IDs:     []string{parsed.toolID},
		Server:  "*",
		Profile: parsed.profile,
		Cwd:     cwd,
	})
	if err != nil {
		writeAPIError(streams.stderr, err)
		return exitError
	}

	if len(resp.Tools) == 0 {
		writeSchemaNotFoundError(streams.stderr, parsed.toolID, resp.Servers)
		return exitError
	}

	tool := resp.Tools[0]
	if parsed.jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(tool); err != nil {
			writef(streams.stderr, "error: encode tool schema: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeToolSchema(streams.stdout, tool); err != nil {
		writef(streams.stderr, "error: write tool schema: %v\n", err)
		return exitError
	}
	return exitOK
}

func parseSchemaArgs(args []string, streams appIO) (schemaArgs, int, bool) {
	fs := newFlagSet("schema")
	profileFlag := fs.String("profile", "", "optional server profile filter")
	jsonOut := fs.Bool("json", false, "output tool detail as JSON")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printSchemaUsage(streams.stdout)
			return schemaArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printSchemaUsage(streams.stderr)
		return schemaArgs{}, exitUsage, true
	}

	if len(positionals) == 0 {
		writeString(streams.stderr, "error: tool ID is required\n\n")
		printSchemaUsage(streams.stderr)
		return schemaArgs{}, exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
		printSchemaUsage(streams.stderr)
		return schemaArgs{}, exitUsage, true
	}

	toolID := strings.TrimSpace(positionals[0])
	if toolID == "" {
		writeString(streams.stderr, "error: tool ID must not be empty\n\n")
		printSchemaUsage(streams.stderr)
		return schemaArgs{}, exitUsage, true
	}

	return schemaArgs{
		toolID:  toolID,
		profile: strings.TrimSpace(*profileFlag),
		jsonOut: *jsonOut,
	}, exitOK, false
}

func writeSchemaNotFoundError(stderr io.Writer, toolID string, servers []catalog.ServerSummary) {
	if srv, ok := findMatchingServerSummary(toolID, servers); ok {
		switch srv.Status {
		case catalog.StatusAuthRequired:
			if srv.LastError != "" {
				writef(stderr, "error: %s\n", srv.LastError)
				return
			}
			writef(stderr, "error: server %q requires authentication; run `hub login %s`\n", srv.Name, srv.Name)
			return
		case catalog.StatusUntrusted:
			if srv.LastError != "" {
				writef(stderr, "error: server %q: %s\n", srv.Name, srv.LastError)
				return
			}
			writef(stderr, "error: server %q is untrusted; run `hub trust`\n", srv.Name)
			return
		case catalog.StatusError:
			if srv.LastError != "" {
				writef(stderr, "error: server %q failed to sync: %s\n", srv.Name, srv.LastError)
				return
			}
			writef(stderr, "error: server %q is in error state\n", srv.Name)
			return
		}
	}
	writef(stderr, "error: tool %q not found; 'hub tools' lists every tool, the hidden ones too\n", toolID)
}

func findMatchingServerSummary(toolID string, servers []catalog.ServerSummary) (catalog.ServerSummary, bool) {
	if srvName, _, ok := strings.Cut(toolID, "__"); ok {
		for _, srv := range servers {
			if srv.Name == srvName {
				return srv, true
			}
		}
		return catalog.ServerSummary{}, false
	}

	if !strings.Contains(toolID, ".") {
		return catalog.ServerSummary{}, false
	}
	var matched catalog.ServerSummary
	matchCount := 0
	for _, srv := range servers {
		if srv.Name != "" && strings.HasPrefix(toolID, srv.Name+".") && len(toolID) > len(srv.Name)+1 {
			matched = srv
			matchCount++
		}
	}
	if matchCount == 1 {
		return matched, true
	}
	return catalog.ServerSummary{}, false
}

func writeToolSchema(w io.Writer, tool catalog.ToolDetail) error {
	if _, err := fmt.Fprintf(w, "ID: %s\nServer: %s\nTier: %s\nSignature: %s\nHash: %s\n",
		tool.ID, tool.Server, tool.Tier, tool.Signature, tool.DefinitionHash); err != nil {
		return err
	}
	if desc := strings.TrimSpace(tool.Description); desc != "" {
		if _, err := fmt.Fprintf(w, "Description: %s\n", desc); err != nil {
			return err
		}
	}
	if tool.Annotations != nil {
		if _, err := fmt.Fprintf(w, "Annotations: %s\n", formatToolAnnotations(tool.Annotations)); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintln(w, "\nInput Schema:"); err != nil {
		return err
	}
	inputSchema := tool.InputSchema
	if inputSchema == nil {
		inputSchema = map[string]any{}
	}
	if err := writeIndentedJSON(w, inputSchema); err != nil {
		return err
	}

	if tool.OutputSchema != nil {
		if _, err := fmt.Fprintln(w, "\nOutput Schema:"); err != nil {
			return err
		}
		if err := writeIndentedJSON(w, tool.OutputSchema); err != nil {
			return err
		}
	}
	return nil
}

func formatToolAnnotations(ann *mcp.ToolAnnotations) string {
	var parts []string
	if ann.Title != "" {
		parts = append(parts, "title="+strconv.Quote(ann.Title))
	}
	parts = append(parts, "readOnlyHint="+strconv.FormatBool(ann.ReadOnlyHint))
	parts = append(parts, "idempotentHint="+strconv.FormatBool(ann.IdempotentHint))
	if ann.DestructiveHint != nil {
		parts = append(parts, "destructiveHint="+strconv.FormatBool(*ann.DestructiveHint))
	}
	if ann.OpenWorldHint != nil {
		parts = append(parts, "openWorldHint="+strconv.FormatBool(*ann.OpenWorldHint))
	}
	return strings.Join(parts, ", ")
}

func writeIndentedJSON(w io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s\n", raw)
	return err
}

func runCall(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseCallArgs(args, streams)
	if done {
		return code
	}

	var rawArgs json.RawMessage
	if parsed.resultID == "" {
		var argCode int
		var err error
		rawArgs, argCode, err = buildCallArgsJSON(parsed, streams.stdin)
		if err != nil {
			if argCode == exitUsage {
				writef(streams.stderr, "error: %v\n\n", err)
				printCallUsage(streams.stderr)
				return exitUsage
			}
			writef(streams.stderr, "error: %v\n", err)
			return exitError
		}
	}

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, cwd, err := ensureDaemonClient(sigCtx, streams.stderr)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}

	if parsed.resultID != "" {
		return runCallResultSlice(sigCtx, client, parsed, streams)
	}
	return runCallToolInvoke(sigCtx, client, cwd, parsed, rawArgs, streams)
}

func parseCallArgs(args []string, streams appIO) (callArgs, int, bool) {
	fs := newFlagSet("call")
	argsFlag := fs.String("args", "", "JSON object of tool arguments")
	argsFileFlag := fs.String("args-file", "", "path to JSON file of tool arguments, or '-' for stdin")
	var argPairs stringSliceFlag
	fs.Var(&argPairs, "arg", "key=value argument override (repeatable)")
	resultIDFlag := fs.String("result-id", "", "cached oversized result ID to inspect")
	selectFlag := fs.String("select", "", "jq filter expression for --result-id")
	offsetFlag := fs.Int("offset", 0, "byte offset for --result-id slicing")
	maxBytesFlag := fs.Int("max-bytes", 0, "maximum output bytes")
	profileFlag := fs.String("profile", "", "optional server profile filter")
	jsonOut := fs.Bool("json", false, "output raw JSON response")

	positionals, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printCallUsage(streams.stdout)
			return callArgs{}, exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	parsed := callArgs{
		argsJSON:   *argsFlag,
		hasArgs:    visited["args"],
		argsFile:   strings.TrimSpace(*argsFileFlag),
		argPairs:   []string(argPairs),
		resultID:   strings.TrimSpace(*resultIDFlag),
		selectExpr: *selectFlag,
		offset:     *offsetFlag,
		maxBytes:   *maxBytesFlag,
		profile:    strings.TrimSpace(*profileFlag),
		jsonOut:    *jsonOut,
	}
	return validateCallArgs(parsed, visited, positionals, streams)
}

func validateCallArgs(parsed callArgs, visited map[string]bool, positionals []string, streams appIO) (callArgs, int, bool) {
	if parsed.offset < 0 {
		writeString(streams.stderr, "error: --offset must be >= 0\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if parsed.maxBytes < 0 {
		writeString(streams.stderr, "error: --max-bytes must be >= 0\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if visited["result-id"] {
		return validateResultSliceArgs(parsed, visited, positionals, streams)
	}
	return validateToolInvokeArgs(parsed, visited, positionals, streams)
}

func validateResultSliceArgs(parsed callArgs, visited map[string]bool, positionals []string, streams appIO) (callArgs, int, bool) {
	if parsed.resultID == "" {
		writeString(streams.stderr, "error: --result-id must not be empty\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if len(positionals) > 0 {
		writeString(streams.stderr, "error: --result-id cannot be combined with a tool ID\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if visited["args"] || visited["args-file"] || len(parsed.argPairs) > 0 {
		writeString(streams.stderr, "error: --result-id cannot be combined with --args, --args-file, or --arg\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	return parsed, exitOK, false
}

func validateToolInvokeArgs(parsed callArgs, visited map[string]bool, positionals []string, streams appIO) (callArgs, int, bool) {
	if len(positionals) == 0 {
		writeString(streams.stderr, "error: tool ID (or --result-id) is required\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if len(positionals) > 1 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	toolID := strings.TrimSpace(positionals[0])
	if toolID == "" {
		writeString(streams.stderr, "error: tool ID must not be empty\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if visited["select"] || parsed.offset != 0 {
		writeString(streams.stderr, "error: --select and --offset require --result-id\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if visited["args"] && visited["args-file"] {
		writeString(streams.stderr, "error: --args and --args-file are mutually exclusive\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	if visited["args-file"] && parsed.argsFile == "" {
		writeString(streams.stderr, "error: --args-file must not be empty\n\n")
		printCallUsage(streams.stderr)
		return callArgs{}, exitUsage, true
	}
	parsed.toolID = toolID
	return parsed, exitOK, false
}

func buildCallArgsJSON(parsed callArgs, stdin io.Reader) (json.RawMessage, int, error) {
	var obj map[string]any
	if parsed.hasArgs {
		var err error
		obj, err = decodeArgsObject([]byte(parsed.argsJSON))
		if err != nil {
			return nil, exitUsage, fmt.Errorf("invalid --args: %w", err)
		}
	} else if parsed.argsFile != "" {
		data, err := readBoundedArgsSource(parsed.argsFile, stdin)
		if err != nil {
			return nil, exitError, err
		}
		obj, err = decodeArgsObject(data)
		if err != nil {
			return nil, exitError, fmt.Errorf("invalid --args-file %q: %w", parsed.argsFile, err)
		}
	}

	if len(parsed.argPairs) > 0 {
		if obj == nil {
			obj = make(map[string]any, len(parsed.argPairs))
		}
		for _, pair := range parsed.argPairs {
			key, rawVal, hasEq := strings.Cut(pair, "=")
			if !hasEq || key == "" {
				return nil, exitUsage, fmt.Errorf("invalid --arg %q: expected key=value", pair)
			}
			obj[key] = parseArgValue(rawVal)
		}
	}

	if obj == nil {
		return nil, exitOK, nil
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return nil, exitError, fmt.Errorf("encode tool arguments: %w", err)
	}
	return json.RawMessage(encoded), exitOK, nil
}

func readBoundedArgsSource(path string, stdin io.Reader) ([]byte, error) {
	var r io.Reader
	if path == "-" {
		r = stdin
	} else {
		//nolint:gosec // G304: --args-file path is explicitly provided by the local CLI user
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open --args-file %q: %w", path, err)
		}
		defer func() { _ = f.Close() }()
		r = f
	}

	data, err := io.ReadAll(io.LimitReader(r, maxCallArgsBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read --args-file %q: %w", path, err)
	}
	if len(data) > maxCallArgsBytes {
		return nil, fmt.Errorf("--args-file %q exceeds %d byte limit", path, maxCallArgsBytes)
	}
	return data, nil
}

func decodeArgsObject(data []byte) (map[string]any, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, errors.New("expected a JSON object")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing data after JSON object")
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("must be a JSON object")
	}
	return obj, nil
}

func parseArgValue(raw string) any {
	if raw == "" {
		return ""
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()

	var v any
	if err := dec.Decode(&v); err != nil {
		return raw
	}
	var trailing any
	if !errors.Is(dec.Decode(&trailing), io.EOF) {
		return raw
	}
	return v
}

func runCallResultSlice(ctx context.Context, client *daemon.Client, parsed callArgs, streams appIO) int {
	sliceRes, err := client.GetResult(ctx, parsed.resultID, parsed.selectExpr, parsed.offset, parsed.maxBytes)
	if err != nil {
		writeAPIError(streams.stderr, err)
		return exitError
	}

	if parsed.jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(sliceRes); err != nil {
			writef(streams.stderr, "error: encode result slice: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if err := writeResultSliceOutput(streams.stdout, streams.stderr, sliceRes); err != nil {
		writef(streams.stderr, "error: write result slice: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeResultSliceOutput(stdout, stderr io.Writer, sliceRes *resultcache.SliceResult) error {
	if sliceRes.Content != "" {
		if _, err := io.WriteString(stdout, sliceRes.Content); err != nil {
			return err
		}
		if !strings.HasSuffix(sliceRes.Content, "\n") {
			if _, err := io.WriteString(stdout, "\n"); err != nil {
				return err
			}
		}
	}
	if sliceRes.Truncated {
		writef(stderr, "[truncated: showing %d/%d bytes from offset %d; next: hub call --result-id %s --offset %d]\n",
			sliceRes.Returned, sliceRes.TotalBytes, sliceRes.Offset, sliceRes.ResultID, sliceRes.NextOffset)
	}
	return nil
}

func runCallToolInvoke(
	ctx context.Context,
	client *daemon.Client,
	cwd string,
	parsed callArgs,
	rawArgs json.RawMessage,
	streams appIO,
) int {
	resp, err := client.CallTool(ctx, daemon.ToolCallRequest{
		ID:       parsed.toolID,
		Args:     rawArgs,
		Profile:  parsed.profile,
		Cwd:      cwd,
		MaxBytes: parsed.maxBytes,
	})
	if err != nil {
		writeAPIError(streams.stderr, err)
		return exitError
	}

	if parsed.jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(resp); err != nil {
			writef(streams.stderr, "error: encode tool call response: %v\n", err)
			return exitError
		}
		if resp.IsError {
			return exitError
		}
		return exitOK
	}

	if err := writeToolCallOutput(streams.stdout, resp); err != nil {
		writef(streams.stderr, "error: write tool call output: %v\n", err)
		return exitError
	}
	if resp.ArgumentNote != "" {
		writef(streams.stderr, "%s\n", resp.ArgumentNote)
	}
	if resp.ResultID != "" {
		nextOffset := extractOverflowOffset(resp.ResultID, resp.Content)
		writef(streams.stderr, "[overflow cached as result_id=%s; inspect with: hub call --result-id %s --select '<jq>' | --offset %d]\n",
			resp.ResultID, resp.ResultID, nextOffset)
	}
	if resp.IsError {
		return exitError
	}
	return exitOK
}

func writeToolCallOutput(w io.Writer, resp *daemon.ToolCallResponse) error {
	if len(resp.Content) > 0 {
		for _, block := range resp.Content {
			if err := renderContentBlock(w, block); err != nil {
				return err
			}
		}
		return nil
	}
	if resp.StructuredContent != nil {
		return writeIndentedJSON(w, resp.StructuredContent)
	}
	return nil
}

func renderContentBlock(w io.Writer, block any) error {
	m, ok := block.(map[string]any)
	if !ok {
		return writeIndentedJSON(w, block)
	}

	blockType, _ := m["type"].(string)
	switch blockType {
	case "text":
		text, _ := m["text"].(string)
		return writeTextWithNewline(w, text)
	case "image":
		mime, _ := m["mimeType"].(string)
		data, _ := m["data"].(string)
		_, err := fmt.Fprintf(w, "[image: %s, %d bytes base64]\n", mime, len(data))
		return err
	case "audio":
		mime, _ := m["mimeType"].(string)
		data, _ := m["data"].(string)
		_, err := fmt.Fprintf(w, "[audio: %s, %d bytes base64]\n", mime, len(data))
		return err
	case "resource_link":
		name, _ := m["name"].(string)
		uri, _ := m["uri"].(string)
		_, err := fmt.Fprintf(w, "[resource_link: %s (%s)]\n", name, uri)
		return err
	case "resource":
		return renderResourceBlock(w, m)
	default:
		return writeIndentedJSON(w, m)
	}
}

func renderResourceBlock(w io.Writer, m map[string]any) error {
	res, _ := m["resource"].(map[string]any)
	uri, _ := res["uri"].(string)
	if _, err := fmt.Fprintf(w, "[resource: %s]\n", uri); err != nil {
		return err
	}
	if text, ok := res["text"].(string); ok && text != "" {
		return writeTextWithNewline(w, text)
	}
	if blob, ok := res["blob"].(string); ok && blob != "" {
		_, err := fmt.Fprintf(w, "[blob: %d bytes base64]\n", len(blob))
		return err
	}
	return nil
}

func writeTextWithNewline(w io.Writer, text string) error {
	if text == "" {
		return nil
	}
	if _, err := io.WriteString(w, text); err != nil {
		return err
	}
	if !strings.HasSuffix(text, "\n") {
		_, err := io.WriteString(w, "\n")
		return err
	}
	return nil
}

// extractOverflowOffset reads the next byte offset from the output-guard
// call_read(...) footer matching resultID, ignoring any offset= text inside
// upstream tool output previews.
func extractOverflowOffset(resultID string, content []any) int {
	offset := 0
	for _, block := range content {
		m, ok := block.(map[string]any)
		if !ok {
			continue
		}
		if blockType, _ := m["type"].(string); blockType != "text" {
			continue
		}
		text, _ := m["text"].(string)
		for _, sub := range overflowOffsetPattern.FindAllStringSubmatch(text, -1) {
			if len(sub) != 3 {
				continue
			}
			if resultID != "" && sub[1] != resultID {
				continue
			}
			if n, err := strconv.Atoi(sub[2]); err == nil && n >= 0 {
				offset = n
			}
		}
	}
	return offset
}

func printDiscoverUsage(w io.Writer) {
	writeString(w, `Usage: hub discover [query...] [--server <name|*>] [--profile <name>] [--limit N] [--json]

Options:
  --server     Filter to a single server, or '*' to list server status
  --profile    Optional server profile filter
  --limit      Maximum number of matching tools to return
  --json       Output search response as JSON
`)
}

func printSchemaUsage(w io.Writer) {
	writeString(w, `Usage: hub schema <tool-id> [--profile <name>] [--json]

Options:
  --profile    Optional server profile filter
  --json       Output tool detail as JSON
`)
}

func printCallUsage(w io.Writer) {
	writeString(w, `Usage: hub call <tool-id> [--args JSON | --args-file path] [--arg key=value]... [--max-bytes N] [--profile <name>] [--json]
       hub call --result-id <id> [--select jq-expr] [--offset N] [--max-bytes N] [--json]

Options:
  --args         JSON object of tool arguments
  --args-file    Path to JSON object file of tool arguments, or '-' for stdin
  --arg          Key=value argument override (repeatable; JSON-parsed or raw string)
  --result-id    Inspect a cached oversized result by ID instead of invoking a tool
  --select       jq expression to project cached JSON output (requires --result-id)
  --offset       Byte offset for slicing cached output (requires --result-id)
  --max-bytes    Maximum output bytes
  --profile      Optional server profile filter
  --json         Output raw JSON response
`)
}
