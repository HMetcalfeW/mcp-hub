package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"unicode"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

func runTools(ctx context.Context, args []string, streams appIO) int {
	if len(args) > 0 && (args[0] == "hide" || args[0] == "show") {
		return runToolsEdit(ctx, args[0], args[1:], streams)
	}

	fs := newFlagSet("tools")
	jsonOut := fs.Bool("json", false, "output tools as JSON")
	profile := fs.String("profile", "", "optional server profile filter")
	positionals, err := parseInterspersedFlags(fs, args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		printToolsUsage(streams.stdout)
		return exitOK
	case err != nil:
		writef(streams.stderr, "error: %v\n\n", err)
	case len(positionals) > 1:
		writef(streams.stderr, "error: unexpected argument %q\n\n", positionals[1])
	}
	if err != nil || len(positionals) > 1 {
		printToolsUsage(streams.stderr)
		return exitUsage
	}

	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	client, cwd, err := ensureDaemonClient(sigCtx, streams.stderr)
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}
	resp, err := client.ListTools(sigCtx, daemon.ToolsListRequest{
		Server:  strings.Join(positionals, ""),
		Profile: strings.TrimSpace(*profile),
		Cwd:     cwd,
	})
	if err != nil {
		writeAPIError(streams.stderr, err)
		return exitError
	}
	if *jsonOut {
		err = json.NewEncoder(streams.stdout).Encode(resp)
	} else {
		err = writeToolsList(streams.stdout, resp)
	}
	if err != nil {
		writef(streams.stderr, "error: write tools: %v\n", err)
		return exitError
	}
	return exitOK
}

func writeToolsList(w io.Writer, resp *daemon.ToolsListResponse) error {
	var b strings.Builder
	for _, srv := range resp.Servers {
		hidden := 0
		for _, tool := range srv.Tools {
			if tool.Reason != nil && tool.Reason.Code == daemon.ReasonHidden {
				hidden++
			}
		}
		fmt.Fprintf(&b, "%s: %s, %d tools, %d hidden\n", srv.Name, srv.Status, len(srv.Tools), hidden)
		if srv.Reason != nil && srv.Reason.Detail != "" {
			fmt.Fprintf(&b, "  %s\n", printableText(srv.Reason.Detail))
		}
		tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		for _, tool := range srv.Tools {
			by := ""
			switch {
			case tool.Reason == nil:
			case tool.Reason.Code == daemon.ReasonHidden:
				by = "hidden by " + tool.Reason.Detail
			default:
				by = tool.Reason.Code + ": " + tool.Reason.Detail
			}
			// A server chooses its tool names, so they are quoted where odd.
			writef(tw, "  %s\t%s\t%s\n", printableName(tool.Name), tool.Tier, by)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		for _, pattern := range srv.Unmatched {
			fmt.Fprintf(&b, "  matches no tool: %q\n", pattern)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func printableName(name string) string {
	if quoted := fmt.Sprintf("%q", name); quoted != `"`+name+`"` {
		return quoted
	}
	return name
}

// printableText quotes text with anything but printable characters in it.
func printableText(text string) string {
	if strings.ContainsFunc(text, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return fmt.Sprintf("%q", text)
	}
	return text
}

// writeUnmatched warns of patterns that match no tool, which hide nothing.
func writeUnmatched(w io.Writer, server string, patterns []string) {
	for _, pattern := range patterns {
		writef(w, "warning: server %s: pattern %q matches no tool\n", server, pattern)
	}
}

// runToolsEdit changes a server's only_tools and hide_tools settings.
func runToolsEdit(ctx context.Context, verb string, args []string, streams appIO) int {
	if slices.Contains(args, "-h") || slices.Contains(args, "--help") {
		printToolsUsage(streams.stdout)
		return exitOK
	}
	if len(args) < 2 {
		writef(streams.stderr, "error: hub tools %s needs a server and at least one pattern\n\n", verb)
		printToolsUsage(streams.stderr)
		return exitUsage
	}
	name, patterns := args[0], args[1:]
	cfgPath, err := config.ConfigPath()
	if err != nil {
		writef(streams.stderr, "error: resolve config path: %v\n", err)
		return exitError
	}
	saved, err := config.Update(cfgPath, func(cfg *config.Config) error {
		srv, ok := cfg.Servers[name]
		if !ok {
			return fmt.Errorf("server %q is not in %s; a repository's own servers are set in its %s",
				name, cfgPath, config.RepoConfigFileName)
		}
		for _, p := range patterns {
			if verb == "hide" {
				srv.HideTools = appendNew(srv.HideTools, p)
				continue
			}
			srv.HideTools = slices.DeleteFunc(srv.HideTools, func(have string) bool { return have == p })
			if srv.OnlyTools != nil {
				srv.OnlyTools = appendNew(srv.OnlyTools, p)
			}
		}
		cfg.Servers[name] = srv
		return nil
	})
	if err != nil {
		writef(streams.stderr, "error: %v\n", err)
		return exitError
	}
	bestEffortReload(ctx, streams.stderr)

	srv := saved.Servers[name]
	writef(streams.stdout, "server %s: only_tools = %q, hide_tools = %q\n", name, srv.OnlyTools, srv.HideTools)
	reportPatterns(streams.stdout, verb, name, srv, patterns)
	return exitOK
}

// reportPatterns says which patterns match nothing in the catalog, and which
// shown ones another setting still hides.
func reportPatterns(w io.Writer, verb, name string, srv config.ServerConfig, patterns []string) {
	var entry catalog.ServerEntry
	var indexed bool
	if cat := loadCatalogBestEffort(); cat != nil {
		entry, indexed = cat.Servers[name]
	}
	if !indexed || len(entry.Tools) == 0 {
		writef(w, "its tools are not known yet; 'hub tools %s' lists them\n", name)
		return
	}
	names := make([]string, len(entry.Tools))
	for i, te := range entry.Tools {
		names[i] = te.Name
	}
	for _, p := range patterns {
		matched := config.ToolFilter{Only: []string{p}}
		if verb == "hide" {
			matched = config.ToolFilter{Hide: []string{p}}
		}
		found := false
		for _, n := range names {
			if (matched.Hidden(n) != "") != (verb == "hide") {
				continue
			}
			found = true
			if by := srv.ToolFilter().Hidden(n); verb == "show" && by != "" {
				writef(w, "%s is still hidden by %s\n", printableName(n), by)
			}
		}
		if !found {
			writef(w, "%q matches no tool of %s\n", p, name)
		}
	}
}

func appendNew(list []string, item string) []string {
	if slices.Contains(list, item) {
		return list
	}
	return append(list, item)
}

func printToolsUsage(w io.Writer) {
	writeString(w, `Usage: hub tools [server] [--json] [--profile <name>]
       hub tools hide <server> <pattern>...
       hub tools show <server> <pattern>...

Lists each server's tools, and which are hidden and by what. hide adds patterns to the server's hide_tools.
show removes them from it, and adds them to only_tools if the server has that
list.
A pattern is a tool name, in which "*" stands for any run of characters.
Like "hub add", hide and show rewrite config.toml and drop its comments.
`)
}
