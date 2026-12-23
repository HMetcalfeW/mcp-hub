// Command hub provides the mcp-hub CLI and local Unix-socket MCP multiplexer daemon.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

// Version is the hub binary version, overridden at build time via
// -ldflags "-X main.Version=...".
var Version = "dev"

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

type appIO struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
}

type versionResponse struct {
	Version string `json:"version"`
}

func main() {
	os.Exit(run(context.Background(), os.Args[1:], appIO{
		stdin:  os.Stdin,
		stdout: os.Stdout,
		stderr: os.Stderr,
	}))
}

func run(ctx context.Context, args []string, streams appIO) int {
	if len(args) == 0 {
		writeLine(streams.stderr, "error: subcommand is required")
		writeLine(streams.stderr, "")
		printUsage(streams.stderr)
		return exitUsage
	}

	switch args[0] {
	case "daemon":
		return runDaemon(ctx, args[1:], streams)
	case "stdio":
		return runStdio(ctx, args[1:], streams)
	case "sync":
		return runSync(ctx, args[1:], streams)
	case "discover":
		return runDiscover(ctx, args[1:], streams)
	case "schema":
		return runSchema(ctx, args[1:], streams)
	case "tools":
		return runTools(ctx, args[1:], streams)
	case "call":
		return runCall(ctx, args[1:], streams)
	case "add":
		return runAdd(ctx, args[1:], streams)
	case "import":
		return runImport(ctx, args[1:], streams)
	case "rm":
		return runRm(ctx, args[1:], streams)
	case "ls":
		return runLs(ctx, args[1:], streams)
	case "login":
		return runLogin(ctx, args[1:], streams)
	case "logout":
		return runLogout(ctx, args[1:], streams)
	case "trust":
		return runTrust(ctx, args[1:], streams)
	case "untrust":
		return runUntrust(ctx, args[1:], streams)
	case "version":
		return runVersion(args[1:], streams)
	case "help", "-h", "--help":
		printUsage(streams.stdout)
		return exitOK
	default:
		writef(streams.stderr, "error: unknown subcommand %q\n\n", args[0])
		printUsage(streams.stderr)
		return exitUsage
	}
}

func runVersion(args []string, streams appIO) int {
	fs := newFlagSet("version")
	jsonOut := fs.Bool("json", false, "output version as JSON")

	if code, done := parseFlags(fs, args, streams, printVersionUsage); done {
		return code
	}
	if fs.NArg() > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(0))
		printVersionUsage(streams.stderr)
		return exitUsage
	}

	if *jsonOut {
		if err := json.NewEncoder(streams.stdout).Encode(versionResponse{Version: Version}); err != nil {
			writef(streams.stderr, "error: encode version: %v\n", err)
			return exitError
		}
		return exitOK
	}

	if _, err := fmt.Fprintf(streams.stdout, "hub %s\n", Version); err != nil {
		writef(streams.stderr, "error: write version: %v\n", err)
		return exitError
	}
	return exitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	// Suppress stdlib flag's built-in error/usage writes so every subcommand
	// routes help to stdout and errors to stderr deterministically.
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string, streams appIO, usage func(io.Writer)) (int, bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			usage(streams.stdout)
			return exitOK, true
		}
		writef(streams.stderr, "error: %v\n\n", err)
		usage(streams.stderr)
		return exitUsage, true
	}
	return exitOK, false
}

func printUsage(w io.Writer) {
	writeString(w, `Usage: hub <subcommand> [options]

Subcommands:
  daemon    Run the mcp-hub Unix-socket daemon in the foreground
  stdio     Bridge MCP JSON-RPC over stdin/stdout to the local daemon
  sync      Cold-sync configured upstream tool schemas into catalog.json
  discover  Search tools and list server catalog status
  schema    Inspect the full schema and annotations of a tool
  call      Invoke a tool or slice a cached oversized result
  tools     See what each tool costs, and hide or show tools
  add       Register an upstream MCP server in config.toml
  import    Import MCP server definitions from Claude, Cursor, or Codex
  rm        Remove a configured upstream MCP server
  ls        List configured upstream MCP servers and runtime status
  login     Authenticate an OAuth 2.1 HTTP upstream MCP server
  logout    Remove stored OAuth credentials for an upstream MCP server
  trust     Audit and SHA-256 pin a repo-local .mcp-hub.toml file
  untrust   Remove a repo-local .mcp-hub.toml file from the trust store
  version   Print the hub version
  help      Show this help message
`)
}

func printVersionUsage(w io.Writer) {
	writeString(w, `Usage: hub version [--json]

Options:
  --json    Output version as JSON
`)
}

func writeString(w io.Writer, s string) {
	_, _ = io.WriteString(w, s)
}

func writeLine(w io.Writer, s string) {
	_, _ = fmt.Fprintln(w, s)
}

func writef(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
