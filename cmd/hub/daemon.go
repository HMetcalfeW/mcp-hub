package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os/signal"
	"strings"
	"syscall"

	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

type daemonArgs struct {
	level              slog.Level
	listenAddr         string
	listenAddrOverride bool
}

func runDaemon(ctx context.Context, args []string, streams appIO) int {
	parsed, code, done := parseDaemonArgs(args, streams)
	if done {
		return code
	}

	logger := slog.New(slog.NewTextHandler(daemon.LogWriter(streams.stderr), &slog.HandlerOptions{
		Level: parsed.level,
	}))

	d, err := daemon.New(daemon.Options{
		Version:            Version,
		ListenAddr:         parsed.listenAddr,
		ListenAddrOverride: parsed.listenAddrOverride,
		Logger:             logger,
	})
	if err != nil {
		logger.Error("failed to initialize daemon", "func", "main.runDaemon", "error", err)
		return exitError
	}

	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := d.Run(sigCtx); err != nil {
		if errors.Is(err, daemon.ErrAlreadyRunning) {
			logger.Error("daemon already running", "func", "main.runDaemon", "error", err)
			return exitError
		}
		logger.Error("daemon exited with error", "func", "main.runDaemon", "error", err)
		return exitError
	}

	logger.Info("daemon stopped", "func", "main.runDaemon")
	return exitOK
}

func parseDaemonArgs(args []string, streams appIO) (daemonArgs, int, bool) {
	fs := newFlagSet("daemon")
	logLevelFlag := fs.String("log-level", "info", "log level (debug|info|warn|error)")
	listenFlag := fs.String("listen", "", "opt-in loopback TCP address for Streamable HTTP /mcp (overrides [daemon].listen)")

	if code, done := parseFlags(fs, args, streams, printDaemonUsage); done {
		return daemonArgs{}, code, true
	}
	if fs.NArg() > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(0))
		printDaemonUsage(streams.stderr)
		return daemonArgs{}, exitUsage, true
	}

	level, err := parseLogLevel(*logLevelFlag)
	if err != nil {
		writef(streams.stderr, "error: %v\n\n", err)
		printDaemonUsage(streams.stderr)
		return daemonArgs{}, exitUsage, true
	}

	var listenSet bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "listen" {
			listenSet = true
		}
	})

	listenVal := strings.TrimSpace(*listenFlag)
	if listenVal != "" {
		if _, _, err := netutil.ValidateLoopbackListenAddr(listenVal); err != nil {
			writef(streams.stderr, "error: invalid --listen: %v\n\n", err)
			printDaemonUsage(streams.stderr)
			return daemonArgs{}, exitUsage, true
		}
	}

	return daemonArgs{
		level:              level,
		listenAddr:         listenVal,
		listenAddrOverride: listenSet,
	}, exitOK, false
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid --log-level %q (must be debug, info, warn, or error)", raw)
	}
}

func printDaemonUsage(w io.Writer) {
	writeString(w, `Usage: hub daemon [--log-level debug|info|warn|error] [--listen <loopback-addr>]

Options:
  --log-level    Structured log level written to stderr (default: info)
  --listen       Opt-in loopback TCP address for Streamable HTTP /mcp (e.g., 127.0.0.1:8765, [::1]:8765, localhost:8765; overrides [daemon].listen)
`)
}
