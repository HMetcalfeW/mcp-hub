package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/signal"
	"strings"
	"syscall"

	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

func runDaemon(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("daemon")
	logLevelFlag := fs.String("log-level", "info", "log level (debug|info|warn|error)")

	if code, done := parseFlags(fs, args, streams, printDaemonUsage); done {
		return code
	}
	if fs.NArg() > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(0))
		printDaemonUsage(streams.stderr)
		return exitUsage
	}

	level, err := parseLogLevel(*logLevelFlag)
	if err != nil {
		writef(streams.stderr, "error: %v\n\n", err)
		printDaemonUsage(streams.stderr)
		return exitUsage
	}

	logger := slog.New(slog.NewTextHandler(streams.stderr, &slog.HandlerOptions{
		Level: level,
	}))

	d, err := daemon.New(daemon.Options{
		Version: Version,
		Logger:  logger,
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
	writeString(w, `Usage: hub daemon [--log-level debug|info|warn|error]

Options:
  --log-level    Structured log level written to stderr (default: info)
`)
}
