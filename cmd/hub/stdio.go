package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

type mcpBridgeConn interface {
	io.ReadWriteCloser
	CloseWrite() error
}

func runStdio(ctx context.Context, args []string, streams appIO) int {
	fs := newFlagSet("stdio")
	modeFlag := fs.String("mode", daemon.ModePassthrough, "proxy mode (passthrough|meta)")
	profileFlag := fs.String("profile", "", "optional server profile filter")

	if code, done := parseFlags(fs, args, streams, printStdioUsage); done {
		return code
	}
	if fs.NArg() > 0 {
		writef(streams.stderr, "error: unexpected argument %q\n\n", fs.Arg(0))
		printStdioUsage(streams.stderr)
		return exitUsage
	}

	mode := strings.TrimSpace(*modeFlag)
	if mode != daemon.ModePassthrough && mode != daemon.ModeMeta {
		writef(streams.stderr, "error: unsupported --mode %q (must be %q or %q)\n", mode, daemon.ModePassthrough, daemon.ModeMeta)
		return exitUsage
	}

	// Stdio mode reserves stdout strictly for MCP JSON-RPC frames; all logs go to stderr.
	logger := slog.New(slog.NewTextHandler(streams.stderr, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	conn, err := connectStdioSession(sigCtx, mode, strings.TrimSpace(*profileFlag), logger)
	if err != nil {
		logger.Error("failed to connect stdio MCP session", "func", "main.runStdio", "error", err)
		return exitError
	}
	defer func() { _ = conn.Close() }()

	if err := bridgeStdio(sigCtx, streams.stdin, streams.stdout, conn); err != nil {
		logger.Error("stdio MCP bridge failed", "func", "main.runStdio", "error", err)
		return exitError
	}
	return exitOK
}

func connectStdioSession(
	ctx context.Context,
	mode, profile string,
	logger *slog.Logger,
) (*daemon.MCPConn, error) {
	runtimeDir, err := config.RuntimeDir()
	if err != nil {
		return nil, fmt.Errorf("resolve runtime dir: %w", err)
	}
	configPath, err := config.ConfigPath()
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	cacheDir, err := config.CacheDir()
	if err != nil {
		return nil, fmt.Errorf("resolve cache dir: %w", err)
	}
	authDir, err := config.AuthDir()
	if err != nil {
		return nil, fmt.Errorf("resolve auth dir: %w", err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		logger.Warn("failed to resolve working directory", "func", "main.connectStdioSession", "error", err)
		cwd = ""
	}

	if _, err := daemon.EnsureRunning(ctx, daemon.EnsureOptions{
		RuntimeDir:    runtimeDir,
		ConfigPath:    configPath,
		CacheDir:      cacheDir,
		AuthDir:       authDir,
		ClientVersion: Version,
		Logger:        logger,
	}); err != nil {
		return nil, err
	}

	return daemon.DialMCP(ctx, daemon.DialMCPOptions{
		SocketPath: config.SocketPath(runtimeDir),
		Mode:       mode,
		Profile:    profile,
		Cwd:        cwd,
		Version:    Version,
	})
}

func bridgeStdio(ctx context.Context, stdin io.Reader, stdout io.Writer, conn mcpBridgeConn) error {
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopCancel()

	stdinDone := make(chan struct{})
	stdinErrCh := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(conn, stdin)
		// Signal completion before half-closing conn so the reader side knows
		// whether stdin triggered EOF vs an unexpected daemon disconnect.
		close(stdinDone)
		closeWriteErr := conn.CloseWrite()
		if copyErr == nil && closeWriteErr != nil && !errors.Is(closeWriteErr, net.ErrClosed) {
			copyErr = closeWriteErr
		}
		stdinErrCh <- copyErr
	}()

	_, readErr := io.Copy(stdout, conn)
	_ = conn.Close()

	if ctx.Err() != nil {
		return nil
	}
	if readErr != nil && !errors.Is(readErr, net.ErrClosed) {
		return fmt.Errorf("read from daemon: %w", readErr)
	}

	select {
	case <-stdinDone:
		if err := <-stdinErrCh; err != nil && !errors.Is(err, net.ErrClosed) {
			return fmt.Errorf("write to daemon: %w", err)
		}
	default:
	}
	return nil
}

func printStdioUsage(w io.Writer) {
	writeString(w, `Usage: hub stdio [--mode passthrough|meta] [--profile <name>]

Options:
  --mode       MCP proxy mode: passthrough or meta (default: passthrough)
  --profile    Optional server profile filter
`)
}
