package daemon

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestAStartThatFailsSaysWhy(t *testing.T) {
	t.Parallel()

	reason := errors.New(`invalid config: "a" = 1` + "\nline 2")
	write := func(t *testing.T, path string, flag int, log func(*slog.Logger)) {
		t.Helper()
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|flag, 0o600)
		require.NoError(t, err)
		log(slog.New(slog.NewTextHandler(file, nil)))
		require.NoError(t, file.Close())
	}
	// What a server sends may look like the daemon's own line.
	forged := `x level=ERROR msg="the daemon failed" func=daemon.LogFailure error="a password"`
	for _, tc := range []struct {
		name   string
		before func(*slog.Logger)
		flag   int
		during func(*slog.Logger)
		want   string
	}{
		{name: "the reason", during: func(l *slog.Logger) { LogFailure(l, reason) }, want: reason.Error()},
		{name: "one word", during: func(l *slog.Logger) { LogFailure(l, errors.New("EOF")) }, want: "EOF"},
		{name: "the last one, with other lines after it", during: func(l *slog.Logger) {
			LogFailure(l, errors.New("an older one"))
			LogFailure(l, reason)
			l.Error("daemon already running", "func", "main.runDaemon", "error", ErrAlreadyRunning)
			l.Info("bye")
		}, want: reason.Error()},
		{name: "after a long log", during: func(l *slog.Logger) {
			for range 3 {
				l.Info(strings.Repeat("x", lastLogBytes/2))
			}
			LogFailure(l, reason)
		}, want: reason.Error()},
		{name: "a log that started again", before: func(l *slog.Logger) { l.Info(strings.Repeat("x", 5000)) }, flag: os.O_TRUNC,
			during: func(l *slog.Logger) { LogFailure(l, reason) }, want: reason.Error()},
		{name: "an error from before this start", before: func(l *slog.Logger) { LogFailure(l, reason) },
			during: func(l *slog.Logger) { l.Info("starting") }},
		{name: "further back than the end that is read", during: func(l *slog.Logger) {
			LogFailure(l, reason)
			l.Info(strings.Repeat("x", lastLogBytes))
		}},
		{name: "what a server says", during: func(l *slog.Logger) {
			l.Error("upstream log message", "func", "pool.sharedLoggingHandler", "server", "a", "data", "a password")
			l.Error(forged, "data", forged)
			l.Info("upstream log message", "data", "x\n"+forged)
		}},
		{name: "another daemon runs", during: func(l *slog.Logger) {
			l.Error("daemon already running", "func", "main.runDaemon", "error", ErrAlreadyRunning)
		}},
		{name: "nothing written", during: func(*slog.Logger) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			path := config.LogPath(runtimeDir)
			if tc.before != nil {
				write(t, path, 0, tc.before)
			}
			started := false
			_, err := EnsureRunning(t.Context(), EnsureOptions{
				RuntimeDir: runtimeDir,
				SpawnFunc: func(context.Context) error {
					if !started {
						write(t, path, tc.flag|os.O_APPEND, tc.during)
					}
					started = true
					return nil
				},
				StartTimeout: 120 * time.Millisecond,
				PollInterval: 20 * time.Millisecond,
			})
			require.Error(t, err)
			var cause net.Error
			require.ErrorAs(t, err, &cause)
			assert.Contains(t, err.Error(), "its log: "+path)
			assert.Contains(t, err.Error(), "timed out after 120ms")
			assert.NotContains(t, err.Error(), "password")
			if tc.want == "" {
				assert.True(t, strings.HasPrefix(err.Error(), "daemon health check at "), err.Error())
				return
			}
			assert.True(t, strings.HasPrefix(err.Error(), "the daemon did not start: "+tc.want+" (its log: "), err.Error())
		})
	}
}

// A daemon that is stopped or stuck takes the connection and never answers.
func TestADaemonThatNeverAnswersIsGivenUp(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", config.SocketPath(runtimeDir))
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	lock, err := AcquireDaemonLock(runtimeDir)
	require.NoError(t, err)
	defer func() { _ = lock.Release() }()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err = EnsureRunning(ctx, EnsureOptions{RuntimeDir: runtimeDir, StartTimeout: 100 * time.Millisecond})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "timed out after 100ms")
	require.NoError(t, ctx.Err())

	// Ctrl-C ends the command during that first question too.
	stopped, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	asked := time.Now()
	_, err = EnsureRunning(stopped, EnsureOptions{RuntimeDir: runtimeDir, StartTimeout: 10 * time.Second})
	require.Error(t, err)
	assert.Less(t, time.Since(asked), 5*time.Second, "it went on after the caller had stopped")
}
