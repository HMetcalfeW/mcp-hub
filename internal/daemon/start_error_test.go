package daemon

import (
	"context"
	"errors"
	"log/slog"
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
	for _, tc := range []struct {
		name   string
		before func(*slog.Logger)
		flag   int
		during func(*slog.Logger)
		want   string
	}{
		{name: "the reason", during: func(l *slog.Logger) { l.Error("failed", "func", "main", "error", reason) }, want: reason.Error()},
		{name: "one word", during: func(l *slog.Logger) { l.Error("failed", "error", "EOF", "pid", 1) }, want: "EOF"},
		{name: "no error attribute", during: func(l *slog.Logger) { l.Error("no room", "pid", 1) }, want: `msg="no room" pid=1`},
		{name: "the last one, with other lines after it", during: func(l *slog.Logger) {
			l.Error("failed", "error", "an older one")
			l.Error("failed", "error", reason)
			l.Info("bye", "error", "not this")
		}, want: reason.Error()},
		{name: "after a long log", during: func(l *slog.Logger) {
			for range 3 {
				l.Info(strings.Repeat("x", lastLogBytes/2))
			}
			l.Error("failed", "error", reason)
		}, want: reason.Error()},
		{name: "a log that started again", before: func(l *slog.Logger) { l.Info(strings.Repeat("x", 5000)) }, flag: os.O_TRUNC,
			during: func(l *slog.Logger) { l.Error("failed", "error", reason) }, want: reason.Error()},
		{name: "an error from before this start", before: func(l *slog.Logger) { l.Error("failed", "error", reason) },
			during: func(l *slog.Logger) { l.Info("starting") }},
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
			assert.Contains(t, err.Error(), "its log: "+path)
			assert.Contains(t, err.Error(), "timed out after 120ms")
			if tc.want == "" {
				assert.NotContains(t, err.Error(), "did not start")
				return
			}
			assert.True(t, strings.HasPrefix(err.Error(), "the daemon did not start: "+tc.want+" (its log: "), err.Error())
		})
	}
}
