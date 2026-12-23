//go:build unix

package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// On Unix a spawned daemon keeps its caller's working directory, which relative
// paths in a shared server's definition depend on.
func TestSpawnedDaemonKeepsCallerDirectory(t *testing.T) {
	runtimeDir := shortTempDir(t)
	caller := shortTempDir(t)
	t.Chdir(caller)
	t.Setenv(testSpawnEnv, "1")
	t.Setenv(config.EnvConfigPath, writeTestConfig(t, runtimeDir, config.Default()))
	t.Setenv(config.EnvRuntimeDir, runtimeDir)
	t.Setenv(config.EnvCacheDir, filepath.Join(runtimeDir, "cache"))
	t.Setenv(config.EnvAuthDir, filepath.Join(runtimeDir, "auth"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	health, err := EnsureRunning(ctx, EnsureOptions{
		RuntimeDir:   runtimeDir,
		SpawnFunc:    DefaultSpawnFunc(runtimeDir),
		StartTimeout: 4 * time.Second,
		PollInterval: 25 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		testutil.TerminatePID(health.PID)
		reapOrWaitProcessGone(t, health.PID)
	})

	raw, err := os.ReadFile(config.LogPath(runtimeDir))
	require.NoError(t, err)
	_, after, found := strings.Cut(string(raw), testSpawnDirPrefix)
	require.True(t, found, "log: %s", raw)
	got, _, _ := strings.Cut(after, "\n")

	want, err := filepath.EvalSymlinks(caller)
	require.NoError(t, err)
	got, err = filepath.EvalSymlinks(got)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}
