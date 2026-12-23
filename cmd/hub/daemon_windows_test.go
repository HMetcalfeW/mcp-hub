package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

// Windows cannot delete a process's working directory, so an auto-started daemon
// must not keep the one its first client ran in.
func TestAutoStartedDaemonLeavesProjectDeletable(t *testing.T) {
	h := newE2EHarness(t, buildHubBinary(t, e2eVersion))
	project := filepath.Join(t.TempDir(), "project")
	require.NoError(t, os.Mkdir(project, 0o700))

	_, stderr, code := h.runHubInDirWithEnv(t, project, nil, "discover", "list")
	require.Equal(t, exitOK, code, "stderr: %s", stderr)

	health, err := daemon.NewClient(config.SocketPath(h.runtimeDir)).Health(context.Background())
	require.NoError(t, err, "the daemon must still be running for this to prove anything")
	require.Positive(t, health.PID)

	assert.NoError(t, os.Remove(project))
}
