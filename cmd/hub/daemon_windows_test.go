package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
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

// Shared servers inherit the daemon's working directory, so one that serves its
// working folder must find no token there.
func TestSharedServerFolderHoldsNoToken(t *testing.T) {
	h := newE2EHarness(t, buildHubBinary(t, e2eVersion))
	cfg := config.Default()
	cfg.Daemon.Listen = "127.0.0.1:0"
	cfg.Servers["shrd"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      []string{e2eMockFlag, "echo"},
		Scope:     config.ScopeShared,
	}
	require.NoError(t, config.Save(h.cfgPath, cfg))

	session, closeSession := h.connectMCP(t, t.TempDir(), nil)
	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "shrd__echo"})
	require.NoError(t, err)
	cwd := decodeEchoResult(t, res).Cwd
	closeSession()

	require.FileExists(t, config.HTTPTokenPath(h.runtimeDir), "the token must exist for this to prove anything")
	entries, err := os.ReadDir(cwd)
	require.NoError(t, err)
	assert.Empty(t, entries, "server working folder %s", cwd)
}
