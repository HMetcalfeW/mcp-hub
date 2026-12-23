//go:build unix

package pool

import (
	"encoding/json"
	"log/slog"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// detach takes a child out of its parent's process group.
func detach(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

func TestCloseWarnsOfAProcessThatKeptStderr(t *testing.T) {
	t.Parallel()

	var logs syncBuffer
	p := newTestPool(t, Options{
		Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
		TerminateDuration: 200 * time.Millisecond,
	})
	u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "leaky", ScopeShared, "grandchild", "--detach", "true"))
	require.NoError(t, err)
	res, err := u.CallTool(t.Context(), "grandchild_pid", nil)
	require.NoError(t, err)
	var pids grandchildPayload
	require.NoError(t, json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &pids))
	t.Cleanup(func() { testutil.KillProcess(pids.GrandchildPID) })

	require.NoError(t, u.Close())

	assert.True(t, testutil.ProcessAlive(pids.GrandchildPID))
	assert.Contains(t, logs.String(), "may still run")
	assert.Contains(t, logs.String(), "server=leaky")
}
