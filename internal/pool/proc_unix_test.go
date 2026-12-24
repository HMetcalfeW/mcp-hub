//go:build unix

package pool

import (
	"log/slog"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// A group whose processes have exited stays until their parent collects them.
// macOS answers a signal to it with EPERM, which is no failure to end it.
func TestKillProcessGroupWaitsForAnExitedGroupToBeCollected(t *testing.T) {
	t.Parallel()

	cmd := exec.Command("true") //nolint:noctx // it exits at once
	setProcessAttr(cmd)
	require.NoError(t, cmd.Start())
	pid := cmd.Process.Pid
	require.Eventually(t, func() bool { return testutil.ProcessGone(pid) }, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, syscall.Kill(pid, 0), "the exited process is not collected yet")

	collected := make(chan error, 1)
	time.AfterFunc(20*time.Millisecond, func() { collected <- cmd.Wait() })
	var logs syncBuffer
	killProcessGroup(pid, time.Nanosecond, slog.New(slog.NewTextHandler(&logs, nil)))

	require.ErrorIs(t, syscall.Kill(-pid, 0), syscall.ESRCH, "returned while the group was still there")
	assert.Empty(t, logs.String())
	require.NoError(t, <-collected)
}

// macOS refuses the signal to a group that stays, and Linux takes it: only a
// refusal is worth a warning.
func TestKillProcessGroupWarnsOnlyOfARefusedSignal(t *testing.T) {
	t.Parallel()

	cmd := exec.Command("true") //nolint:noctx // it exits at once
	setProcessAttr(cmd)
	require.NoError(t, cmd.Start())
	pid := cmd.Process.Pid
	require.Eventually(t, func() bool { return testutil.ProcessGone(pid) }, 10*time.Second, 5*time.Millisecond)
	refused := syscall.Kill(-pid, syscall.SIGKILL) != nil

	var logs syncBuffer
	killProcessGroup(pid, time.Nanosecond, slog.New(slog.NewTextHandler(&logs, nil)))
	assert.Equal(t, refused, strings.Contains(logs.String(), "failed to SIGKILL upstream process group"), logs.String())
	require.NoError(t, cmd.Wait())
}
