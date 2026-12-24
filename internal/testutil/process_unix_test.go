//go:build unix

package testutil_test

import (
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestAnExitedProcessIsGoneBeforeItIsCollected(t *testing.T) {
	t.Parallel()

	cmd := exec.Command("sleep", "30") //nolint:noctx // killed below
	require.NoError(t, cmd.Start())
	pid := cmd.Process.Pid
	assert.True(t, testutil.ProcessAlive(pid))
	assert.False(t, testutil.ProcessGone(pid))

	testutil.KillProcess(pid)
	assert.Eventually(t, func() bool { return testutil.ProcessGone(pid) }, 5*time.Second, 5*time.Millisecond)
	assert.False(t, testutil.ProcessAlive(pid))
	require.NoError(t, syscall.Kill(pid, 0), "the exited process is not collected yet")
	require.Error(t, cmd.Wait())
}
