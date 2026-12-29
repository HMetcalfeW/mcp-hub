//go:build unix

package testutil_test

import (
	"os"
	"os/exec"
	"path/filepath"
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

// The parent collects the process while the helper looks at it.
func TestAProcessCollectedMeanwhileIsGone(t *testing.T) {
	t.Parallel()

	for i := range 20 {
		cmd := exec.Command("true") //nolint:noctx // it exits at once
		require.NoError(t, cmd.Start())
		pid := cmd.Process.Pid
		require.Eventually(t, func() bool { return testutil.ProcessGone(pid) }, 10*time.Second, time.Millisecond)

		collected := make(chan error, 1)
		time.AfterFunc(time.Duration(i)*time.Millisecond, func() { collected <- cmd.Wait() })
		assert.True(t, testutil.ProcessGone(pid), "collected after %d ms", i)
		require.NoError(t, <-collected)
	}
}

// Linux shows that state for so short a time that the test above meets it once in many runs.
func TestAProcessBeingCollectedIsGone(t *testing.T) {
	for state, gone := range map[string]bool{"X+": true, "Z+": true, "S+": false} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "ps"), []byte("#!/bin/sh\necho "+state+"\n"), 0o700))
		t.Setenv("PATH", dir)
		assert.Equal(t, gone, testutil.ProcessGone(os.Getpid()), state)
	}
}
