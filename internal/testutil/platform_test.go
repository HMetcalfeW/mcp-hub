package testutil_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const sleepHelperEnv = "MCP_HUB_TESTUTIL_SLEEP"

// TestSleepHelper is the child process for TestProcessHelpers.
func TestSleepHelper(_ *testing.T) {
	if os.Getenv(sleepHelperEnv) == "1" {
		time.Sleep(30 * time.Second)
	}
}

func startSleeper(t *testing.T) (*exec.Cmd, <-chan struct{}) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestSleepHelper$")
	cmd.Env = append(os.Environ(), sleepHelperEnv+"=1")
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-done
	})
	return cmd, done
}

func TestProcessHelpers(t *testing.T) {
	t.Parallel()
	for name, stop := range map[string]func(*exec.Cmd){
		"kill":      func(c *exec.Cmd) { testutil.KillProcess(c.Process.Pid) },
		"terminate": func(c *exec.Cmd) { testutil.TerminatePID(c.Process.Pid) },
		"stop":      func(c *exec.Cmd) { _ = testutil.StopProcess(c.Process) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cmd, done := startSleeper(t)
			assert.True(t, testutil.ProcessAlive(cmd.Process.Pid))
			stop(cmd)
			<-done
			assert.True(t, testutil.ProcessGone(cmd.Process.Pid))
		})
	}
}

func TestPlatformHelpers(t *testing.T) {
	home := t.TempDir()
	testutil.SetHome(t, home)
	got, err := os.UserHomeDir()
	require.NoError(t, err)
	assert.Equal(t, home, got)
	assert.Contains(t, testutil.HomeEnv(home), "USERPROFILE="+home)
	assert.Contains(t, testutil.ExeName("hub"), "hub")

	target := filepath.Join(home, "target")
	require.NoError(t, os.WriteFile(target, nil, 0o600))
	info, err := os.Stat(target)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, info)

	link := filepath.Join(home, "link")
	testutil.Symlink(t, target, link)
	resolved, err := os.Readlink(link)
	require.NoError(t, err)
	assert.Equal(t, target, resolved)

	testutil.RequireRemovedOnStop(t, filepath.Join(home, "missing"))
}
