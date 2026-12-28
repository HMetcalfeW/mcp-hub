package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// A test's cleanup stops the daemon it started, and does not run when the test
// process is killed or the run times out. A second copy of the test binary does
// it then: it is told each folder that may get a daemon, down a pipe that closes
// when this process is gone, however it went.
const (
	e2eReaperFlag   = "--e2e-reaper"
	e2eAbandonedEnv = "MCP_HUB_E2E_ABANDONED_BIN"
)

var reaperInput io.Writer

func startReaper() (stop func(), err error) {
	cmd := exec.CommandContext(context.Background(), os.Args[0], e2eReaperFlag)
	// What ends the test run by signalling its group must not take the reaper.
	setOwnGroup(cmd)
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	reaperInput = input
	return func() {
		_ = input.Close()
		_ = cmd.Wait()
	}, nil
}

func watchForDaemon(t *testing.T, dir string) {
	t.Helper()
	_, err := fmt.Fprintln(reaperInput, dir)
	require.NoError(t, err)
}

func runReaper(input io.Reader) int {
	var dirs []string
	for lines := bufio.NewScanner(input); lines.Scan(); {
		dirs = append(dirs, lines.Text())
	}
	var stopped sync.WaitGroup
	for _, dir := range dirs {
		stopped.Go(func() { stopAbandonedDaemon(dir) })
	}
	stopped.Wait()
	return 0
}

// stopAbandonedDaemon stops the daemon that answers in dir. A folder that its
// test removed has none; one just started may not answer at once.
func stopAbandonedDaemon(dir string) {
	client := daemon.NewClient(config.SocketPath(dir))
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if _, err := os.Stat(dir); err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		health, err := client.Health(ctx)
		cancel()
		if err == nil && health.PID > 0 {
			terminateDaemon(health.PID)
			return
		}
	}
}

// TestAbandonedDaemon is the test process that TestKilledTestRunLeavesNoDaemon
// kills: it starts a detached daemon, says where, and waits.
func TestAbandonedDaemon(t *testing.T) {
	hubBin := os.Getenv(e2eAbandonedEnv)
	if hubBin == "" {
		t.Skip("runs only as a child of TestKilledTestRunLeavesNoDaemon")
	}
	h := newE2EHarness(t, hubBin)
	// No working folder of its own: Windows cannot delete one that a process is in.
	h.connectMCP(t, "", nil, "--mode", "passthrough")
	fmt.Println(findDaemonPID(h.runtimeDir), h.runtimeDir)
	time.Sleep(time.Minute)
}

func TestKilledTestRunLeavesNoDaemon(t *testing.T) {
	hubBin := buildHubBinary(t, e2eVersion)
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestAbandonedDaemon$")
	// The killed process leaves its throwaway home behind. Short, because on
	// Windows the daemon's socket goes in it, and a socket path has 107 bytes.
	tmp := testutil.ShortTempDir(t, "k*")
	cmd.Env = append(os.Environ(), e2eAbandonedEnv+"="+hubBin, "TMPDIR="+tmp, "TMP="+tmp)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = cmd.Stdout // a panic is written there
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	var pidText, dir string
	var said strings.Builder
	_, _ = fmt.Fscan(io.TeeReader(out, &said), &pidText, &dir)
	pid, err := strconv.Atoi(pidText)
	if err != nil || pid <= 0 {
		_, _ = io.Copy(&said, out)
		require.FailNow(t, "the child started no daemon", "it said:\n%s", said.String())
	}
	// Only the harness's own folder is removed: in /tmp, or on Windows in tmp.
	require.Contains(t, []string{"/tmp", tmp}, filepath.Dir(dir), "the child said %q", said.String())
	require.True(t, strings.HasPrefix(filepath.Base(dir), "mcphub-"), "the child said %q", said.String())
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Cleanup(func() { testutil.KillProcess(pid) })
	require.True(t, testutil.ProcessAlive(pid))

	require.NoError(t, cmd.Process.Kill())
	assert.Eventually(t, func() bool { return testutil.ProcessGone(pid) },
		10*time.Second, 50*time.Millisecond, "daemon %d outlived its test process", pid)
}
