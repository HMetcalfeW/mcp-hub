//go:build unix

package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// An untrust and its reload land while the daemon asks, after a start, whether the
// server may still be used, and that question is answered from the old trust. A pipe
// in place of the trust store holds the question until the reload is done.
func TestUntrustDuringTheLastTrustCheckStopsASessionsServer(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	pidFile, listing := filepath.Join(runtimeDir, "pid"), filepath.Join(runtimeDir, "listing")
	release := filepath.Join(runtimeDir, "release")
	trustPath := config.TrustedPath(runtimeDir)
	repoDir := createTestGitRepo(t, "untrust-late")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"up": mockUpstreamConfig(config.ScopeSession, "meta", "--pid-file", pidFile,
			"--list-started-file", listing, "--list-release-file", release),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	view := d.resolveEffectiveView(repoDir)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = d.startUpstream(ctx, view, "session", repoDir, "up", view.cfg.Servers["up"])
	}()
	waitForFile(t, listing)
	pid := waitForPID(t, pidFile)
	trusted, err := os.ReadFile(trustPath)
	require.NoError(t, err)
	require.NoError(t, os.Remove(trustPath))
	require.NoError(t, syscall.Mkfifo(trustPath, 0o600))
	require.NoError(t, os.WriteFile(release, []byte("go\n"), 0o600))

	// Opening a pipe to write returns once it is open to be read.
	opened := make(chan *os.File, 1)
	go func() {
		if pipe, err := os.OpenFile(trustPath, os.O_WRONLY, 0); err == nil {
			opened <- pipe
		}
	}()
	var pipe *os.File
	select {
	case pipe = <-opened:
	case <-ctx.Done():
		t.Fatal("the trust was not read again after the start")
	}
	t.Cleanup(func() { _ = pipe.Close() })
	require.NoError(t, os.Remove(trustPath))
	require.NoError(t, os.WriteFile(trustPath, trusted, 0o600))
	untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)
	_, err = pipe.Write(trusted)
	if errors.Is(err, syscall.EPIPE) {
		t.Skip("another program on this machine opened the pipe before the daemon did")
	}
	require.NoError(t, err)
	require.NoError(t, pipe.Close())

	<-done
	waitForProcessGone(t, pid)
}
