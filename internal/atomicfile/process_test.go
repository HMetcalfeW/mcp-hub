package atomicfile

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	lockHelperEnv = "MCP_HUB_LOCK_HELPER"
	// lockedFile is relative to the helper's working directory.
	lockedFile = "state.json"
)

// TestLockHelper is the second process: it holds the lock until stdin closes.
func TestLockHelper(t *testing.T) {
	if os.Getenv(lockHelperEnv) != "1" {
		t.Skip("only runs as the child of a lock test")
	}
	unlock, err := Lock(lockedFile, nil)
	require.NoError(t, err)
	defer unlock()
	require.NoError(t, os.WriteFile(lockedFile+".held", nil, 0o600))
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func startLockHolder(t *testing.T, path string) (release func(), kill func()) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestLockHelper$")
	cmd.Env = append(os.Environ(), lockHelperEnv+"=1")
	cmd.Dir = filepath.Dir(path)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	require.Eventually(t, func() bool {
		_, err := os.Stat(path + ".held")
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "helper did not take the lock")
	return func() { _ = stdin.Close() }, func() { _ = cmd.Process.Kill() }
}

func TestLockAcrossProcesses(t *testing.T) {
	t.Parallel()
	for name, byDeath := range map[string]bool{"released by the holder": false, "released when the holder dies": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), lockedFile)
			release, kill := startLockHolder(t, path)

			probe, err := os.OpenFile(path+".lock", os.O_RDWR, 0o600)
			require.NoError(t, err)
			defer func() { _ = probe.Close() }()
			err = TryLockFD(int(probe.Fd()))
			require.True(t, IsLockBusy(err), "got %v", err)

			acquired := make(chan error, 1)
			go func() {
				unlock, err := Lock(path, nil)
				if err == nil {
					unlock()
				}
				acquired <- err
			}()
			select {
			case err := <-acquired:
				t.Fatalf("Lock returned while another process held it: %v", err)
			case <-time.After(200 * time.Millisecond):
			}

			if byDeath {
				kill()
			} else {
				release()
			}
			select {
			case err := <-acquired:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("Lock still blocked after the holder let go")
			}
		})
	}
}

func TestReplaceOpenFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, WriteFile(path, []byte("old"), nil))

	// os.Open shares no delete access on Windows, so the rename must wait for Close.
	reader, err := os.Open(path)
	require.NoError(t, err)
	timer := time.AfterFunc(200*time.Millisecond, func() { _ = reader.Close() })
	defer timer.Stop()
	defer func() { _ = reader.Close() }()

	require.NoError(t, WriteFile(path, []byte("new"), nil))
	got, err := ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "new", string(got))
	assertNoTempFiles(t, filepath.Dir(path))
}
