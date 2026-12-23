//go:build unix

package daemon

import (
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// reapOrWaitProcessGone also reaps pid when it is our own child, which would
// otherwise stay signallable as a zombie.
func reapOrWaitProcessGone(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ws syscall.WaitStatus
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		if wpid == pid {
			return true
		}
		if errors.Is(err, syscall.ECHILD) {
			return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
		}
		return false
	}, 4*time.Second, 25*time.Millisecond, "expected child process %d to exit", pid)
}
