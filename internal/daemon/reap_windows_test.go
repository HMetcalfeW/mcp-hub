package daemon

import "testing"

// Windows has no zombies to reap.
func reapOrWaitProcessGone(t *testing.T, pid int) {
	t.Helper()
	waitForProcessGone(t, pid)
}
