//go:build unix

package daemon

import (
	"os/exec"
	"syscall"
)

// startDetached starts the command in its own session.
func startDetached(newCmd func() *exec.Cmd) (*exec.Cmd, error) {
	cmd := newCmd()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return cmd, cmd.Start()
}

// daemonPlacement leaves the daemon in the caller's working directory.
func daemonPlacement(p spawnPaths) (string, spawnPaths, error) { return "", p, nil }
