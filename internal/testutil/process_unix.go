//go:build unix

package testutil

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// ProcessAlive reports whether pid names a running process.
func ProcessAlive(pid int) bool { return syscall.Kill(pid, 0) == nil && !unreaped(pid) }

// ProcessGone reports whether pid has exited.
func ProcessGone(pid int) bool {
	err := syscall.Kill(pid, 0)
	return errors.Is(err, syscall.ESRCH) || err == nil && unreaped(pid)
}

// unreaped reports whether pid has exited and its parent has yet to collect it.
// Until then the pid can be signalled; for an orphan on a busy machine that
// takes a while.
func unreaped(pid int) bool {
	state, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec,noctx // G204: the argument is a number
	return err == nil && strings.HasPrefix(string(state), "Z")
}

// KillProcess forcibly ends pid; a missing process is not an error.
func KillProcess(pid int) { _ = syscall.Kill(pid, syscall.SIGKILL) }

// StopProcess asks p to shut down with SIGTERM.
func StopProcess(p *os.Process) error { return p.Signal(syscall.SIGTERM) }

// CanStopGracefully reports whether StopProcess lets the process clean up.
const CanStopGracefully = true

// TerminatePID asks pid to shut down with SIGTERM.
func TerminatePID(pid int) { _ = syscall.Kill(pid, syscall.SIGTERM) }
