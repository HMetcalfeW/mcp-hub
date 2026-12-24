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
func ProcessAlive(pid int) bool { return !ProcessGone(pid) }

// ProcessGone reports whether pid has exited. Its parent may have yet to collect
// it: until then the pid can be signalled, and for an orphan on a busy machine
// that takes a while.
func ProcessGone(pid int) bool {
	if collected(pid) {
		return true
	}
	state, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec,noctx // G204: the argument is a number
	if err != nil {
		return collected(pid) // while ps ran
	}
	return strings.HasPrefix(string(state), "Z")
}

func collected(pid int) bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// KillProcess forcibly ends pid; a missing process is not an error.
func KillProcess(pid int) { _ = syscall.Kill(pid, syscall.SIGKILL) }

// StopProcess asks p to shut down with SIGTERM.
func StopProcess(p *os.Process) error { return p.Signal(syscall.SIGTERM) }

// CanStopGracefully reports whether StopProcess lets the process clean up.
const CanStopGracefully = true

// TerminatePID asks pid to shut down with SIGTERM.
func TerminatePID(pid int) { _ = syscall.Kill(pid, syscall.SIGTERM) }
