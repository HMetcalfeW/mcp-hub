//go:build unix

package testutil

import (
	"errors"
	"os"
	"syscall"
)

// ProcessAlive reports whether pid can still be signalled.
func ProcessAlive(pid int) bool { return syscall.Kill(pid, 0) == nil }

// ProcessGone reports whether no process has pid.
func ProcessGone(pid int) bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// KillProcess forcibly ends pid; a missing process is not an error.
func KillProcess(pid int) { _ = syscall.Kill(pid, syscall.SIGKILL) }

// StopProcess asks p to shut down with SIGTERM.
func StopProcess(p *os.Process) error { return p.Signal(syscall.SIGTERM) }

// CanStopGracefully reports whether StopProcess lets the process clean up.
const CanStopGracefully = true

// TerminatePID asks pid to shut down with SIGTERM.
func TerminatePID(pid int) { _ = syscall.Kill(pid, syscall.SIGTERM) }
