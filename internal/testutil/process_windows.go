package testutil

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// exitWaitMillis covers the gap between a process being terminated and its handle
// being signalled.
const exitWaitMillis = 500

// ProcessAlive reports whether pid names a running process.
func ProcessAlive(pid int) bool { return !exited(pid, 0) }

// ProcessGone reports whether pid has exited.
func ProcessGone(pid int) bool { return exited(pid, exitWaitMillis) }

func exited(pid int, waitMillis uint32) bool {
	//nolint:gosec // G115: a Windows PID is a DWORD
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		return errors.Is(err, windows.ERROR_INVALID_PARAMETER) // no such process
	}
	defer func() { _ = windows.CloseHandle(h) }()
	event, err := windows.WaitForSingleObject(h, waitMillis)
	return err == nil && event == windows.WAIT_OBJECT_0
}

// KillProcess forcibly ends pid; a missing process is not an error.
func KillProcess(pid int) {
	//nolint:gosec // G115: a Windows PID is a DWORD
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return
	}
	defer func() { _ = windows.CloseHandle(h) }()
	_ = windows.TerminateProcess(h, 1)
}

// StopProcess terminates p: Windows cannot deliver SIGTERM to another process.
func StopProcess(p *os.Process) error { return p.Kill() }

// CanStopGracefully reports whether StopProcess lets the process clean up.
const CanStopGracefully = false

// TerminatePID terminates pid: Windows cannot deliver SIGTERM to another process.
func TerminatePID(pid int) { KillProcess(pid) }
