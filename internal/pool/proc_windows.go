package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sys/windows"
)

// platformEnvKeys names what Windows programs and their runtimes need in order to
// start and to find the user profile. None of them carries a secret.
var platformEnvKeys = []string{
	"SystemRoot",
	"SystemDrive",
	"windir",
	"ComSpec",
	"PATHEXT",
	"USERPROFILE",
	"HOMEDRIVE",
	"HOMEPATH",
	"USERNAME",
	"USERDOMAIN",
	"APPDATA",
	"LOCALAPPDATA",
	"ProgramData",
	"ALLUSERSPROFILE",
	"PUBLIC",
	"ProgramFiles",
	"ProgramFiles(x86)",
	"ProgramW6432",
	"CommonProgramFiles",
	"CommonProgramFiles(x86)",
	"CommonProgramW6432",
	"NUMBER_OF_PROCESSORS",
	"PROCESSOR_ARCHITECTURE",
}

// transportKillMargin keeps the SDK's own kill, which reaches only the direct
// child, behind the job termination in closeSessionAndGroup.
const transportKillMargin = time.Second

// jobs maps a started server's PID to its job. The open process handle in each
// entry also stops Windows reusing the PID while the entry exists.
var jobs sync.Map // map[int]serverJob

type serverJob struct{ job, process windows.Handle }

func (j serverJob) close() {
	_ = windows.CloseHandle(j.job) // kill-on-close reaps anything still inside
	_ = windows.CloseHandle(j.process)
}

// setProcessAttr starts the server suspended, so it cannot spawn a child before
// it is inside its job.
func setProcessAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_SUSPENDED | windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_NO_WINDOW,
	}
}

type jobTransport struct{ *mcp.CommandTransport }

func newStdioTransport(cmd *exec.Cmd, terminateDuration time.Duration) mcp.Transport {
	if terminateDuration <= 0 {
		terminateDuration = defaultTerminateDuration
	}
	return jobTransport{&mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: terminateDuration + transportKillMargin,
	}}
}

// Connect starts the server, puts it in a job of its own and lets it run.
func (t jobTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.CommandTransport.Connect(ctx)
	if err != nil {
		return nil, err
	}
	if err := startInJob(t.Command.Process.Pid); err != nil {
		_ = t.Command.Process.Kill()
		_ = conn.Close()
		return nil, fmt.Errorf("start process in job object: %w", err)
	}
	return conn, nil
}

func startInJob(pid int) (err error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	entry := serverJob{job: job}
	defer func() {
		if err != nil {
			entry.close()
		}
	}()

	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
			// The servers die with the hub, even if it is killed.
			LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
		},
	}
	// x/sys takes these as uintptr through ordinary Go calls, so a stack that moved
	// would leave the address stale: pin the value, which puts it on the heap.
	var pinner runtime.Pinner
	pinner.Pin(&limits)
	defer pinner.Unpin()
	//nolint:gosec // G103: the job object API takes a pointer and a length
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		return fmt.Errorf("limit job: %w", err)
	}
	//nolint:gosec // G115: a Windows PID is a DWORD
	entry.process, err = windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return fmt.Errorf("open process: %w", err)
	}
	if err = windows.AssignProcessToJobObject(job, entry.process); err != nil {
		return fmt.Errorf("assign process: %w", err)
	}
	//nolint:gosec // G115: a Windows PID is a DWORD
	if err = resumeProcess(uint32(pid)); err != nil {
		return fmt.Errorf("resume process: %w", err)
	}
	jobs.Store(pid, entry)
	return nil
}

// resumeProcess resumes the main thread of a process created suspended.
func resumeProcess(pid uint32) error {
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(snapshot) }()

	var thread windows.ThreadEntry32
	thread.Size = uint32(unsafe.Sizeof(thread))
	resumed := false
	for err = windows.Thread32First(snapshot, &thread); err == nil; err = windows.Thread32Next(snapshot, &thread) {
		if thread.OwnerProcessID != pid {
			continue
		}
		h, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, thread.ThreadID)
		if err != nil {
			return err
		}
		_, err = windows.ResumeThread(h)
		_ = windows.CloseHandle(h)
		if err != nil {
			return err
		}
		resumed = true
	}
	if !errors.Is(err, windows.ERROR_NO_MORE_FILES) {
		return err
	}
	if !resumed {
		return errors.New("no thread to resume")
	}
	return nil
}

// killNow ends the job of a started command, or the process alone when it has
// none yet.
func killNow(cmd *exec.Cmd) {
	killProcessGroup(cmd.Process.Pid, time.Nanosecond, slog.New(slog.DiscardHandler))
	_ = cmd.Process.Kill()
}

// killProcessGroup ends the server's job. Windows has no SIGTERM: closing stdin,
// which the caller's session close does first, is the polite request. Survivors
// get a short moment to act on it before the job is terminated.
func killProcessGroup(pgid int, terminateDuration time.Duration, logger *slog.Logger) {
	defer release(pgid)
	value, ok := jobs.LoadAndDelete(pgid)
	if !ok {
		return
	}
	entry, ok := value.(serverJob)
	if !ok {
		return
	}
	defer entry.close()

	if terminateDuration <= 0 {
		terminateDuration = defaultTerminateDuration
	}
	if waitJobEmpty(entry.job, min(terminateDuration, sigkillWaitDuration)) {
		return
	}
	if err := windows.TerminateJobObject(entry.job, 1); err != nil {
		logger.Warn("failed to terminate upstream job",
			"func", "pool.killProcessGroup",
			"pgid", pgid,
			"error", err,
		)
		return
	}
	_ = waitJobEmpty(entry.job, sigkillWaitDuration)
}

// jobAccounting is JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, which x/sys lacks.
type jobAccounting struct {
	TotalUserTime, TotalKernelTime                     int64
	ThisPeriodTotalUserTime, ThisPeriodTotalKernelTime int64
	TotalPageFaultCount, TotalProcesses                uint32
	ActiveProcesses, TotalTerminatedProcesses          uint32
}

func waitJobEmpty(job windows.Handle, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	// Pinned for the same reason as the limits in startInJob.
	var info jobAccounting
	var pinner runtime.Pinner
	pinner.Pin(&info)
	defer pinner.Unpin()
	for {
		//nolint:gosec // G103: the job object API takes a pointer and a length
		err := windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation,
			uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), nil)
		if err == nil && info.ActiveProcesses == 0 {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(pgidPollInterval)
	}
}
