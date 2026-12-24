//go:build unix

package pool

import (
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// platformEnvKeys adds to baselineEnvKeys; Unix needs nothing more.
var platformEnvKeys []string

func setProcessAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func newStdioTransport(cmd *exec.Cmd, terminateDuration time.Duration) mcp.Transport {
	return &mcp.CommandTransport{Command: cmd, TerminateDuration: terminateDuration}
}

// killNow sends SIGKILL to the group of a started command.
func killNow(cmd *exec.Cmd) error {
	err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

// killProcessGroup sends SIGTERM to -pgid, polls until all processes exit or
// terminateDuration elapses, and escalates to SIGKILL if any survive.
func killProcessGroup(pgid int, terminateDuration time.Duration, logger *slog.Logger) {
	// Never signal pgid <= 0, which would target the caller's own process group.
	if pgid <= 0 {
		return
	}
	if terminateDuration <= 0 {
		terminateDuration = defaultTerminateDuration
	}
	err := syscall.Kill(-pgid, syscall.SIGTERM)
	if errors.Is(err, syscall.ESRCH) {
		return
	}
	if err != nil {
		logger.Debug("failed to SIGTERM upstream process group",
			"func", "pool.killProcessGroup",
			"pgid", pgid,
			"error", err,
		)
	}
	if waitGroupExit(pgid, terminateDuration) {
		return
	}
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		logger.Warn("failed to SIGKILL upstream process group",
			"func", "pool.killProcessGroup",
			"pgid", pgid,
			"error", err,
		)
		return
	}
	_ = waitGroupExit(pgid, sigkillWaitDuration)
}

func waitGroupExit(pgid int, timeout time.Duration) bool {
	if err := syscall.Kill(-pgid, 0); errors.Is(err, syscall.ESRCH) {
		return true
	}
	ticker := time.NewTicker(pgidPollInterval)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		select {
		case <-deadline.C:
			return errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
		case <-ticker.C:
			if err := syscall.Kill(-pgid, 0); errors.Is(err, syscall.ESRCH) {
				return true
			}
		}
	}
}
