package daemon

import (
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/windows"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// startDetached starts the command away from the caller's console. A hidden
// console of its own (not DETACHED_PROCESS) stops its children opening windows.
// It also leaves the caller's job object, so that a client which kills its job
// does not take the daemon with it; jobs that forbid that keep the daemon.
func startDetached(newCmd func() *exec.Cmd) (*exec.Cmd, error) {
	const flags = windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_NO_WINDOW

	cmd := newCmd()
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: flags | windows.CREATE_BREAKAWAY_FROM_JOB}
	err := cmd.Start()
	if !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return cmd, err
	}
	cmd = newCmd()
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: flags}
	return cmd, cmd.Start()
}

// daemonWorkDirName is the runtime subfolder the daemon runs in. It stays empty.
const daemonWorkDirName = "cwd"

// daemonPlacement starts the daemon in an empty subfolder of its runtime folder:
// Windows will not delete a process's working directory, which would otherwise pin
// the first caller's project. Shared servers inherit it, so it must not be the
// runtime folder itself, which holds http.token. Every path is resolved and made
// absolute here, while relative ones still mean what the caller meant.
func daemonPlacement(p spawnPaths) (string, spawnPaths, error) {
	for _, item := range []struct {
		path    *string
		resolve func() (string, error)
	}{
		{&p.runtime, config.RuntimeDir},
		{&p.config, config.ConfigPath},
		{&p.cache, config.CacheDir},
		{&p.auth, config.AuthDir},
	} {
		if *item.path == "" {
			resolved, err := item.resolve()
			if err != nil {
				return "", p, fmt.Errorf("resolve daemon path: %w", err)
			}
			*item.path = resolved
		}
		absolute, err := filepath.Abs(*item.path)
		if err != nil {
			return "", p, fmt.Errorf("resolve daemon path %q: %w", *item.path, err)
		}
		*item.path = absolute
	}
	workDir := filepath.Join(p.runtime, daemonWorkDirName)
	if err := atomicfile.EnsurePrivateDir(workDir); err != nil {
		return "", p, fmt.Errorf("prepare daemon working directory: %w", err)
	}
	return workDir, p, nil
}
