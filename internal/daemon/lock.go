package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

const (
	defaultStartTimeout = 5 * time.Second
	defaultPollInterval = 50 * time.Millisecond
)

// Lock holds an exclusive POSIX flock on hubd.lock for the lifetime of a daemon.
type Lock struct {
	file *os.File
	fd   int
	path string

	releaseOnce sync.Once
	releaseErr  error
}

// AcquireDaemonLock ensures runtimeDir exists with 0700 permissions, opens
// hubd.lock with 0600 permissions, acquires a non-blocking exclusive flock,
// and writes the current process PID for diagnostics.
func AcquireDaemonLock(runtimeDir string) (*Lock, error) {
	if err := ensureRuntimeDir(runtimeDir); err != nil {
		return nil, err
	}

	lockPath := config.LockPath(runtimeDir)
	f, fd, err := openLockFile(lockPath)
	if err != nil {
		return nil, err
	}
	if err := lockAndRecordPID(f, fd, lockPath); err != nil {
		_ = f.Close()
		return nil, err
	}

	return &Lock{
		file: f,
		fd:   fd,
		path: lockPath,
	}, nil
}

func lockAndRecordPID(f *os.File, fd int, lockPath string) error {
	if err := flockNonBlocking(fd); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return ErrAlreadyRunning
		}
		return fmt.Errorf("lock daemon lock %q: %w", lockPath, err)
	}
	if err := writeLockPID(f); err != nil {
		_ = syscall.Flock(fd, syscall.LOCK_UN)
		return fmt.Errorf("write daemon pid to %q: %w", lockPath, err)
	}
	return nil
}

func openLockFile(lockPath string) (*os.File, int, error) {
	//nolint:gosec // G304: lockPath is derived from the configured mcp-hub runtime directory
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, 0, fmt.Errorf("open daemon lock %q: %w", lockPath, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, 0, fmt.Errorf("chmod daemon lock %q: %w", lockPath, err)
	}

	rawFD := f.Fd()
	if rawFD > math.MaxInt {
		_ = f.Close()
		return nil, 0, fmt.Errorf("invalid lock file descriptor for %q", lockPath)
	}
	return f, int(rawFD), nil
}

// Release unlocks and closes the underlying hubd.lock file without unlinking it
// so concurrent flock waiters continue coordinating on the same inode.
func (l *Lock) Release() error {
	if l == nil {
		return nil
	}
	l.releaseOnce.Do(func() {
		unlockErr := syscall.Flock(l.fd, syscall.LOCK_UN)
		closeErr := l.file.Close()
		l.releaseErr = errors.Join(unlockErr, closeErr)
	})
	return l.releaseErr
}

// EnsureOptions configures EnsureRunning autostart and version verification.
type EnsureOptions struct {
	RuntimeDir    string
	ConfigPath    string
	ClientVersion string
	Logger        *slog.Logger
	SpawnFunc     func(ctx context.Context) error
	StartTimeout  time.Duration
	PollInterval  time.Duration
}

// EnsureRunning verifies a compatible daemon is serving api.sock, auto-starting
// one via the single-lockfile hubd.lock protocol if needed.
func EnsureRunning(ctx context.Context, opts EnsureOptions) (*HealthResponse, error) {
	if strings.TrimSpace(opts.RuntimeDir) == "" {
		return nil, errors.New("runtime directory is required")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	startTimeout := opts.StartTimeout
	if startTimeout <= 0 {
		startTimeout = defaultStartTimeout
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}

	sockPath := config.SocketPath(opts.RuntimeDir)
	client := NewClient(sockPath)

	// Fast path: daemon already running and reachable.
	if health, err := client.Health(ctx); err == nil {
		if err := checkDaemonVersion(health, opts.ClientVersion); err != nil {
			return nil, err
		}
		return health, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Slow path: coordinate stale-socket cleanup and spawning using hubd.lock.
	if err := maybeSpawnDaemon(ctx, opts, sockPath, logger); err != nil {
		return nil, err
	}

	return pollDaemonHealth(ctx, client, sockPath, opts.ClientVersion, startTimeout, pollInterval)
}

func maybeSpawnDaemon(ctx context.Context, opts EnsureOptions, sockPath string, logger *slog.Logger) error {
	lock, err := AcquireDaemonLock(opts.RuntimeDir)
	if errors.Is(err, ErrAlreadyRunning) {
		logger.Debug("daemon lock already held; waiting for health",
			"func", "daemon.EnsureRunning",
			"runtime_dir", opts.RuntimeDir,
		)
		return nil
	}
	if err != nil {
		return err
	}

	// Holding LOCK_EX proves no live daemon owns api.sock, so any existing socket is stale.
	if rmErr := removeStaleSocket(sockPath); rmErr != nil {
		_ = lock.Release()
		return rmErr
	}

	// Unlock and close hubd.lock BEFORE spawning so the child daemon cannot deadlock on it.
	if relErr := lock.Release(); relErr != nil {
		return fmt.Errorf("release daemon lock before spawn: %w", relErr)
	}

	spawnFn := opts.SpawnFunc
	if spawnFn == nil {
		spawnFn = spawnDaemonFunc(opts.RuntimeDir, opts.ConfigPath)
	}
	logger.Info("spawning mcp-hub daemon",
		"func", "daemon.EnsureRunning",
		"runtime_dir", opts.RuntimeDir,
	)
	if err := spawnFn(ctx); err != nil && !errors.Is(err, ErrAlreadyRunning) {
		return fmt.Errorf("spawn daemon: %w", err)
	}
	return nil
}

func pollDaemonHealth(
	ctx context.Context,
	client *Client,
	sockPath, clientVersion string,
	timeout, interval time.Duration,
) (*HealthResponse, error) {
	pollCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var lastErr error
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		health, err := client.Health(pollCtx)
		if err == nil {
			if verr := checkDaemonVersion(health, clientVersion); verr != nil {
				return nil, verr
			}
			return health, nil
		}
		lastErr = err

		select {
		case <-pollCtx.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("daemon health check at %s timed out after %s: %w", sockPath, timeout, lastErr)
		case <-ticker.C:
		}
	}
}

// DefaultSpawnFunc returns a SpawnFunc that launches the current executable as
// a detached "<exe> daemon" process with Setsid, /dev/null stdin/stdout, and
// hubd.log (0600) stderr.
func DefaultSpawnFunc(runtimeDir string) func(ctx context.Context) error {
	return spawnDaemonFunc(runtimeDir, "")
}

func spawnDaemonFunc(runtimeDir, configPath string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := ensureRuntimeDir(runtimeDir); err != nil {
			return err
		}

		exe, err := os.Executable()
		if err != nil {
			return fmt.Errorf("resolve executable path: %w", err)
		}

		devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
		if err != nil {
			return fmt.Errorf("open %s: %w", os.DevNull, err)
		}
		defer func() { _ = devNull.Close() }()

		logPath := config.LogPath(runtimeDir)
		//nolint:gosec // G304: logPath is derived from the configured mcp-hub runtime directory
		logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fmt.Errorf("open daemon log %q: %w", logPath, err)
		}
		defer func() { _ = logFile.Close() }()
		if err := logFile.Chmod(0o600); err != nil {
			return fmt.Errorf("chmod daemon log %q: %w", logPath, err)
		}

		// Use context.Background so canceling the caller context does not terminate the detached daemon.
		//nolint:gosec // G204: exe is the current trusted hub binary resolved via os.Executable
		cmd := exec.CommandContext(context.Background(), exe, "daemon")
		cmd.Stdin = devNull
		cmd.Stdout = devNull
		cmd.Stderr = logFile
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

		env := os.Environ()
		env = setEnvVar(env, config.EnvRuntimeDir, runtimeDir)
		if configPath != "" {
			env = setEnvVar(env, config.EnvConfigPath, configPath)
		}
		cmd.Env = env

		if err := cmd.Start(); err != nil {
			return fmt.Errorf("start daemon process: %w", err)
		}
		return cmd.Process.Release()
	}
}

func ensureRuntimeDir(runtimeDir string) error {
	if strings.TrimSpace(runtimeDir) == "" {
		return errors.New("runtime directory is required")
	}
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		return fmt.Errorf("create runtime directory %q: %w", runtimeDir, err)
	}
	// Explicitly enforce 0700 even if the directory already existed or umask differed.
	//nolint:gosec // G302: runtimeDir is a directory and requires 0700 (owner rwx) to create and traverse api.sock
	if err := os.Chmod(runtimeDir, 0o700); err != nil {
		return fmt.Errorf("chmod runtime directory %q: %w", runtimeDir, err)
	}
	return nil
}

func flockNonBlocking(fd int) error {
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func writeLockPID(f *os.File) error {
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.WriteString(f, strconv.Itoa(os.Getpid())+"\n"); err != nil {
		return err
	}
	return f.Sync()
}

func removeStaleSocket(sockPath string) error {
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale socket %q: %w", sockPath, err)
	}
	return nil
}

func checkDaemonVersion(health *HealthResponse, clientVersion string) error {
	if versionsMismatch(health.Version, clientVersion) {
		return &VersionMismatchError{
			DaemonVersion: health.Version,
			ClientVersion: clientVersion,
			DaemonPID:     health.PID,
		}
	}
	return nil
}

func setEnvVar(environ []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(environ)+1)
	replaced := false
	for _, entry := range environ {
		if strings.HasPrefix(entry, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}
