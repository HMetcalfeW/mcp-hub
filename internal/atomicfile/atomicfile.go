// Package atomicfile provides 0600 atomic file replacement and sibling .lock
// POSIX flock coordination for mcp-hub persistence stores.
package atomicfile

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

// EnsurePrivateDir creates dir with 0700 permissions and explicitly tightens
// existing directory permissions to 0700. Used by secret-bearing stores (such
// as tokens.json) so overly permissive pre-existing directories are locked down.
func EnsurePrivateDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("directory path is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %q: %w", dir, err)
	}
	// Explicitly enforce 0700 even if the directory pre-existed with looser permissions.
	//nolint:gosec // G302: directory requires 0700 owner rwx traversal permissions
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("chmod directory %q: %w", dir, err)
	}
	return nil
}

// WriteFile atomically writes data to path with 0600 permissions inside a 0700
// parent directory via temp file (.<base>.tmp-*), chmod 0600, write, fsync,
// close, and rename. Existing parent directory permissions are preserved so
// read-only parent directories fail cleanly. Any temporary file is removed on error.
func WriteFile(path string, data []byte) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("file path is required")
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %q: %w", dir, err)
	}

	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()

	if err := writeAndSyncTemp(tmpFile, data); err != nil {
		removeTempFile(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		removeTempFile(tmpPath)
		return fmt.Errorf("rename %q: %w", path, err)
	}
	return nil
}

// Lock acquires an exclusive blocking POSIX flock (retrying EINTR) on
// <path>.lock (0600 inside a 0700 parent directory) and returns an idempotent
// unlock function that releases the flock and closes the descriptor.
func Lock(path string) (unlock func(), err error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("lock path is required")
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create lock directory %q: %w", dir, err)
	}

	lockPath := path + ".lock"
	//nolint:gosec // G304: lockPath is a sibling lock file for the caller-provided store path
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock %q: %w", lockPath, err)
	}

	fd, err := lockOpenFile(lockFile, lockPath)
	if err != nil {
		_ = lockFile.Close()
		return nil, err
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			releaseLock(lockFile, fd, lockPath)
		})
	}, nil
}

func writeAndSyncTemp(f *os.File, data []byte) (retErr error) {
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close temp file: %w", closeErr)
		}
	}()

	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync temp file: %w", err)
	}
	return nil
}

func removeTempFile(tmpPath string) {
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("failed to remove temp file", "func", "atomicfile.WriteFile", "path", tmpPath, "err", err)
	}
}

func lockOpenFile(lockFile *os.File, lockPath string) (int, error) {
	if err := lockFile.Chmod(0o600); err != nil {
		return 0, fmt.Errorf("chmod lock %q: %w", lockPath, err)
	}
	fd, err := validateFD(lockFile.Fd(), lockPath)
	if err != nil {
		return 0, err
	}
	if err := flockExclusive(fd); err != nil {
		return 0, fmt.Errorf("lock %q: %w", lockPath, err)
	}
	return fd, nil
}

func validateFD(rawFD uintptr, lockPath string) (int, error) {
	if rawFD > math.MaxInt {
		return 0, fmt.Errorf("invalid lock file descriptor for %q", lockPath)
	}
	return int(rawFD), nil
}

func flockExclusive(fd int) error {
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func releaseLock(lockFile *os.File, fd int, lockPath string) {
	if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
		slog.Warn("failed to unlock lock file", "func", "atomicfile.Lock", "path", lockPath, "err", err)
	}
	if err := lockFile.Close(); err != nil {
		slog.Warn("failed to close lock file", "func", "atomicfile.Lock", "path", lockPath, "err", err)
	}
}
