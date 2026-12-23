// Package atomicfile provides private atomic file replacement and sibling .lock
// coordination (flock on Unix, LockFileEx on Windows) for mcp-hub persistence
// stores.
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

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
)

// EnsurePrivateDir creates dir and restricts it to the current user: mode 0700
// on Unix, a protected access control list on Windows (see RestrictDir). Used by
// secret-bearing stores (such as tokens.json) so overly permissive pre-existing
// directories are locked down.
func EnsurePrivateDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("directory path is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %q: %w", dir, err)
	}
	// Enforced even if the directory pre-existed with looser permissions.
	if err := RestrictDir(dir); err != nil {
		return fmt.Errorf("chmod directory %q: %w", dir, err)
	}
	return nil
}

// WriteFile atomically writes data to path with 0600 permissions inside a 0700
// parent directory via temp file (.<base>.tmp-*), chmod 0600, write, fsync,
// close, and rename. Existing parent directory permissions are preserved so
// read-only parent directories fail cleanly. Any temporary file is removed on
// error; log hears of one that could not be, and nil discards.
func WriteFile(path string, data []byte, log ...*slog.Logger) error {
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
		removeTempFile(tmpPath, log...)
		return err
	}
	if err := replaceFile(tmpPath, path); err != nil {
		removeTempFile(tmpPath, log...)
		return fmt.Errorf("rename %q: %w", path, err)
	}
	return nil
}

// Lock acquires an exclusive blocking advisory lock on
// <path>.lock (0600 inside a 0700 parent directory) and returns an idempotent
// unlock function that releases the lock and closes the descriptor. log hears
// of a release that failed, and nil discards.
func Lock(path string, log ...*slog.Logger) (unlock func(), err error) {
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
			releaseLock(lockFile, fd, lockPath, log...)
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

func removeTempFile(tmpPath string, log ...*slog.Logger) {
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		hublog.Or(log...).Warn("failed to remove temp file", "func", "atomicfile.WriteFile", "path", tmpPath, "err", err)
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

func releaseLock(lockFile *os.File, fd int, lockPath string, log ...*slog.Logger) {
	if err := UnlockFD(fd); err != nil {
		hublog.Or(log...).Warn("failed to unlock lock file", "func", "atomicfile.Lock", "path", lockPath, "err", err)
	}
	if err := lockFile.Close(); err != nil {
		hublog.Or(log...).Warn("failed to close lock file", "func", "atomicfile.Lock", "path", lockPath, "err", err)
	}
}
