//go:build unix

package atomicfile

import (
	"errors"
	"os"
	"syscall"
)

// RestrictDir sets dir to mode 0700.
func RestrictDir(dir string) error {
	//nolint:gosec // G302: directory requires 0700 owner rwx traversal permissions
	return os.Chmod(dir, 0o700)
}

// ReadFile reads a file that WriteFile may be replacing.
func ReadFile(path string) ([]byte, error) {
	//nolint:gosec // G304: path is a caller-provided store path
	return os.ReadFile(path)
}

func replaceFile(from, to string) error { return os.Rename(from, to) }

// TryLockFD takes an exclusive lock on fd without waiting; see IsLockBusy.
func TryLockFD(fd int) error { return flock(fd, syscall.LOCK_EX|syscall.LOCK_NB) }

// UnlockFD releases a lock taken on fd.
func UnlockFD(fd int) error { return syscall.Flock(fd, syscall.LOCK_UN) }

// IsLockBusy reports whether TryLockFD failed because another holder has the lock.
func IsLockBusy(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func flockExclusive(fd int) error { return flock(fd, syscall.LOCK_EX) }

func flock(fd, how int) error {
	for {
		err := syscall.Flock(fd, how)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
