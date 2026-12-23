package atomicfile

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/windows"
)

const (
	// A file open elsewhere without delete sharing blocks a rename or a read for a moment.
	sharingRetryLimit    = 2 * time.Second
	sharingRetryMaxDelay = 50 * time.Millisecond
	// LockFileEx locks are mandatory, so lock one byte far past any content and
	// leave the file (which may hold a PID) readable.
	lockOffsetHigh = 0x7fffffff
)

// RestrictDir replaces dir's access control list with one that admits only the
// current user, SYSTEM and Administrators, and stops inheritance from above.
// Windows ignores Unix mode bits. It fails for a directory owned by another
// account, and on a volume that cannot store access control lists.
func RestrictDir(dir string) error {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("look up current user: %w", err)
	}
	current, err := windows.GetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		return fmt.Errorf("read owner: %w", err)
	}
	owner, _, err := current.Owner()
	if err != nil {
		return fmt.Errorf("read owner: %w", err)
	}
	// An elevated process creates directories owned by Administrators.
	if !owner.Equals(user.User.Sid) &&
		!owner.IsWellKnown(windows.WinBuiltinAdministratorsSid) &&
		!owner.IsWellKnown(windows.WinLocalSystemSid) {
		return fmt.Errorf("directory is owned by another account (%s)", owner)
	}

	want, err := privateDescriptor(user.User.Sid)
	if err != nil {
		return fmt.Errorf("build access control list: %w", err)
	}
	// Skip when already in place: rewriting it would walk every child again,
	// including a live socket.
	if accessListInPlace(dir, want) {
		return nil
	}
	dacl, _, err := want.DACL()
	if err != nil {
		return fmt.Errorf("build access control list: %w", err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil); err != nil {
		return fmt.Errorf("set access control list: %w", err)
	}

	// Read back: a volume without ACL support must not pass as protected.
	applied, err := windows.GetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return fmt.Errorf("verify access control list: %w", err)
	}
	control, _, err := applied.Control()
	if err != nil {
		return fmt.Errorf("verify access control list: %w", err)
	}
	if control&windows.SE_DACL_PROTECTED == 0 {
		return errors.New("volume did not keep the access control list")
	}
	return nil
}

// accessListInPlace reports whether dir already has want's entries with
// inheritance off. The flags before the first entry vary, so only entries compare.
func accessListInPlace(dir string, want *windows.SECURITY_DESCRIPTOR) bool {
	have, err := windows.GetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return false
	}
	control, _, err := have.Control()
	if err != nil || control&windows.SE_DACL_PROTECTED == 0 {
		return false
	}
	return sameEntries(have.String(), want.String())
}

// sameEntries compares the entries of two SDDL strings. A failed conversion gives
// an empty string, so finding none on a side never counts as a match.
func sameEntries(have, want string) bool {
	entries := func(sddl string) string {
		i := strings.IndexByte(sddl, '(')
		if i < 0 {
			return ""
		}
		return sddl[i:]
	}
	found := entries(have)
	return found != "" && found == entries(want)
}

// privateDescriptor admits only user, SYSTEM and Administrators.
func privateDescriptor(user *windows.SID) (*windows.SECURITY_DESCRIPTOR, error) {
	return windows.SecurityDescriptorFromString(
		"D:P(A;OICI;FA;;;" + user.String() + ")(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)")
}

// ReadFile reads a file that WriteFile may be replacing.
func ReadFile(path string) (data []byte, err error) {
	err = retrySharing(func() error {
		//nolint:gosec // G304: path is a caller-provided store path
		data, err = os.ReadFile(path)
		return err
	})
	return data, err
}

func replaceFile(from, to string) error {
	return retrySharing(func() error { return os.Rename(from, to) })
}

func retrySharing(op func() error) error {
	deadline := time.Now().Add(sharingRetryLimit)
	delay := time.Millisecond
	for {
		err := op()
		transient := errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
			errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
			errors.Is(err, windows.ERROR_LOCK_VIOLATION)
		if !transient || time.Now().After(deadline) {
			return err
		}
		time.Sleep(delay)
		delay = min(2*delay, sharingRetryMaxDelay)
	}
}

// TryLockFD takes an exclusive lock on fd without waiting; see IsLockBusy.
func TryLockFD(fd int) error {
	return lockFile(fd, windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY)
}

// UnlockFD releases a lock taken on fd.
func UnlockFD(fd int) error {
	ol := windows.Overlapped{OffsetHigh: lockOffsetHigh}
	return windows.UnlockFileEx(windows.Handle(fd), 0, 1, 0, &ol)
}

// IsLockBusy reports whether TryLockFD failed because another holder has the lock.
func IsLockBusy(err error) bool { return errors.Is(err, windows.ERROR_LOCK_VIOLATION) }

func flockExclusive(fd int) error { return lockFile(fd, windows.LOCKFILE_EXCLUSIVE_LOCK) }

// lockFile blocks until granted unless flags say otherwise, as flock does.
func lockFile(fd int, flags uint32) error {
	ol := windows.Overlapped{OffsetHigh: lockOffsetHigh}
	return windows.LockFileEx(windows.Handle(fd), flags, 0, 1, 0, &ol)
}
