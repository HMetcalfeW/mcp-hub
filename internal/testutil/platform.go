package testutil

import (
	"os"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const goosWindows = "windows"

// ShortTempDir creates a short temporary directory so Unix domain socket paths
// never exceed the sun_path limit (104 bytes on macOS, whose TMPDIR is long), and
// registers removal with tb.Cleanup.
func ShortTempDir(tb testing.TB, prefix string) string {
	tb.Helper()
	root := "/tmp"
	if runtime.GOOS == goosWindows {
		root = "" // the profile's temp folder
	}
	dir, err := os.MkdirTemp(root, prefix)
	require.NoError(tb, err)
	tb.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

// SetHome points the current process's home folder at dir.
func SetHome(tb testing.TB, dir string) {
	tb.Helper()
	tb.Setenv("HOME", dir)
	tb.Setenv("USERPROFILE", dir)
}

// HomeEnv returns the variables that give a child process dir as its home folder.
func HomeEnv(dir string) []string {
	return []string{"HOME=" + dir, "USERPROFILE=" + dir}
}

// ExeName appends the executable suffix the platform requires.
func ExeName(name string) string {
	if runtime.GOOS == goosWindows {
		return name + ".exe"
	}
	return name
}

// AssertMode checks Unix permission bits. Windows has none (Go reports 0666 or
// 0444 whatever the access control list says), so there it checks nothing.
func AssertMode(tb testing.TB, want os.FileMode, info os.FileInfo) {
	tb.Helper()
	if runtime.GOOS == goosWindows {
		return
	}
	assert.Equal(tb, want, info.Mode().Perm())
}

// Symlink creates a symlink, skipping the test on a Windows account that may not.
func Symlink(tb testing.TB, target, link string) {
	tb.Helper()
	err := os.Symlink(target, link)
	if err != nil && runtime.GOOS == goosWindows {
		tb.Skipf("creating symlinks needs Developer Mode or elevation on Windows: %v", err)
	}
	require.NoError(tb, err)
}

// RequireRemovedOnStop checks a daemon deleted path as it shut down. Where a
// daemon can only be terminated it never gets to, so there it checks nothing.
func RequireRemovedOnStop(tb testing.TB, path string) {
	tb.Helper()
	if !CanStopGracefully {
		return
	}
	_, err := os.Stat(path)
	require.ErrorIs(tb, err, os.ErrNotExist)
}
