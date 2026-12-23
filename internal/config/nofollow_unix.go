//go:build unix

package config

import (
	"errors"
	"os"
	"syscall"
)

// openNoFollow opens path for reading. O_NOFOLLOW rejects a leaf symlink
// atomically in the kernel (including relative ones within the same directory);
// O_NONBLOCK keeps open(2) from hanging on a FIFO before it is stat-ed.
func openNoFollow(path string) (*os.File, error) {
	//nolint:gosec // G304: path is the parent-resolved repo-local .mcp-hub.toml path opened with O_NOFOLLOW
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, errSymlinkLeaf
	}
	return f, err
}
