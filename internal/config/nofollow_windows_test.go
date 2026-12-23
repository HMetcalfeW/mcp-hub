package config

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A junction needs no privilege to create, unlike a symlink, and must be refused.
func TestOpenNoFollowRefusesJunction(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	require.NoError(t, os.Mkdir(target, 0o700))
	junction := filepath.Join(root, RepoConfigFileName)
	out, err := exec.CommandContext(context.Background(), "cmd", "/c", "mklink", "/J", junction, target).CombinedOutput()
	require.NoError(t, err, "%s", out)

	_, err = openNoFollow(junction)
	require.ErrorIs(t, err, errSymlinkLeaf)
}
