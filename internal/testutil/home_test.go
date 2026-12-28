package testutil_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestMain(m *testing.M) { os.Exit(testutil.RunWithThrowawayHome(m.Run)) }

func TestEveryPackageRunsInAThrowawayHome(t *testing.T) {
	tested, guarded := map[string]bool{}, map[string]bool{}
	for _, root := range []string{"../../cmd", "../../hub", "../../hubtest", ".."} {
		require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
				return err
			}
			source, err := os.ReadFile(path)
			dir := filepath.Dir(path)
			tested[dir] = true
			guarded[dir] = guarded[dir] || strings.Contains(string(source), "testutil.RunWithThrowawayHome(m.Run)")
			return err
		}))
	}
	require.NotEmpty(t, tested)
	for dir := range tested {
		assert.True(t, guarded[dir], "%s: add a TestMain that calls testutil.RunWithThrowawayHome", dir)
	}
}

func TestDefaultFoldersAreTheThrowawayOnes(t *testing.T) {
	home := os.Getenv("HOME")
	for name, folder := range map[string]func() (string, error){
		"config": config.ConfigPath, "runtime": config.RuntimeDir, "cache": config.CacheDir, "auth": config.AuthDir,
	} {
		got, err := folder()
		require.NoError(t, err, name)
		assert.True(t, strings.HasPrefix(got, home), "%s: %s", name, got)
	}
}

func TestAWriteToADefaultFolderFailsTheRun(t *testing.T) {
	// The runs below point the environment at homes that are gone when they
	// return, so put all of it back for whatever runs after this test.
	for _, entry := range os.Environ() {
		if key, value, _ := strings.Cut(entry, "="); key != "" { // Windows lists "=C:" entries
			t.Setenv(key, value)
		}
	}
	clean := testutil.RunWithThrowawayHome(func() int { return 0 })
	assert.Zero(t, clean)

	code := testutil.RunWithThrowawayHome(func() int {
		dir, err := config.CacheDir()
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(config.CatalogPath(dir), nil, 0o600))
		return 0
	})
	assert.Equal(t, 1, code)
}
