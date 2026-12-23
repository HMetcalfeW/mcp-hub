package daemon

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestDaemonPlacement(t *testing.T) {
	base := t.TempDir()
	t.Chdir(base)
	t.Setenv(config.EnvConfigPath, "config.toml")
	t.Setenv(config.EnvCacheDir, "")
	t.Setenv("XDG_CACHE_HOME", "xdg-cache")

	dir, got, err := daemonPlacement(spawnPaths{runtime: "run", auth: filepath.Join(base, "auth")})
	require.NoError(t, err)

	// The working directory may be spelled with a short name, so build from it.
	wd, err := filepath.Abs(".")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(wd, "run", daemonWorkDirName), dir)
	assert.DirExists(t, dir)
	assert.Equal(t, spawnPaths{
		runtime: filepath.Join(wd, "run"),
		config:  filepath.Join(wd, "config.toml"),
		cache:   filepath.Join(wd, "xdg-cache", "mcp-hub"),
		auth:    filepath.Join(base, "auth"),
	}, got)
}
