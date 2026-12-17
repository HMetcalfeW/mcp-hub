package config

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigPath(t *testing.T) {
	t.Run("MCP_HUB_CONFIG overrides XDG_CONFIG_HOME", func(t *testing.T) {
		t.Setenv(EnvConfigPath, "/custom/dir/../config.toml")
		t.Setenv("XDG_CONFIG_HOME", "/xdg/config")

		got, err := ConfigPath()
		require.NoError(t, err)
		assert.Equal(t, "/custom/config.toml", got)
	})

	t.Run("XDG_CONFIG_HOME used when MCP_HUB_CONFIG unset", func(t *testing.T) {
		t.Setenv(EnvConfigPath, "   ")
		t.Setenv("XDG_CONFIG_HOME", "/xdg/config")

		got, err := ConfigPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/xdg/config", "mcp-hub", "config.toml"), got)
	})

	t.Run("home fallback used when env vars unset", func(t *testing.T) {
		home, err := os.UserHomeDir()
		require.NoError(t, err)
		t.Setenv(EnvConfigPath, "")
		t.Setenv("XDG_CONFIG_HOME", "")

		got, err := ConfigPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join(home, ".config", "mcp-hub", "config.toml"), got)
	})
}

func TestResolveConfigPathError(t *testing.T) {
	homeErr := errors.New("no home")
	_, err := resolveConfigPath(
		func(string) string { return "" },
		func() (string, error) { return "", homeErr },
	)
	assert.ErrorIs(t, err, homeErr)
}

func TestRuntimeDir(t *testing.T) {
	t.Run("MCP_HUB_RUNTIME_DIR overrides XDG_RUNTIME_DIR", func(t *testing.T) {
		t.Setenv(EnvRuntimeDir, "/tmp/custom-hub/")
		t.Setenv("XDG_RUNTIME_DIR", "/run/user/1000")

		got, err := RuntimeDir()
		require.NoError(t, err)
		assert.Equal(t, "/tmp/custom-hub", got)
	})

	t.Run("XDG_RUNTIME_DIR used when MCP_HUB_RUNTIME_DIR unset", func(t *testing.T) {
		t.Setenv(EnvRuntimeDir, "")
		t.Setenv("XDG_RUNTIME_DIR", "/run/user/1000")

		got, err := RuntimeDir()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/run/user/1000", "mcp-hub"), got)
	})

	t.Run("platform default when env vars unset", func(t *testing.T) {
		t.Setenv(EnvRuntimeDir, "")
		t.Setenv("XDG_RUNTIME_DIR", "")

		got, err := RuntimeDir()
		require.NoError(t, err)

		if runtime.GOOS == "darwin" {
			home, homeErr := os.UserHomeDir()
			require.NoError(t, homeErr)
			assert.Equal(t, filepath.Join(home, "Library", "Caches", "mcp-hub"), got)
			return
		}
		assert.Equal(t, filepath.Join(os.TempDir(), "mcp-hub-"+strconv.Itoa(os.Getuid())), got)
	})
}

func TestResolveRuntimeDirPlatforms(t *testing.T) {
	homeErr := errors.New("home lookup failed")

	tests := []struct {
		name    string
		goos    string
		env     map[string]string
		home    string
		homeErr error
		tmpDir  string
		uid     int
		want    string
		wantErr error
	}{
		{
			name:   "MCP_HUB_RUNTIME_DIR wins on darwin",
			goos:   "darwin",
			env:    map[string]string{EnvRuntimeDir: "/override/rt", "XDG_RUNTIME_DIR": "/xdg/rt"},
			home:   "/Users/alice",
			tmpDir: "/tmp",
			uid:    501,
			want:   "/override/rt",
		},
		{
			name:   "XDG_RUNTIME_DIR wins over linux fallback",
			goos:   "linux",
			env:    map[string]string{"XDG_RUNTIME_DIR": "/run/user/1000"},
			home:   "/home/alice",
			tmpDir: "/tmp",
			uid:    1000,
			want:   filepath.Join("/run/user/1000", "mcp-hub"),
		},
		{
			name:   "darwin default uses Library Caches",
			goos:   "darwin",
			env:    map[string]string{},
			home:   "/Users/alice",
			tmpDir: "/var/folders/tmp",
			uid:    501,
			want:   filepath.Join("/Users/alice", "Library", "Caches", "mcp-hub"),
		},
		{
			name:    "darwin propagates home dir error",
			goos:    "darwin",
			env:     map[string]string{},
			homeErr: homeErr,
			tmpDir:  "/tmp",
			uid:     501,
			wantErr: homeErr,
		},
		{
			name:   "linux default uses TMPDIR and uid",
			goos:   "linux",
			env:    map[string]string{},
			home:   "/home/alice",
			tmpDir: "/var/tmp",
			uid:    1042,
			want:   filepath.Join("/var/tmp", "mcp-hub-1042"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveRuntimeDir(
				tc.goos,
				func(k string) string { return tc.env[k] },
				func() (string, error) { return tc.home, tc.homeErr },
				func() string { return tc.tmpDir },
				func() int { return tc.uid },
			)
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRuntimeChildPaths(t *testing.T) {
	dir := filepath.Join("/tmp", "mcphub-rt")
	assert.Equal(t, filepath.Join(dir, "api.sock"), SocketPath(dir))
	assert.Equal(t, filepath.Join(dir, "hubd.lock"), LockPath(dir))
	assert.Equal(t, filepath.Join(dir, "hubd.log"), LogPath(dir))
}
