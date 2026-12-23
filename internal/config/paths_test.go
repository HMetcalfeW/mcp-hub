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
		assert.Equal(t, filepath.FromSlash("/custom/config.toml"), got)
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
		if runtime.GOOS == "windows" {
			assert.Equal(t, filepath.Join(os.Getenv("APPDATA"), "mcp-hub", "config.toml"), got)
			return
		}
		assert.Equal(t, filepath.Join(home, ".config", "mcp-hub", "config.toml"), got)
	})
}

func TestResolveConfigPathError(t *testing.T) {
	homeErr := errors.New("no home")
	_, err := resolveConfigPath(
		"linux",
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
		assert.Equal(t, filepath.FromSlash("/tmp/custom-hub"), got)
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
		if runtime.GOOS == "windows" {
			assert.Equal(t, filepath.Join(os.Getenv("LOCALAPPDATA"), "mcp-hub", "run"), got)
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
			want:   filepath.FromSlash("/override/rt"),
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
	assert.Equal(t, filepath.Join(dir, "http.token"), HTTPTokenPath(dir))
}

func TestCacheDir(t *testing.T) {
	t.Run("MCP_HUB_CACHE_DIR overrides XDG_CACHE_HOME", func(t *testing.T) {
		t.Setenv(EnvCacheDir, "/tmp/custom-cache/")
		t.Setenv("XDG_CACHE_HOME", "/xdg/cache")

		got, err := CacheDir()
		require.NoError(t, err)
		assert.Equal(t, filepath.FromSlash("/tmp/custom-cache"), got)
	})

	t.Run("XDG_CACHE_HOME used when MCP_HUB_CACHE_DIR unset", func(t *testing.T) {
		t.Setenv(EnvCacheDir, "   ")
		t.Setenv("XDG_CACHE_HOME", "/xdg/cache")

		got, err := CacheDir()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/xdg/cache", "mcp-hub"), got)
	})

	t.Run("platform default when env vars unset", func(t *testing.T) {
		home, err := os.UserHomeDir()
		require.NoError(t, err)
		t.Setenv(EnvCacheDir, "")
		t.Setenv("XDG_CACHE_HOME", "")

		got, err := CacheDir()
		require.NoError(t, err)

		if runtime.GOOS == "darwin" {
			assert.Equal(t, filepath.Join(home, "Library", "Caches", "mcp-hub"), got)
			return
		}
		if runtime.GOOS == "windows" {
			assert.Equal(t, filepath.Join(os.Getenv("LOCALAPPDATA"), "mcp-hub", "cache"), got)
			return
		}
		assert.Equal(t, filepath.Join(home, ".cache", "mcp-hub"), got)
	})
}

func TestResolveCacheDirPlatforms(t *testing.T) {
	homeErr := errors.New("home lookup failed")

	tests := []struct {
		name    string
		goos    string
		env     map[string]string
		home    string
		homeErr error
		want    string
		wantErr error
	}{
		{
			name: "MCP_HUB_CACHE_DIR wins on darwin",
			goos: "darwin",
			env:  map[string]string{EnvCacheDir: "/override/cache/../hub", "XDG_CACHE_HOME": "/xdg/cache"},
			home: "/Users/alice",
			want: filepath.FromSlash("/override/hub"),
		},
		{
			name: "XDG_CACHE_HOME wins over linux fallback",
			goos: "linux",
			env:  map[string]string{"XDG_CACHE_HOME": "/xdg/cache"},
			home: "/home/alice",
			want: filepath.Join("/xdg/cache", "mcp-hub"),
		},
		{
			name: "darwin default uses Library Caches",
			goos: "darwin",
			env:  map[string]string{},
			home: "/Users/alice",
			want: filepath.Join("/Users/alice", "Library", "Caches", "mcp-hub"),
		},
		{
			name: "linux default uses dot-cache",
			goos: "linux",
			env:  map[string]string{},
			home: "/home/alice",
			want: filepath.Join("/home/alice", ".cache", "mcp-hub"),
		},
		{
			name:    "darwin propagates home dir error",
			goos:    "darwin",
			env:     map[string]string{},
			homeErr: homeErr,
			wantErr: homeErr,
		},
		{
			name:    "linux propagates home dir error",
			goos:    "linux",
			env:     map[string]string{},
			homeErr: homeErr,
			wantErr: homeErr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveCacheDir(
				tc.goos,
				func(k string) string { return tc.env[k] },
				func() (string, error) { return tc.home, tc.homeErr },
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

func TestCatalogPath(t *testing.T) {
	dir := filepath.Join("/tmp", "mcphub-cache")
	assert.Equal(t, filepath.Join(dir, "catalog.json"), CatalogPath(dir))
}

func TestAuthDir(t *testing.T) {
	t.Run("MCP_HUB_AUTH_DIR overrides XDG_DATA_HOME", func(t *testing.T) {
		t.Setenv(EnvAuthDir, "/tmp/custom-auth/")
		t.Setenv("XDG_DATA_HOME", "/xdg/data")

		got, err := AuthDir()
		require.NoError(t, err)
		assert.Equal(t, filepath.FromSlash("/tmp/custom-auth"), got)
	})

	t.Run("XDG_DATA_HOME used when MCP_HUB_AUTH_DIR unset", func(t *testing.T) {
		t.Setenv(EnvAuthDir, "   ")
		t.Setenv("XDG_DATA_HOME", "/xdg/data")

		got, err := AuthDir()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/xdg/data", "mcp-hub"), got)
	})

	t.Run("platform default when env vars unset", func(t *testing.T) {
		home, err := os.UserHomeDir()
		require.NoError(t, err)
		t.Setenv(EnvAuthDir, "")
		t.Setenv("XDG_DATA_HOME", "")

		got, err := AuthDir()
		require.NoError(t, err)

		if runtime.GOOS == "darwin" {
			assert.Equal(t, filepath.Join(home, "Library", "Application Support", "mcp-hub"), got)
			return
		}
		if runtime.GOOS == "windows" {
			assert.Equal(t, filepath.Join(os.Getenv("LOCALAPPDATA"), "mcp-hub", "data"), got)
			return
		}
		assert.Equal(t, filepath.Join(home, ".local", "share", "mcp-hub"), got)
	})
}

func TestResolveAuthDirPlatforms(t *testing.T) {
	homeErr := errors.New("home lookup failed")

	tests := []struct {
		name    string
		goos    string
		env     map[string]string
		home    string
		homeErr error
		want    string
		wantErr error
	}{
		{
			name: "MCP_HUB_AUTH_DIR wins on darwin",
			goos: "darwin",
			env:  map[string]string{EnvAuthDir: "/override/auth/../hub", "XDG_DATA_HOME": "/xdg/data"},
			home: "/Users/alice",
			want: filepath.FromSlash("/override/hub"),
		},
		{
			name: "XDG_DATA_HOME wins over linux fallback",
			goos: "linux",
			env:  map[string]string{"XDG_DATA_HOME": "/xdg/data"},
			home: "/home/alice",
			want: filepath.Join("/xdg/data", "mcp-hub"),
		},
		{
			name: "darwin default uses Library Application Support",
			goos: "darwin",
			env:  map[string]string{},
			home: "/Users/alice",
			want: filepath.Join("/Users/alice", "Library", "Application Support", "mcp-hub"),
		},
		{
			name: "linux default uses dot-local share",
			goos: "linux",
			env:  map[string]string{},
			home: "/home/alice",
			want: filepath.Join("/home/alice", ".local", "share", "mcp-hub"),
		},
		{
			name:    "darwin propagates home dir error",
			goos:    "darwin",
			env:     map[string]string{},
			homeErr: homeErr,
			wantErr: homeErr,
		},
		{
			name:    "linux propagates home dir error",
			goos:    "linux",
			env:     map[string]string{},
			homeErr: homeErr,
			wantErr: homeErr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveAuthDir(
				tc.goos,
				func(k string) string { return tc.env[k] },
				func() (string, error) { return tc.home, tc.homeErr },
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

func TestTokensAndTrustedPaths(t *testing.T) {
	assert.Equal(t, filepath.Join("/tmp/auth", "tokens.json"), TokensPath("/tmp/auth"))
	assert.Equal(t, filepath.Join("/tmp/cfg", "trusted.json"), TrustedPath("/tmp/cfg"))

	t.Run("DefaultTrustedPath derives from MCP_HUB_CONFIG dir", func(t *testing.T) {
		t.Setenv(EnvConfigPath, "/custom/hub/config.toml")
		t.Setenv("XDG_CONFIG_HOME", "/xdg/config")

		got, err := DefaultTrustedPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/custom/hub", "trusted.json"), got)
	})

	t.Run("DefaultTrustedPath derives from XDG_CONFIG_HOME when MCP_HUB_CONFIG unset", func(t *testing.T) {
		t.Setenv(EnvConfigPath, "")
		t.Setenv("XDG_CONFIG_HOME", "/xdg/config")

		got, err := DefaultTrustedPath()
		require.NoError(t, err)
		assert.Equal(t, filepath.Join("/xdg/config", "mcp-hub", "trusted.json"), got)
	})

	t.Run("resolveDefaultTrustedPath propagates home error", func(t *testing.T) {
		homeErr := errors.New("no home")
		_, err := resolveDefaultTrustedPath(
			"linux",
			func(string) string { return "" },
			func() (string, error) { return "", homeErr },
		)
		assert.ErrorIs(t, err, homeErr)
	})
}

func TestResolveWindowsDirs(t *testing.T) {
	env := map[string]string{"APPDATA": "/appdata/roaming", "LOCALAPPDATA": "/appdata/local"}
	for name, tc := range map[string]struct {
		env                          map[string]string
		config, runtime, cache, auth string
	}{
		"application data variables": {
			env:     env,
			config:  "/appdata/roaming/mcp-hub/config.toml",
			runtime: "/appdata/local/mcp-hub/run",
			cache:   "/appdata/local/mcp-hub/cache",
			auth:    "/appdata/local/mcp-hub/data",
		},
		"profile fallback": {
			env:     map[string]string{},
			config:  "/profile/AppData/Roaming/mcp-hub/config.toml",
			runtime: "/profile/AppData/Local/mcp-hub/run",
			cache:   "/profile/AppData/Local/mcp-hub/cache",
			auth:    "/profile/AppData/Local/mcp-hub/data",
		},
	} {
		t.Run(name, func(t *testing.T) {
			getenv := func(k string) string { return tc.env[k] }
			home := func() (string, error) { return "/profile", nil }

			got, err := resolveConfigPath("windows", getenv, home)
			require.NoError(t, err)
			assert.Equal(t, filepath.FromSlash(tc.config), got)
			got, err = resolveRuntimeDir("windows", getenv, home, os.TempDir, os.Getuid)
			require.NoError(t, err)
			assert.Equal(t, filepath.FromSlash(tc.runtime), got)
			got, err = resolveCacheDir("windows", getenv, home)
			require.NoError(t, err)
			assert.Equal(t, filepath.FromSlash(tc.cache), got)
			got, err = resolveAuthDir("windows", getenv, home)
			require.NoError(t, err)
			assert.Equal(t, filepath.FromSlash(tc.auth), got)
		})
	}

	t.Run("home error", func(t *testing.T) {
		homeErr := errors.New("no home")
		getenv := func(string) string { return "" }
		home := func() (string, error) { return "", homeErr }
		for _, resolve := range []func() (string, error){
			func() (string, error) { return resolveConfigPath("windows", getenv, home) },
			func() (string, error) { return resolveRuntimeDir("windows", getenv, home, os.TempDir, os.Getuid) },
			func() (string, error) { return resolveCacheDir("windows", getenv, home) },
			func() (string, error) { return resolveAuthDir("windows", getenv, home) },
		} {
			_, err := resolve()
			assert.ErrorIs(t, err, homeErr)
		}
	})
}
