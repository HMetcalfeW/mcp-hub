package config

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

const (
	appDirName        = "mcp-hub"
	configFileName    = "config.toml"
	catalogFileName   = "catalog.json"
	tokensFileName    = "tokens.json"
	trustedFileName   = "trusted.json"
	socketFileName    = "api.sock"
	lockFileName      = "hubd.lock"
	logFileName       = "hubd.log"
	httpTokenFileName = "http.token"
	goosWindows       = "windows"
)

// ConfigPath resolves the path to config.toml using MCP_HUB_CONFIG,
// $XDG_CONFIG_HOME/mcp-hub/config.toml, %APPDATA%\mcp-hub on Windows, or
// ~/.config/mcp-hub/config.toml.
//
//nolint:revive // ConfigPath is specified by the Milestone 1 API to distinguish it from SocketPath/LockPath/LogPath.
func ConfigPath() (string, error) {
	return resolveConfigPath(runtime.GOOS, os.Getenv, os.UserHomeDir)
}

// RuntimeDir resolves the daemon runtime directory using MCP_HUB_RUNTIME_DIR,
// $XDG_RUNTIME_DIR/mcp-hub, ~/Library/Caches/mcp-hub on darwin,
// %LOCALAPPDATA%\mcp-hub\run on Windows, or $TMPDIR/mcp-hub-<uid> on other platforms.
func RuntimeDir() (string, error) {
	return resolveRuntimeDir(runtime.GOOS, os.Getenv, os.UserHomeDir, os.TempDir, os.Getuid)
}

// CacheDir resolves the mcp-hub cache directory using MCP_HUB_CACHE_DIR,
// $XDG_CACHE_HOME/mcp-hub, ~/Library/Caches/mcp-hub on darwin,
// %LOCALAPPDATA%\mcp-hub\cache on Windows, or ~/.cache/mcp-hub on other platforms.
func CacheDir() (string, error) {
	return resolveCacheDir(runtime.GOOS, os.Getenv, os.UserHomeDir)
}

// AuthDir resolves the mcp-hub auth directory using MCP_HUB_AUTH_DIR,
// $XDG_DATA_HOME/mcp-hub, ~/Library/Application Support/mcp-hub on darwin,
// %LOCALAPPDATA%\mcp-hub\data on Windows, or ~/.local/share/mcp-hub on
// other platforms.
func AuthDir() (string, error) {
	return resolveAuthDir(runtime.GOOS, os.Getenv, os.UserHomeDir)
}

// CatalogPath returns the catalog index file path inside cacheDir.
func CatalogPath(cacheDir string) string {
	return filepath.Join(cacheDir, catalogFileName)
}

// TokensPath returns the OAuth token store file path inside authDir.
func TokensPath(authDir string) string {
	return filepath.Join(authDir, tokensFileName)
}

// TrustedPath returns the repo trust store file path inside configDir.
func TrustedPath(configDir string) string {
	return filepath.Join(configDir, trustedFileName)
}

// DefaultTrustedPath resolves the default trusted.json path alongside ConfigPath().
func DefaultTrustedPath() (string, error) {
	return resolveDefaultTrustedPath(runtime.GOOS, os.Getenv, os.UserHomeDir)
}

// SocketPath returns the daemon Unix socket path inside runtimeDir.
func SocketPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, socketFileName)
}

// LockPath returns the daemon lockfile path inside runtimeDir.
func LockPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, lockFileName)
}

// LogPath returns the daemon log file path inside runtimeDir.
func LogPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, logFileName)
}

// HTTPTokenPath returns the loopback Streamable HTTP bearer token path inside runtimeDir.
func HTTPTokenPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, httpTokenFileName)
}

func resolveConfigPath(
	goos string,
	getenv func(string) string,
	userHomeDir func() (string, error),
) (string, error) {
	if v := strings.TrimSpace(getenv(EnvConfigPath)); v != "" {
		return filepath.Clean(v), nil
	}
	if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(xdg, appDirName, configFileName), nil
	}
	if goos == goosWindows {
		dir, err := windowsDir(getenv, userHomeDir, "APPDATA", "Roaming")
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, configFileName), nil
	}
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".config", appDirName, configFileName), nil
}

func resolveRuntimeDir(
	goos string,
	getenv func(string) string,
	userHomeDir func() (string, error),
	tempDir func() string,
	getUID func() int,
) (string, error) {
	if v := strings.TrimSpace(getenv(EnvRuntimeDir)); v != "" {
		return filepath.Clean(v), nil
	}
	if xdg := strings.TrimSpace(getenv("XDG_RUNTIME_DIR")); xdg != "" {
		return filepath.Join(xdg, appDirName), nil
	}
	if goos == goosWindows {
		dir, err := windowsDir(getenv, userHomeDir, "LOCALAPPDATA", "Local")
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, "run"), nil
	}
	if goos == "darwin" {
		home, err := userHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve home directory: %w", err)
		}
		return filepath.Join(home, "Library", "Caches", appDirName), nil
	}
	return filepath.Join(tempDir(), appDirName+"-"+strconv.Itoa(getUID())), nil
}

func resolveCacheDir(
	goos string,
	getenv func(string) string,
	userHomeDir func() (string, error),
) (string, error) {
	if v := strings.TrimSpace(getenv(EnvCacheDir)); v != "" {
		return filepath.Clean(v), nil
	}
	if xdg := strings.TrimSpace(getenv("XDG_CACHE_HOME")); xdg != "" {
		return filepath.Join(xdg, appDirName), nil
	}
	if goos == goosWindows {
		dir, err := windowsDir(getenv, userHomeDir, "LOCALAPPDATA", "Local")
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, "cache"), nil
	}
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	if goos == "darwin" {
		return filepath.Join(home, "Library", "Caches", appDirName), nil
	}
	return filepath.Join(home, ".cache", appDirName), nil
}

func resolveAuthDir(
	goos string,
	getenv func(string) string,
	userHomeDir func() (string, error),
) (string, error) {
	if v := strings.TrimSpace(getenv(EnvAuthDir)); v != "" {
		return filepath.Clean(v), nil
	}
	if xdg := strings.TrimSpace(getenv("XDG_DATA_HOME")); xdg != "" {
		return filepath.Join(xdg, appDirName), nil
	}
	if goos == goosWindows {
		dir, err := windowsDir(getenv, userHomeDir, "LOCALAPPDATA", "Local")
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, "data"), nil
	}
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	if goos == "darwin" {
		return filepath.Join(home, "Library", "Application Support", appDirName), nil
	}
	return filepath.Join(home, ".local", "share", appDirName), nil
}

func resolveDefaultTrustedPath(
	goos string,
	getenv func(string) string,
	userHomeDir func() (string, error),
) (string, error) {
	cfgPath, err := resolveConfigPath(goos, getenv, userHomeDir)
	if err != nil {
		return "", err
	}
	return TrustedPath(filepath.Dir(cfgPath)), nil
}

// windowsDir returns mcp-hub's folder under the named application data variable,
// falling back to its usual place under the user profile.
func windowsDir(
	getenv func(string) string,
	userHomeDir func() (string, error),
	envKey, fallback string,
) (string, error) {
	if base := strings.TrimSpace(getenv(envKey)); base != "" {
		return filepath.Join(base, appDirName), nil
	}
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, "AppData", fallback, appDirName), nil
}
