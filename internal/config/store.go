package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/BurntSushi/toml"
)

// Load reads, decodes, normalizes, and validates a TOML configuration file.
// If the file does not exist, Load returns an empty Default config.
func Load(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: config path is required", ErrInvalidConfig)
	}

	//nolint:gosec // G304: path is the configured mcp-hub config file path
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Default(), nil
		}
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	// Decode into a zero-policy Config so omitted fields get defaults during
	// normalization while explicit negative budgets stay negative for validation.
	cfg := &Config{
		Servers: make(map[string]ServerConfig),
	}
	md, err := toml.Decode(string(data), cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: parse config %q: %w", ErrInvalidConfig, path, err)
	}
	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, len(undecoded))
		for i, key := range undecoded {
			keys[i] = key.String()
		}
		return nil, fmt.Errorf("%w: unknown config keys: %s", ErrInvalidConfig, strings.Join(keys, ", "))
	}

	normalized := normalizeConfig(cfg)
	if err := normalized.Validate(); err != nil {
		return nil, err
	}
	return normalized, nil
}

// Save validates cfg and atomically writes it to path with 0600 permissions
// inside a 0700 parent directory.
func Save(path string, cfg *Config) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("%w: config path is required", ErrInvalidConfig)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config directory %q: %w", dir, err)
	}

	normalized := normalizeConfig(cfg)
	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp config file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()

	if err := writeTempConfig(tmpFile, normalized); err != nil {
		removeTempFile(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		removeTempFile(tmpPath)
		return fmt.Errorf("rename config %q: %w", path, err)
	}
	return nil
}

// Update serializes a Load -> fn -> Save mutation using an exclusive flock on
// the sibling <path>.lock file.
func Update(path string, fn func(*Config) error) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: config path is required", ErrInvalidConfig)
	}
	if fn == nil {
		return nil, fmt.Errorf("%w: update function is nil", ErrInvalidConfig)
	}

	unlock, err := lockConfigFile(path)
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := Load(path)
	if err != nil {
		return nil, err
	}
	if err := fn(cfg); err != nil {
		return nil, err
	}
	if err := Save(path, cfg); err != nil {
		return nil, err
	}
	return normalizeConfig(cfg), nil
}

func writeTempConfig(f *os.File, cfg *Config) (retErr error) {
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close temp config file: %w", closeErr)
		}
	}()

	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp config file: %w", err)
	}
	if err := toml.NewEncoder(f).Encode(cfg); err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync temp config file: %w", err)
	}
	return nil
}

func removeTempFile(tmpPath string) {
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("failed to remove temp config file", "func", "config.removeTempFile", "path", tmpPath, "err", err)
	}
}

func lockConfigFile(path string) (func(), error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create config directory %q: %w", dir, err)
	}

	lockPath := path + ".lock"
	//nolint:gosec // G304: lockPath is a sibling of the configured mcp-hub config file
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open config lock %q: %w", lockPath, err)
	}

	rawFD := lockFile.Fd()
	if rawFD > math.MaxInt {
		_ = lockFile.Close()
		return nil, fmt.Errorf("invalid lock file descriptor for %q", lockPath)
	}
	fd := int(rawFD)

	if err := flockExclusive(fd); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("lock config %q: %w", lockPath, err)
	}

	return func() {
		if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
			slog.Warn("failed to unlock config lock file", "func", "config.lockConfigFile", "path", lockPath, "err", err)
		}
		if err := lockFile.Close(); err != nil {
			slog.Warn("failed to close config lock file", "func", "config.lockConfigFile", "path", lockPath, "err", err)
		}
	}, nil
}

func flockExclusive(fd int) error {
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
