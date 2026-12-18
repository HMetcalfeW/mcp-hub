package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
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

	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(normalizeConfig(cfg)); err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	if err := atomicfile.WriteFile(path, buf.Bytes()); err != nil {
		return fmt.Errorf("write config %q: %w", path, err)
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

	unlock, err := atomicfile.Lock(path)
	if err != nil {
		return nil, fmt.Errorf("lock config %q: %w", path, err)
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
