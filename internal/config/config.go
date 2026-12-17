// Package config defines the mcp-hub configuration schema, path resolution,
// validation rules, and atomic TOML persistence.
package config

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	// TransportStdio runs an upstream MCP server as a local subprocess over stdin/stdout.
	TransportStdio = "stdio"
	// ScopeSession binds an upstream subprocess to a single client session.
	ScopeSession = "session"
	// ScopeShared shares a single upstream subprocess across client sessions.
	ScopeShared = "shared"
	// DefaultMaxInflight is the default concurrent tool-call limit per upstream.
	DefaultMaxInflight = 8
	// MaxServerNameLen is the maximum allowed length of a server name.
	MaxServerNameLen = 64

	// EnvConfigPath overrides the default config.toml path when set.
	EnvConfigPath = "MCP_HUB_CONFIG"
	// EnvRuntimeDir overrides the default daemon runtime directory when set.
	EnvRuntimeDir = "MCP_HUB_RUNTIME_DIR"
)

var (
	// ErrNotFound reports that a named server does not exist in config.
	ErrNotFound = errors.New("server not found")
	// ErrAlreadyExists reports that a server name is already registered.
	ErrAlreadyExists = errors.New("server already exists")
	// ErrInvalidConfig reports malformed or invalid top-level configuration.
	ErrInvalidConfig = errors.New("invalid config")
	// ErrInvalidServer reports an invalid server name or server definition.
	ErrInvalidServer = errors.New("invalid server config")
)

var (
	serverNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	envNamePattern    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// Config is the root mcp-hub configuration decoded from config.toml.
type Config struct {
	Policy  PolicyConfig            `toml:"policy"`
	Servers map[string]ServerConfig `toml:"servers"`
}

// PolicyConfig is stubbed for Milestone 2 policy and budget controls.
type PolicyConfig struct{}

// ServerConfig describes a configured upstream MCP server.
type ServerConfig struct {
	Transport   string   `toml:"transport"`
	Command     string   `toml:"command,omitempty"`
	Args        []string `toml:"args,omitempty"`
	URL         string   `toml:"url,omitempty"`
	Scope       string   `toml:"scope,omitempty"`
	Profiles    []string `toml:"profiles,omitempty"`
	Tags        []string `toml:"tags,omitempty"`
	Env         []string `toml:"env,omitempty"`
	MaxInflight int      `toml:"max_inflight,omitempty"`
}

// Default returns a new empty Config with an initialized Servers map.
func Default() *Config {
	return &Config{
		Servers: make(map[string]ServerConfig),
	}
}

// ValidateServerName checks that name is a valid MCP server identifier.
func ValidateServerName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: server name is required", ErrInvalidServer)
	}
	if len(name) > MaxServerNameLen {
		return fmt.Errorf("%w: server name %q exceeds %d characters", ErrInvalidServer, name, MaxServerNameLen)
	}
	// "__" is reserved as the passthrough <server>__<tool> namespace delimiter.
	if strings.Contains(name, "__") {
		return fmt.Errorf("%w: server name %q must not contain \"__\"", ErrInvalidServer, name)
	}
	if !serverNamePattern.MatchString(name) {
		return fmt.Errorf("%w: server name %q must match %s", ErrInvalidServer, name, serverNamePattern.String())
	}
	return nil
}

// ValidateServer validates a server name and its configuration.
func ValidateServer(name string, srv ServerConfig) error {
	if err := ValidateServerName(name); err != nil {
		return err
	}
	if srv.MaxInflight < 0 {
		return fmt.Errorf("%w: max_inflight must be >= 0, got %d", ErrInvalidServer, srv.MaxInflight)
	}

	transport := srv.Transport
	if transport == "" {
		transport = TransportStdio
	}
	if transport != TransportStdio {
		return fmt.Errorf("%w: unsupported transport %q (Milestone 1 supports %q only)", ErrInvalidServer, transport, TransportStdio)
	}

	if strings.TrimSpace(srv.Command) == "" {
		return fmt.Errorf("%w: stdio server requires a non-empty command", ErrInvalidServer)
	}
	if srv.URL != "" {
		return fmt.Errorf("%w: stdio server must not set url", ErrInvalidServer)
	}

	scope := srv.Scope
	if scope == "" {
		scope = ScopeSession
	}
	if scope != ScopeSession && scope != ScopeShared {
		return fmt.Errorf("%w: unsupported scope %q (must be %q or %q)", ErrInvalidServer, scope, ScopeSession, ScopeShared)
	}

	if err := validateEnvNames(srv.Env); err != nil {
		return err
	}
	if scope == ScopeShared && len(srv.Env) > 0 {
		return fmt.Errorf("%w: scope %q forbids forwarded env vars", ErrInvalidServer, ScopeShared)
	}
	if err := validateNonBlankList("profiles", srv.Profiles); err != nil {
		return err
	}
	return validateNonBlankList("tags", srv.Tags)
}

func validateEnvNames(env []string) error {
	seen := make(map[string]struct{}, len(env))
	for _, entry := range env {
		if key, _, hasEq := strings.Cut(entry, "="); hasEq {
			// Omit the value after '=' so accidental plaintext secrets never reach logs or stderr.
			return fmt.Errorf("%w: env entry for %q must be a variable name only (no '=')", ErrInvalidServer, key)
		}
		if !envNamePattern.MatchString(entry) {
			return fmt.Errorf("%w: invalid env variable name %q", ErrInvalidServer, entry)
		}
		if _, dup := seen[entry]; dup {
			return fmt.Errorf("%w: duplicate env variable %q", ErrInvalidServer, entry)
		}
		seen[entry] = struct{}{}
	}
	return nil
}

func validateNonBlankList(field string, items []string) error {
	for _, item := range items {
		if strings.TrimSpace(item) == "" {
			return fmt.Errorf("%w: %s must not contain empty entries", ErrInvalidServer, field)
		}
	}
	return nil
}

func (s ServerConfig) clone() ServerConfig {
	out := s
	out.Args = slices.Clone(s.Args)
	out.Profiles = slices.Clone(s.Profiles)
	out.Tags = slices.Clone(s.Tags)
	out.Env = slices.Clone(s.Env)
	return out
}

// Normalized returns a deep-copied ServerConfig with defaults populated for
// transport, scope, and max_inflight. Negative max_inflight is preserved so
// validation still rejects it.
func (s ServerConfig) Normalized() ServerConfig {
	out := s.clone()
	if out.Transport == "" {
		out.Transport = TransportStdio
	}
	if out.Transport == TransportStdio && out.Scope == "" {
		out.Scope = ScopeSession
	}
	if out.MaxInflight == 0 {
		out.MaxInflight = DefaultMaxInflight
	}
	return out
}

// MatchesProfile reports whether the server is active for the requested profile.
// Servers with no configured profiles match both the default (empty) profile
// and every named profile.
func (s ServerConfig) MatchesProfile(profile string) bool {
	if len(s.Profiles) == 0 {
		return true
	}
	if profile == "" {
		return false
	}
	return slices.Contains(s.Profiles, profile)
}

// Validate checks all configured servers in deterministic name order.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("%w: config is nil", ErrInvalidConfig)
	}
	for _, name := range c.SortedServerNames() {
		if err := ValidateServer(name, c.Servers[name]); err != nil {
			return fmt.Errorf("%w: server %q: %w", ErrInvalidConfig, name, err)
		}
	}
	return nil
}

// AddServer validates and inserts a normalized copy of srv under name.
func (c *Config) AddServer(name string, srv ServerConfig) error {
	if c == nil {
		return fmt.Errorf("%w: config is nil", ErrInvalidConfig)
	}
	if err := ValidateServer(name, srv); err != nil {
		return err
	}
	if c.Servers == nil {
		c.Servers = make(map[string]ServerConfig)
	}
	if _, exists := c.Servers[name]; exists {
		return fmt.Errorf("%w: %q", ErrAlreadyExists, name)
	}
	c.Servers[name] = srv.Normalized()
	return nil
}

// RemoveServer deletes the named server from config or returns ErrNotFound.
func (c *Config) RemoveServer(name string) error {
	if c == nil {
		return fmt.Errorf("%w: config is nil", ErrInvalidConfig)
	}
	if _, exists := c.Servers[name]; !exists {
		return fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	delete(c.Servers, name)
	return nil
}

// SortedServerNames returns all configured server names in lexicographical order.
func (c *Config) SortedServerNames() []string {
	if c == nil || len(c.Servers) == 0 {
		return []string{}
	}
	names := make([]string, 0, len(c.Servers))
	for name := range c.Servers {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Clone returns a deep copy of the configuration.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	out := &Config{
		Policy:  c.Policy,
		Servers: make(map[string]ServerConfig, len(c.Servers)),
	}
	for name, srv := range c.Servers {
		out.Servers[name] = srv.clone()
	}
	return out
}

func normalizeConfig(c *Config) *Config {
	out := &Config{
		Policy:  c.Policy,
		Servers: make(map[string]ServerConfig, len(c.Servers)),
	}
	for name, srv := range c.Servers {
		out.Servers[name] = srv.Normalized()
	}
	return out
}
