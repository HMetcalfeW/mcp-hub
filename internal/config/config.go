// Package config defines the mcp-hub configuration schema, path resolution,
// validation rules, and atomic TOML persistence.
//
// The value types and their rules live in internal/servercfg, which imports no
// TOML. The names here alias them.
package config

import (
	"errors"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// Aliases of the servercfg constants; see that package for what each means.
const (
	TransportStdio = servercfg.TransportStdio
	TransportHTTP  = servercfg.TransportHTTP

	AuthNone   = servercfg.AuthNone
	AuthBearer = servercfg.AuthBearer
	AuthOAuth  = servercfg.AuthOAuth

	ScopeSession       = servercfg.ScopeSession
	ScopeShared        = servercfg.ScopeShared
	DefaultMaxInflight = servercfg.DefaultMaxInflight
	MaxServerNameLen   = servercfg.MaxServerNameLen

	PolicyAllow = servercfg.PolicyAllow
	PolicyAsk   = servercfg.PolicyAsk
	PolicyDeny  = servercfg.PolicyDeny

	DefaultPolicyWrite            = servercfg.DefaultPolicyWrite
	DefaultPolicyDestructive      = servercfg.DefaultPolicyDestructive
	DefaultPolicySampling         = servercfg.DefaultPolicySampling
	DefaultMaxOutputBytes         = servercfg.DefaultMaxOutputBytes
	DefaultMaxErrorBytes          = servercfg.DefaultMaxErrorBytes
	DefaultResultCacheTTL         = servercfg.DefaultResultCacheTTL
	DefaultResultCacheTTLDuration = servercfg.DefaultResultCacheTTLDuration
)

const (
	// EnvConfigPath overrides the default config.toml path when set.
	EnvConfigPath = "MCP_HUB_CONFIG"
	// EnvRuntimeDir overrides the default daemon runtime directory when set.
	EnvRuntimeDir = "MCP_HUB_RUNTIME_DIR"
	// EnvCacheDir overrides the default cache directory when set.
	EnvCacheDir = "MCP_HUB_CACHE_DIR"
	// EnvAuthDir overrides the default auth directory (tokens.json) when set.
	EnvAuthDir = "MCP_HUB_AUTH_DIR"

	// RepoConfigFileName is the filename searched for repo-local MCP server configuration.
	RepoConfigFileName = ".mcp-hub.toml"
	// CurrentTrustVersion is the current schema version of trusted.json.
	CurrentTrustVersion = 1
)

// The errors are the same values as in servercfg, so errors.Is matches either.
var (
	ErrNotFound      = servercfg.ErrNotFound
	ErrAlreadyExists = servercfg.ErrAlreadyExists
	ErrInvalidConfig = servercfg.ErrInvalidConfig
	ErrInvalidServer = servercfg.ErrInvalidServer
	ErrInvalidPolicy = servercfg.ErrInvalidPolicy
)

var (
	// ErrRepoPolicyForbidden reports a repo-local config attempting to define policy or read_only_overrides.
	ErrRepoPolicyForbidden = errors.New("repo config forbids policy and read_only_overrides")
	// ErrRepoServerConflict reports a repo-local server name colliding with global config.
	ErrRepoServerConflict = errors.New("repo server conflicts with global server")
	// ErrInvalidTrustStore reports a malformed or invalid trust store.
	ErrInvalidTrustStore = errors.New("invalid trust store")
)

var sha256HexPattern = servercfg.SHA256Hex

type (
	// DaemonConfig is servercfg.DaemonConfig, methods included.
	DaemonConfig = servercfg.DaemonConfig
	// Config is servercfg.Config, methods included.
	Config = servercfg.Config
	// ServerPolicy is servercfg.ServerPolicy, methods included.
	ServerPolicy = servercfg.ServerPolicy
	// PolicyConfig is servercfg.PolicyConfig, methods included.
	PolicyConfig = servercfg.PolicyConfig
	// ReadOnlyOverride is servercfg.ReadOnlyOverride, methods included.
	ReadOnlyOverride = servercfg.ReadOnlyOverride
	// ServerConfig is servercfg.ServerConfig, methods included.
	ServerConfig = servercfg.ServerConfig
)

// DefaultPolicy calls servercfg.DefaultPolicy.
func DefaultPolicy() PolicyConfig { return servercfg.DefaultPolicy() }

// Default calls servercfg.Default.
func Default() *Config { return servercfg.Default() }

// ValidateDaemon calls servercfg.ValidateDaemon.
func ValidateDaemon(d DaemonConfig) error { return servercfg.ValidateDaemon(d) }

// ValidatePolicy calls servercfg.ValidatePolicy.
func ValidatePolicy(p PolicyConfig) error { return servercfg.ValidatePolicy(p) }

// ValidateServerName calls servercfg.ValidateServerName.
func ValidateServerName(name string) error { return servercfg.ValidateServerName(name) }

// ValidateServer calls servercfg.ValidateServer.
func ValidateServer(name string, srv ServerConfig) error { return servercfg.ValidateServer(name, srv) }

// RedactURL calls servercfg.RedactURL.
func RedactURL(rawURL string) string { return servercfg.RedactURL(rawURL) }

func normalizeConfig(c *Config) *Config {
	out := &Config{
		Daemon:  DaemonConfig{Listen: strings.TrimSpace(c.Daemon.Listen)},
		Policy:  c.Policy.Normalized(),
		Servers: make(map[string]ServerConfig, len(c.Servers)),
	}
	for name, srv := range c.Servers {
		out.Servers[name] = srv.Normalized()
	}
	return out
}
