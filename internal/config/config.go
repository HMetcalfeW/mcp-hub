// Package config defines the mcp-hub configuration schema, path resolution,
// validation rules, and atomic TOML persistence.
package config

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	// TransportStdio runs an upstream MCP server as a local subprocess over stdin/stdout.
	TransportStdio = "stdio"
	// TransportHTTP connects to a remote upstream MCP server over Streamable HTTP (with SSE fallback).
	TransportHTTP = "http"

	// AuthNone uses no authentication for an HTTP upstream.
	AuthNone = "none"
	// AuthBearer authenticates an HTTP upstream using a Bearer token from an environment variable.
	AuthBearer = "bearer"
	// AuthOAuth authenticates an HTTP upstream using OAuth 2.1 tokens managed by hub login.
	AuthOAuth = "oauth"

	// ScopeSession binds an upstream to a single client session.
	ScopeSession = "session"
	// ScopeShared shares a single upstream across client sessions.
	ScopeShared = "shared"
	// DefaultMaxInflight is the default concurrent tool-call limit per upstream.
	DefaultMaxInflight = 8
	// MaxServerNameLen is the maximum allowed length of a server name.
	MaxServerNameLen = 64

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

	// PolicyAllow permits matching tool calls without interactive confirmation.
	PolicyAllow = "allow"
	// PolicyAsk requires interactive confirmation before executing matching tool calls.
	PolicyAsk = "ask"
	// PolicyDeny blocks matching tool calls.
	PolicyDeny = "deny"

	// DefaultPolicyWrite is the default policy action for write-tier tools.
	DefaultPolicyWrite = PolicyAllow
	// DefaultPolicyDestructive is the default policy action for destructive-tier tools.
	DefaultPolicyDestructive = PolicyDeny
	// DefaultPolicySampling is the default policy action for upstream sampling/createMessage requests.
	DefaultPolicySampling = PolicyAsk
	// DefaultMaxOutputBytes is the default maximum byte budget for normal meta-mode outputs.
	DefaultMaxOutputBytes = 16384
	// DefaultMaxErrorBytes is the default maximum byte budget for error responses.
	DefaultMaxErrorBytes = 32768
	// DefaultResultCacheTTL is the default duration string for cached tool results.
	DefaultResultCacheTTL = "10m"
	// DefaultResultCacheTTLDuration is the default parsed duration for cached tool results.
	DefaultResultCacheTTLDuration = 10 * time.Minute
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
	// ErrInvalidPolicy reports an invalid policy configuration.
	ErrInvalidPolicy = errors.New("invalid policy config")
	// ErrRepoPolicyForbidden reports a repo-local config attempting to define policy or read_only_overrides.
	ErrRepoPolicyForbidden = errors.New("repo config forbids policy and read_only_overrides")
	// ErrRepoServerConflict reports a repo-local server name colliding with global config.
	ErrRepoServerConflict = errors.New("repo server conflicts with global server")
	// ErrInvalidTrustStore reports a malformed or invalid trust store.
	ErrInvalidTrustStore = errors.New("invalid trust store")
)

var (
	serverNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	sha256HexPattern  = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
)

// DaemonConfig configures optional daemon runtime listeners.
type DaemonConfig struct {
	Listen string `toml:"listen,omitempty"`
}

// Config is the root mcp-hub configuration decoded from config.toml.
type Config struct {
	Daemon  DaemonConfig            `toml:"daemon,omitempty"`
	Policy  PolicyConfig            `toml:"policy"`
	Servers map[string]ServerConfig `toml:"servers"`
}

// ServerPolicy defines per-server default actions for write, destructive, and
// sampling requests, and an optional strict_destructive override.
type ServerPolicy struct {
	DefaultWrite       string `toml:"default_write,omitempty"`
	DefaultDestructive string `toml:"default_destructive,omitempty"`
	Sampling           string `toml:"sampling,omitempty"`
	StrictDestructive  *bool  `toml:"strict_destructive,omitempty"`
}

// PolicyConfig defines tool execution policy, sampling policy, and output budget settings.
type PolicyConfig struct {
	DefaultWrite       string                  `toml:"default_write,omitempty"`
	DefaultDestructive string                  `toml:"default_destructive,omitempty"`
	DefaultSampling    string                  `toml:"default_sampling,omitempty"`
	StrictDestructive  bool                    `toml:"strict_destructive,omitempty"`
	MaxOutputBytes     int                     `toml:"max_output_bytes,omitempty"`
	MaxErrorBytes      int                     `toml:"max_error_bytes,omitempty"`
	ResultCacheTTL     string                  `toml:"result_cache_ttl,omitempty"`
	Servers            map[string]ServerPolicy `toml:"servers,omitempty"`
	Tools              map[string]string       `toml:"tools,omitempty"`
}

// ReadOnlyOverride pins a tool definition hash to classify the tool as read-only.
type ReadOnlyOverride struct {
	Tool           string `toml:"tool"`
	DefinitionHash string `toml:"definition_hash"`
}

// ServerConfig describes a configured upstream MCP server.
type ServerConfig struct {
	Transport         string             `toml:"transport"`
	Command           string             `toml:"command,omitempty"`
	Args              []string           `toml:"args,omitempty"`
	URL               string             `toml:"url,omitempty"`
	Auth              string             `toml:"auth,omitempty"`
	AuthEnv           string             `toml:"auth_env,omitempty"`
	Scope             string             `toml:"scope,omitempty"`
	Profiles          []string           `toml:"profiles,omitempty"`
	Tags              []string           `toml:"tags,omitempty"`
	Env               []string           `toml:"env,omitempty"`
	MaxInflight       int                `toml:"max_inflight,omitempty"`
	ReadOnlyOverrides []ReadOnlyOverride `toml:"read_only_overrides,omitempty"`
}

// DefaultPolicy returns a PolicyConfig populated with default policy actions,
// byte budgets, and result cache TTL.
func DefaultPolicy() PolicyConfig {
	return PolicyConfig{
		DefaultWrite:       DefaultPolicyWrite,
		DefaultDestructive: DefaultPolicyDestructive,
		DefaultSampling:    DefaultPolicySampling,
		MaxOutputBytes:     DefaultMaxOutputBytes,
		MaxErrorBytes:      DefaultMaxErrorBytes,
		ResultCacheTTL:     DefaultResultCacheTTL,
	}
}

// Default returns a new Config with default policy settings and an initialized Servers map.
func Default() *Config {
	return &Config{
		Policy:  DefaultPolicy(),
		Servers: make(map[string]ServerConfig),
	}
}

// ValidateDaemon validates optional daemon runtime settings.
func ValidateDaemon(d DaemonConfig) error {
	if strings.TrimSpace(d.Listen) == "" {
		return nil
	}
	if _, _, err := netutil.ValidateLoopbackListenAddr(d.Listen); err != nil {
		return fmt.Errorf("%w: daemon.listen: %w", ErrInvalidConfig, err)
	}
	return nil
}

// ValidatePolicy validates global policy settings, budgets, TTL, per-server
// rules, and per-tool rules.
func ValidatePolicy(p PolicyConfig) error {
	if p.DefaultWrite != "" && !isValidPolicyAction(p.DefaultWrite) {
		return fmt.Errorf("%w: invalid default_write %q (must be %q, %q, or %q)",
			ErrInvalidPolicy, p.DefaultWrite, PolicyAllow, PolicyAsk, PolicyDeny)
	}
	if p.DefaultDestructive != "" && !isValidPolicyAction(p.DefaultDestructive) {
		return fmt.Errorf("%w: invalid default_destructive %q (must be %q, %q, or %q)",
			ErrInvalidPolicy, p.DefaultDestructive, PolicyAllow, PolicyAsk, PolicyDeny)
	}
	if p.DefaultSampling != "" && !isValidPolicyAction(p.DefaultSampling) {
		return fmt.Errorf("%w: invalid default_sampling %q (must be %q, %q, or %q)",
			ErrInvalidPolicy, p.DefaultSampling, PolicyAllow, PolicyAsk, PolicyDeny)
	}
	if p.MaxOutputBytes < 0 {
		return fmt.Errorf("%w: max_output_bytes must be >= 0, got %d", ErrInvalidPolicy, p.MaxOutputBytes)
	}
	if p.MaxErrorBytes < 0 {
		return fmt.Errorf("%w: max_error_bytes must be >= 0, got %d", ErrInvalidPolicy, p.MaxErrorBytes)
	}
	if p.ResultCacheTTL != "" {
		d, err := time.ParseDuration(p.ResultCacheTTL)
		if err != nil {
			return fmt.Errorf("%w: invalid result_cache_ttl %q: %w", ErrInvalidPolicy, p.ResultCacheTTL, err)
		}
		if d <= 0 {
			return fmt.Errorf("%w: result_cache_ttl must be > 0, got %q", ErrInvalidPolicy, p.ResultCacheTTL)
		}
	}
	if err := validatePolicyServers(p.Servers); err != nil {
		return err
	}
	return validatePolicyTools(p.Tools)
}

func validatePolicyServers(servers map[string]ServerPolicy) error {
	for _, name := range slices.Sorted(maps.Keys(servers)) {
		if err := ValidateServerName(name); err != nil {
			return fmt.Errorf("%w: server %q: %w", ErrInvalidPolicy, name, err)
		}
		sp := servers[name]
		if sp.DefaultWrite != "" && !isValidPolicyAction(sp.DefaultWrite) {
			return fmt.Errorf("%w: server %q invalid default_write %q (must be %q, %q, or %q)",
				ErrInvalidPolicy, name, sp.DefaultWrite, PolicyAllow, PolicyAsk, PolicyDeny)
		}
		if sp.DefaultDestructive != "" && !isValidPolicyAction(sp.DefaultDestructive) {
			return fmt.Errorf("%w: server %q invalid default_destructive %q (must be %q, %q, or %q)",
				ErrInvalidPolicy, name, sp.DefaultDestructive, PolicyAllow, PolicyAsk, PolicyDeny)
		}
		if sp.Sampling != "" && !isValidPolicyAction(sp.Sampling) {
			return fmt.Errorf("%w: server %q invalid sampling %q (must be %q, %q, or %q)",
				ErrInvalidPolicy, name, sp.Sampling, PolicyAllow, PolicyAsk, PolicyDeny)
		}
	}
	return nil
}

func validatePolicyTools(tools map[string]string) error {
	for _, key := range slices.Sorted(maps.Keys(tools)) {
		serverName, toolName, ok := strings.Cut(key, "__")
		if !ok {
			return fmt.Errorf("%w: tool key %q must have form <server>__<tool>", ErrInvalidPolicy, key)
		}
		if err := ValidateServerName(serverName); err != nil {
			return fmt.Errorf("%w: tool key %q: %w", ErrInvalidPolicy, key, err)
		}
		if toolName == "" || hasWhitespace(toolName) {
			return fmt.Errorf("%w: tool key %q must have a non-empty tool name without whitespace", ErrInvalidPolicy, key)
		}
		action := tools[key]
		if !isValidPolicyAction(action) {
			return fmt.Errorf("%w: tool %q invalid action %q (must be %q, %q, or %q)",
				ErrInvalidPolicy, key, action, PolicyAllow, PolicyAsk, PolicyDeny)
		}
	}
	return nil
}

func isValidPolicyAction(action string) bool {
	return action == PolicyAllow || action == PolicyAsk || action == PolicyDeny
}

func hasWhitespace(s string) bool {
	return strings.IndexFunc(s, unicode.IsSpace) >= 0
}

func (sp ServerPolicy) clone() ServerPolicy {
	out := sp
	if sp.StrictDestructive != nil {
		out.StrictDestructive = new(*sp.StrictDestructive)
	}
	return out
}

// Clone returns a deep copy of the policy configuration.
func (p PolicyConfig) Clone() PolicyConfig {
	out := p
	if p.Servers != nil {
		out.Servers = make(map[string]ServerPolicy, len(p.Servers))
		for name, sp := range p.Servers {
			out.Servers[name] = sp.clone()
		}
	}
	out.Tools = maps.Clone(p.Tools)
	return out
}

// EffectiveStrictDestructive reports whether strict_destructive classification
// applies to serverName, preferring [policy.servers.<name>].strict_destructive
// when explicitly set and falling back to global [policy].strict_destructive.
func (p PolicyConfig) EffectiveStrictDestructive(serverName string) bool {
	if sp, ok := p.Servers[serverName]; ok && sp.StrictDestructive != nil {
		return *sp.StrictDestructive
	}
	return p.StrictDestructive
}

// EffectiveSamplingAction resolves the effective sampling policy action for
// serverName, preferring [policy.servers.<name>].sampling, then
// [policy].default_sampling, and falling back to DefaultPolicySampling.
func (p PolicyConfig) EffectiveSamplingAction(serverName string) string {
	if sp, ok := p.Servers[serverName]; ok && sp.Sampling != "" {
		return sp.Sampling
	}
	if p.DefaultSampling != "" {
		return p.DefaultSampling
	}
	return DefaultPolicySampling
}

// Normalized returns a deep-copied PolicyConfig with defaults populated for
// omitted actions, byte budgets, and result cache TTL. Negative byte budgets
// are preserved so validation still rejects them.
func (p PolicyConfig) Normalized() PolicyConfig {
	out := p.Clone()
	if out.DefaultWrite == "" {
		out.DefaultWrite = DefaultPolicyWrite
	}
	if out.DefaultDestructive == "" {
		out.DefaultDestructive = DefaultPolicyDestructive
	}
	if out.DefaultSampling == "" {
		out.DefaultSampling = DefaultPolicySampling
	}
	if out.MaxOutputBytes == 0 {
		out.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if out.MaxErrorBytes == 0 {
		out.MaxErrorBytes = DefaultMaxErrorBytes
	}
	if out.ResultCacheTTL == "" {
		out.ResultCacheTTL = DefaultResultCacheTTL
	}
	return out
}

// ResultCacheTTLDuration returns the parsed ResultCacheTTL duration, falling
// back to DefaultResultCacheTTLDuration when empty, malformed, or non-positive.
func (p PolicyConfig) ResultCacheTTLDuration() time.Duration {
	if p.ResultCacheTTL == "" {
		return DefaultResultCacheTTLDuration
	}
	d, err := time.ParseDuration(p.ResultCacheTTL)
	if err != nil || d <= 0 {
		return DefaultResultCacheTTLDuration
	}
	return d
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
	switch transport {
	case TransportStdio:
		if err := validateStdioServer(srv); err != nil {
			return err
		}
	case TransportHTTP:
		if err := validateHTTPServer(srv); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unsupported transport %q (must be %q or %q)",
			ErrInvalidServer, transport, TransportStdio, TransportHTTP)
	}

	if err := validateNonBlankList("profiles", srv.Profiles); err != nil {
		return err
	}
	if err := validateNonBlankList("tags", srv.Tags); err != nil {
		return err
	}
	return validateReadOnlyOverrides(srv.ReadOnlyOverrides)
}

func validateStdioServer(srv ServerConfig) error {
	if strings.TrimSpace(srv.Command) == "" {
		return fmt.Errorf("%w: stdio server requires a non-empty command", ErrInvalidServer)
	}
	if srv.URL != "" {
		return fmt.Errorf("%w: stdio server must not set url", ErrInvalidServer)
	}
	if srv.Auth != "" {
		return fmt.Errorf("%w: stdio server must not set auth", ErrInvalidServer)
	}
	if srv.AuthEnv != "" {
		return fmt.Errorf("%w: stdio server must not set auth_env", ErrInvalidServer)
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
	return nil
}

func validateHTTPServer(srv ServerConfig) error {
	if srv.Command != "" {
		return fmt.Errorf("%w: http server must not set command", ErrInvalidServer)
	}
	if len(srv.Args) > 0 {
		return fmt.Errorf("%w: http server must not set args", ErrInvalidServer)
	}
	if len(srv.Env) > 0 {
		return fmt.Errorf("%w: http server must not set env", ErrInvalidServer)
	}
	if err := validateHTTPURL(srv.URL); err != nil {
		return err
	}

	scope := srv.Scope
	if scope == "" {
		scope = ScopeShared
	}
	if scope != ScopeSession && scope != ScopeShared {
		return fmt.Errorf("%w: unsupported scope %q (must be %q or %q)", ErrInvalidServer, scope, ScopeSession, ScopeShared)
	}

	return validateHTTPAuth(srv.Auth, srv.AuthEnv)
}

func validateHTTPURL(rawURL string) error {
	if err := netutil.ValidateHTTPURL(rawURL); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidServer, err)
	}
	return nil
}

const redactedInvalidURL = "[redacted-invalid-url]"

// RedactURL returns rawURL with userinfo, query parameters (including bare '?'),
// and fragments stripped while preserving scheme, host, port, and path.
// Empty strings return "". Unparseable, opaque, hostless, or non-HTTP(S) URLs
// return "[redacted-invalid-url]".
func RedactURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Opaque != "" || u.Host == "" {
		// Return a fixed sentinel so malformed, opaque, or schemeless
		// credential-bearing inputs never echo into output.
		return redactedInvalidURL
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return redactedInvalidURL
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func validateHTTPAuth(authMode, authEnv string) error {
	if authMode == "" {
		authMode = AuthNone
	}
	switch authMode {
	case AuthNone, AuthOAuth:
		if authEnv != "" {
			return fmt.Errorf("%w: auth %q must not set auth_env", ErrInvalidServer, authMode)
		}
		return nil
	case AuthBearer:
		if authEnv == "" {
			return fmt.Errorf("%w: auth %q requires auth_env", ErrInvalidServer, AuthBearer)
		}
		if err := netutil.ValidateEnvVarName("auth_env", authEnv); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidServer, err)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported auth %q (must be %q, %q, or %q)",
			ErrInvalidServer, authMode, AuthNone, AuthBearer, AuthOAuth)
	}
}

func validateReadOnlyOverrides(overrides []ReadOnlyOverride) error {
	seen := make(map[string]struct{}, len(overrides))
	for _, ov := range overrides {
		if ov.Tool == "" {
			return fmt.Errorf("%w: read_only_overrides tool name is required", ErrInvalidServer)
		}
		if hasWhitespace(ov.Tool) {
			return fmt.Errorf("%w: read_only_overrides tool %q must not contain whitespace", ErrInvalidServer, ov.Tool)
		}
		if strings.Contains(ov.Tool, "__") {
			return fmt.Errorf("%w: read_only_overrides tool %q must not contain \"__\"", ErrInvalidServer, ov.Tool)
		}
		if !sha256HexPattern.MatchString(ov.DefinitionHash) {
			return fmt.Errorf("%w: read_only_overrides tool %q definition_hash must be 64 hex characters", ErrInvalidServer, ov.Tool)
		}
		if _, dup := seen[ov.Tool]; dup {
			return fmt.Errorf("%w: duplicate read_only_overrides entry for tool %q", ErrInvalidServer, ov.Tool)
		}
		seen[ov.Tool] = struct{}{}
	}
	return nil
}

func validateEnvNames(env []string) error {
	if err := netutil.ValidateEnvVarNames("env", env); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidServer, err)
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
	out.ReadOnlyOverrides = slices.Clone(s.ReadOnlyOverrides)
	return out
}

// Normalized returns a deep-copied ServerConfig with defaults populated for
// transport, scope, auth (for HTTP), and max_inflight, and read_only_overrides
// hashes lowercased. Negative max_inflight is preserved so validation still rejects it.
func (s ServerConfig) Normalized() ServerConfig {
	out := s.clone()
	if out.Transport == "" {
		out.Transport = TransportStdio
	}
	if out.Scope == "" {
		switch out.Transport {
		case TransportStdio:
			out.Scope = ScopeSession
		case TransportHTTP:
			out.Scope = ScopeShared
		}
	}
	if out.Transport == TransportHTTP && out.Auth == "" {
		out.Auth = AuthNone
	}
	if out.MaxInflight == 0 {
		out.MaxInflight = DefaultMaxInflight
	}
	for i := range out.ReadOnlyOverrides {
		out.ReadOnlyOverrides[i].DefinitionHash = strings.ToLower(out.ReadOnlyOverrides[i].DefinitionHash)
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

// Validate checks daemon settings, policy settings, and all configured servers in deterministic name order.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("%w: config is nil", ErrInvalidConfig)
	}
	if err := ValidateDaemon(c.Daemon); err != nil {
		return err
	}
	if err := ValidatePolicy(c.Policy); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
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
	return slices.Sorted(maps.Keys(c.Servers))
}

// Clone returns a deep copy of the configuration.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	out := &Config{
		Daemon:  c.Daemon,
		Policy:  c.Policy.Clone(),
		Servers: make(map[string]ServerConfig, len(c.Servers)),
	}
	for name, srv := range c.Servers {
		out.Servers[name] = srv.clone()
	}
	return out
}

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
