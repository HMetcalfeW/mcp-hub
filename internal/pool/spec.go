// Package pool manages stdio and HTTP/SSE MCP upstreams across session and shared scopes.
package pool

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"unicode"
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
	// AuthOAuth authenticates an HTTP upstream using OAuth 2.1 tokens.
	AuthOAuth = "oauth"

	// ScopeSession binds an upstream process to a single client session and working directory.
	ScopeSession = "session"
	// ScopeShared reuses a single upstream process across client sessions without env forwarding.
	ScopeShared = "shared"
	// DefaultMaxInflight is the default concurrent CallTool limit per upstream.
	DefaultMaxInflight = 8
	// LegacyProtocolVersion is used when retrying a stdio server that fails SEP-2575 discovery
	// or connecting to a legacy HTTP+SSE server.
	LegacyProtocolVersion = "2025-11-25"

	// StateRunning indicates an active, healthy upstream.
	StateRunning = "running"
	// StateStopped indicates an upstream that has been closed.
	StateStopped = "stopped"
	// StateError indicates an upstream that exited unexpectedly or failed.
	StateError = "error"
)

var (
	// ErrPoolClosed is returned when acquiring an upstream from a closed pool.
	ErrPoolClosed = errors.New("pool closed")
	// ErrInvalidSpec is returned when an UpstreamSpec or acquire argument fails validation.
	ErrInvalidSpec = errors.New("invalid upstream spec")
	// ErrSharedEnvForbidden is returned when a shared-scope spec requests forwarded env vars.
	ErrSharedEnvForbidden = errors.New("shared scope forbids forwarded env vars")
	// ErrUpstreamClosed is returned when invoking a method on a closed or exited upstream.
	ErrUpstreamClosed = errors.New("upstream closed")
	// ErrSessionReset is returned when a stateful upstream HTTP session expires (HTTP 404).
	ErrSessionReset = errors.New("upstream HTTP session expired")
)

// UpstreamSpec describes how to connect to and manage a stdio or HTTP/SSE MCP upstream.
// It is intentionally self-contained with zero dependency on internal/config.
type UpstreamSpec struct {
	Name        string
	Transport   string // "stdio" (default) or "http"
	Command     string
	Args        []string
	URL         string
	Auth        string   // "", "none", "bearer", "oauth" (http only)
	AuthEnv     string   // env var name only when Auth == "bearer"
	Scope       string   // "session" (default stdio) or "shared" (default http)
	Env         []string // allowed env var names (stdio + session only)
	MaxInflight int      // <= 0 defaults to DefaultMaxInflight (8)
}

// Normalized returns a copy of s with default transport, scope, auth (for HTTP),
// and max-inflight values applied and slice fields cloned so callers cannot mutate pool state.
func (s UpstreamSpec) Normalized() UpstreamSpec {
	out := s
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
	if out.MaxInflight <= 0 {
		out.MaxInflight = DefaultMaxInflight
	}
	out.Args = slices.Clone(s.Args)
	out.Env = slices.Clone(s.Env)
	return out
}

// Validate checks that s has a valid name, transport, transport-specific fields,
// scope, and auth/environment configuration.
func (s UpstreamSpec) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidSpec)
	}

	transport := s.Transport
	if transport == "" {
		transport = TransportStdio
	}
	switch transport {
	case TransportStdio:
		return validateStdioSpec(s)
	case TransportHTTP:
		return validateHTTPSpec(s)
	default:
		return fmt.Errorf("%w: unsupported transport %q", ErrInvalidSpec, s.Transport)
	}
}

func validateStdioSpec(s UpstreamSpec) error {
	if strings.TrimSpace(s.Command) == "" {
		return fmt.Errorf("%w: command is required", ErrInvalidSpec)
	}
	if s.URL != "" {
		return fmt.Errorf("%w: stdio upstream must not set url", ErrInvalidSpec)
	}
	if s.Auth != "" {
		return fmt.Errorf("%w: stdio upstream must not set auth", ErrInvalidSpec)
	}
	if s.AuthEnv != "" {
		return fmt.Errorf("%w: stdio upstream must not set auth_env", ErrInvalidSpec)
	}

	scope := s.Scope
	if scope == "" {
		scope = ScopeSession
	}
	if scope != ScopeSession && scope != ScopeShared {
		return fmt.Errorf("%w: unsupported scope %q", ErrInvalidSpec, s.Scope)
	}
	if scope == ScopeShared && len(s.Env) > 0 {
		return fmt.Errorf("%w: server %q", ErrSharedEnvForbidden, s.Name)
	}
	return validateEnvNames(s.Env)
}

func validateHTTPSpec(s UpstreamSpec) error {
	if s.Command != "" {
		return fmt.Errorf("%w: http upstream must not set command", ErrInvalidSpec)
	}
	if len(s.Args) > 0 {
		return fmt.Errorf("%w: http upstream must not set args", ErrInvalidSpec)
	}
	if len(s.Env) > 0 {
		return fmt.Errorf("%w: http upstream must not set env", ErrInvalidSpec)
	}
	if err := validateHTTPURL(s.URL); err != nil {
		return err
	}

	scope := s.Scope
	if scope == "" {
		scope = ScopeShared
	}
	if scope != ScopeSession && scope != ScopeShared {
		return fmt.Errorf("%w: unsupported scope %q", ErrInvalidSpec, s.Scope)
	}
	return validateHTTPAuth(s.Auth, s.AuthEnv)
}

func validateHTTPURL(rawURL string) error {
	if strings.TrimSpace(rawURL) == "" {
		return fmt.Errorf("%w: url is required for http upstream", ErrInvalidSpec)
	}
	if strings.IndexFunc(rawURL, unicode.IsSpace) >= 0 {
		return fmt.Errorf("%w: http url must not contain whitespace", ErrInvalidSpec)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			// Omit urlErr.URL so malformed credential-bearing URLs never leak secrets.
			return fmt.Errorf("%w: invalid http url: %w", ErrInvalidSpec, urlErr.Err)
		}
		return fmt.Errorf("%w: invalid http url", ErrInvalidSpec)
	}
	if u.User != nil {
		// Omit rawURL so embedded credentials never reach logs or error output.
		return fmt.Errorf("%w: http url must not contain embedded credentials", ErrInvalidSpec)
	}
	if u.Fragment != "" || strings.Contains(rawURL, "#") {
		return fmt.Errorf("%w: http url must not contain a fragment", ErrInvalidSpec)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: http url requires a host", ErrInvalidSpec)
	}

	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if !isLoopbackHost(host) {
			return fmt.Errorf("%w: http url requires https or loopback http host, got %q", ErrInvalidSpec, host)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported http url scheme %q", ErrInvalidSpec, u.Scheme)
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

func validateHTTPAuth(authMode, authEnv string) error {
	if authMode == "" {
		authMode = AuthNone
	}
	switch authMode {
	case AuthNone, AuthOAuth:
		if authEnv != "" {
			return fmt.Errorf("%w: auth %q must not set auth_env", ErrInvalidSpec, authMode)
		}
		return nil
	case AuthBearer:
		if authEnv == "" {
			return fmt.Errorf("%w: auth %q requires auth_env", ErrInvalidSpec, AuthBearer)
		}
		if key, _, hasEq := strings.Cut(authEnv, "="); hasEq {
			// Omit the value after '=' so accidental plaintext secrets never reach logs or errors.
			return fmt.Errorf("%w: auth_env for %q must be a variable name only (no '=')", ErrInvalidSpec, key)
		}
		if !isValidEnvName(authEnv) {
			return fmt.Errorf("%w: invalid auth_env var name %q", ErrInvalidSpec, authEnv)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported auth %q", ErrInvalidSpec, authMode)
	}
}

func validateEnvNames(env []string) error {
	seen := make(map[string]struct{}, len(env))
	for _, entry := range env {
		if key, _, hasEq := strings.Cut(entry, "="); hasEq {
			// Omit the value after '=' so accidental plaintext secrets never reach logs or errors.
			return fmt.Errorf("%w: env entry for %q must be a variable name only (no '=')", ErrInvalidSpec, key)
		}
		if !isValidEnvName(entry) {
			return fmt.Errorf("%w: invalid env var name %q", ErrInvalidSpec, entry)
		}
		if _, dup := seen[entry]; dup {
			return fmt.Errorf("%w: duplicate env var name %q", ErrInvalidSpec, entry)
		}
		seen[entry] = struct{}{}
	}
	return nil
}

// Equal reports whether s and other are equivalent after normalization.
func (s UpstreamSpec) Equal(other UpstreamSpec) bool {
	a := s.Normalized()
	b := other.Normalized()
	return a.Name == b.Name &&
		a.Transport == b.Transport &&
		a.Command == b.Command &&
		a.URL == b.URL &&
		a.Auth == b.Auth &&
		a.AuthEnv == b.AuthEnv &&
		a.Scope == b.Scope &&
		a.MaxInflight == b.MaxInflight &&
		slices.Equal(a.Args, b.Args) &&
		slices.Equal(a.Env, b.Env)
}

func isValidEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isLetter := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}
