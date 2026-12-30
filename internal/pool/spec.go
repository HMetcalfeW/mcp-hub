// Package pool manages stdio and HTTP/SSE MCP upstreams across session and shared scopes.
package pool

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/failure"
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
	// AuthOAuth authenticates an HTTP upstream using OAuth 2.1 tokens.
	AuthOAuth = "oauth"

	// ScopeSession binds an upstream process to a single client session and working directory.
	ScopeSession = "session"
	// ScopeShared reuses a single upstream process across client sessions without env forwarding.
	ScopeShared = "shared"
	// DefaultMaxInflight is the default concurrent CallTool limit per upstream.
	DefaultMaxInflight = 8
	// DefaultResponseBytes is the limit of an UpstreamSpec that sets no ResponseBytes.
	DefaultResponseBytes = 64 << 20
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
	// ErrListChanged is returned when a tool may have changed while the caller
	// waited for a list or for its call's turn. Such a call was not sent.
	ErrListChanged = errors.New("upstream tool list changed")
	// ErrSessionReset is returned when a stateful upstream HTTP session expires (HTTP 404).
	ErrSessionReset = errors.New("upstream HTTP session expired")
	// ErrResponseTooLarge is returned when a server's answer passes UpstreamSpec.ResponseBytes.
	ErrResponseTooLarge = failure.ErrTooLarge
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

	// RoundTripper carries this server's requests (http only). It is used as it
	// is and never closed. It must be comparable, so pass a pointer. Nil is a
	// clone of the pool's transport.
	RoundTripper http.RoundTripper
	// ResponseBytes limits one HTTP response, or one event of an event stream
	// (http only). <= 0 is DefaultResponseBytes.
	ResponseBytes int64
	// Label is how error texts name the server, where Name is a key that a user
	// does not know (http only). Empty is Name.
	Label string
}

// label is the server's name in error texts.
func (s UpstreamSpec) label() string { return cmp.Or(s.Label, s.Name) }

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
	if out.ResponseBytes <= 0 {
		out.ResponseBytes = DefaultResponseBytes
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
	if s.RoundTripper != nil && !reflect.ValueOf(s.RoundTripper).Comparable() {
		return fmt.Errorf("%w: round tripper %T is not comparable; pass a pointer", ErrInvalidSpec, s.RoundTripper)
	}
	return validateHTTPAuth(s.Auth, s.AuthEnv)
}

func validateHTTPURL(rawURL string) error {
	if err := netutil.ValidateHTTPURL(rawURL); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSpec, err)
	}
	return nil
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
		if err := netutil.ValidateEnvVarName("auth_env", authEnv); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidSpec, err)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported auth %q", ErrInvalidSpec, authMode)
	}
}

func validateEnvNames(env []string) error {
	if err := netutil.ValidateEnvVarNames("env", env); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSpec, err)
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
		a.ResponseBytes == b.ResponseBytes &&
		sameRoundTripper(a.RoundTripper, b.RoundTripper) &&
		slices.Equal(a.Args, b.Args) &&
		slices.Equal(a.Env, b.Env)
}

// sameRoundTripper is a == b, without the panic for types that cannot be compared.
func sameRoundTripper(a, b http.RoundTripper) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return reflect.ValueOf(a).Comparable() && a == b
}
