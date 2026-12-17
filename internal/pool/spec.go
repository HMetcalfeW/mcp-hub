// Package pool manages stdio MCP upstream processes across session and shared scopes.
package pool

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	// ScopeSession binds an upstream process to a single client session and working directory.
	ScopeSession = "session"
	// ScopeShared reuses a single upstream process across client sessions without env forwarding.
	ScopeShared = "shared"
	// DefaultMaxInflight is the default concurrent CallTool limit per upstream.
	DefaultMaxInflight = 8
	// LegacyProtocolVersion is used when retrying a stdio server that fails SEP-2575 discovery.
	LegacyProtocolVersion = "2025-11-25"

	// StateRunning indicates an active, healthy upstream process.
	StateRunning = "running"
	// StateStopped indicates an upstream process that has been closed.
	StateStopped = "stopped"
	// StateError indicates an upstream process that exited unexpectedly or failed.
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
)

// UpstreamSpec describes how to spawn and manage a stdio MCP upstream process.
// It is intentionally self-contained with zero dependency on internal/config.
type UpstreamSpec struct {
	Name        string
	Command     string
	Args        []string
	Scope       string   // "session" (default) or "shared"
	Env         []string // Allowed env var names; MUST be empty when Scope == "shared"
	MaxInflight int      // <= 0 defaults to DefaultMaxInflight (8)
}

// Normalized returns a copy of s with default scope and max-inflight values applied
// and slice fields cloned so callers cannot mutate pool state.
func (s UpstreamSpec) Normalized() UpstreamSpec {
	out := s
	if out.Scope == "" {
		out.Scope = ScopeSession
	}
	if out.MaxInflight <= 0 {
		out.MaxInflight = DefaultMaxInflight
	}
	out.Args = slices.Clone(s.Args)
	out.Env = slices.Clone(s.Env)
	return out
}

// Validate checks that s has a valid name, command, scope, and environment allowlist.
func (s UpstreamSpec) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidSpec)
	}
	if strings.TrimSpace(s.Command) == "" {
		return fmt.Errorf("%w: command is required", ErrInvalidSpec)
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

	seen := make(map[string]struct{}, len(s.Env))
	for _, entry := range s.Env {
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
		a.Command == b.Command &&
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
