// Package auth implements OAuth 2.1 token persistence, non-interactive daemon
// authorization handlers, Bearer/OAuth HTTP RoundTrippers, and interactive
// loopback login/logout flows for mcp-hub.
package auth

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/oauthex"
)

var (
	// ErrAuthRequired indicates missing, expired, revoked, or insufficient authentication.
	ErrAuthRequired = errors.New("authentication required")
	// ErrForbidden indicates the upstream rejected the request with HTTP 403 without an insufficient_scope challenge.
	ErrForbidden = errors.New("access forbidden")
	// ErrTokenNotFound indicates no stored OAuth token exists for the requested server.
	ErrTokenNotFound = errors.New("token not found")
	// ErrInvalidStore indicates the token store path, record, or persisted JSON payload is invalid.
	ErrInvalidStore = errors.New("invalid token store")
)

// AuthRequiredError describes an actionable authentication failure for a specific upstream server.
//
//nolint:revive // AuthRequiredError matches the ErrAuthRequired sentinel name in package auth.
type AuthRequiredError struct {
	Server   string
	Endpoint string
	Hint     string
	Reason   string
}

// NewAuthRequiredError constructs a typed authentication-required error with an actionable hint.
func NewAuthRequiredError(server, endpoint, hint, reason string) *AuthRequiredError {
	return &AuthRequiredError{
		Server:   server,
		Endpoint: endpoint,
		Hint:     hint,
		Reason:   reason,
	}
}

// Error formats an actionable authentication message without exposing secrets.
func (e *AuthRequiredError) Error() string {
	if e == nil {
		return ErrAuthRequired.Error()
	}

	var b strings.Builder
	b.WriteString(ErrAuthRequired.Error())
	if e.Server != "" {
		fmt.Fprintf(&b, " for server %q", e.Server)
	}
	if e.Reason != "" {
		b.WriteString(": ")
		b.WriteString(e.Reason)
	}
	if e.Hint != "" {
		b.WriteString("; ")
		b.WriteString(e.Hint)
	}
	return b.String()
}

// Unwrap returns ErrAuthRequired only.
// It intentionally never wraps *oauth2.RetrieveError so go-sdk's setMCPHeaders
// does not swallow invalid_grant and issue a wasted unauthenticated POST.
func (e *AuthRequiredError) Unwrap() error {
	return ErrAuthRequired
}

func loginHint(server string) string {
	if strings.TrimSpace(server) == "" {
		return "run `hub login <server>`"
	}
	return "run `hub login " + server + "`"
}

func isInsufficientScope(header http.Header) bool {
	if header == nil {
		return false
	}
	challenges, err := oauthex.ParseWWWAuthenticate(header.Values("WWW-Authenticate"))
	if err != nil {
		return false
	}
	for _, c := range challenges {
		if strings.EqualFold(c.Scheme, "bearer") && strings.EqualFold(c.Params["error"], "insufficient_scope") {
			return true
		}
	}
	return false
}

const maxErrorBodyDrainBytes = 64 << 10

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxErrorBodyDrainBytes))
	_ = body.Close()
}

// SameEndpoint reports whether two endpoint URLs refer to the same normalized
// MCP endpoint (case-insensitive scheme/host, default ports stripped, trailing
// path slashes ignored).
func SameEndpoint(a, b string) bool {
	return normalizeEndpoint(a) == normalizeEndpoint(b)
}

func normalizeEndpoint(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return strings.TrimRight(trimmed, "/")
	}

	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}

	hostPort := host
	switch {
	case port != "":
		hostPort = net.JoinHostPort(host, port)
	case strings.Contains(host, ":"):
		hostPort = "[" + host + "]"
	}

	path := strings.TrimRight(u.Path, "/")
	out := scheme + "://" + hostPort + path
	if u.RawQuery != "" {
		out += "?" + u.RawQuery
	}
	return out
}
