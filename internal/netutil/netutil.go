// Package netutil provides secret-safe HTTP URL and environment-variable-name
// validation plus bounded HTTP response body draining shared across config,
// auth, and pool without creating cross-package dependencies.
package netutil

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"strings"
	"unicode"
)

// DefaultMaxDrainBytes caps HTTP response body draining (64 KiB) so oversized
// upstream error bodies cannot exhaust memory or stall keep-alive reuse.
const DefaultMaxDrainBytes int64 = 64 << 10

// ValidateHTTPURL validates an upstream MCP HTTP(S) endpoint URL.
// It rejects empty URLs, whitespace, malformed URLs, embedded credentials,
// fragments, missing hosts, non-http(s) schemes, and plaintext http:// hosts
// that are not loopback. Returned errors never echo raw credentials or URLs.
func ValidateHTTPURL(rawURL string) error {
	if strings.TrimSpace(rawURL) == "" {
		return errors.New("http url is required")
	}
	if strings.IndexFunc(rawURL, unicode.IsSpace) >= 0 {
		return errors.New("http url must not contain whitespace")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			// Unwrap *url.Error so malformed credential-bearing URLs never echo rawURL.
			return fmt.Errorf("invalid http url: %w", urlErr.Err)
		}
		return errors.New("invalid http url")
	}
	if u.User != nil {
		// Omit rawURL so embedded credentials never reach logs or error output.
		return errors.New("http url must not contain embedded credentials")
	}
	if u.Fragment != "" || strings.Contains(rawURL, "#") {
		return errors.New("http url must not contain a fragment")
	}
	host := u.Hostname()
	if host == "" {
		return errors.New("http url requires a host")
	}

	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if !IsLoopbackHost(host) {
			return fmt.Errorf("http url requires https or loopback http host, got %q", host)
		}
		return nil
	default:
		return fmt.Errorf("unsupported http url scheme %q (must be https, or http for loopback)", u.Scheme)
	}
}

// IsLoopbackHost reports whether host is "localhost" (case-insensitive) or a
// valid IPv4/IPv6 loopback address (127.0.0.0/8, ::1).
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

// ValidateEnvVarName validates a single POSIX environment variable identifier
// (matching ^[A-Za-z_][A-Za-z0-9_]*$). If name contains '=', the value after
// '=' is never echoed in the returned error.
func ValidateEnvVarName(field, name string) error {
	if key, _, hasEq := strings.Cut(name, "="); hasEq {
		// Omit the value after '=' so accidental plaintext secrets never reach logs or errors.
		return fmt.Errorf("%s for %q must be a variable name only (no '=')", field, key)
	}
	if !isValidEnvName(name) {
		return fmt.Errorf("invalid %s variable name %q", field, name)
	}
	return nil
}

// ValidateEnvVarNames validates a list of environment variable names using
// ValidateEnvVarName and rejects duplicates.
func ValidateEnvVarNames(field string, names []string) error {
	seen := make(map[string]struct{}, len(names))
	for _, entry := range names {
		if err := ValidateEnvVarName(field, entry); err != nil {
			return err
		}
		if _, dup := seen[entry]; dup {
			return fmt.Errorf("duplicate %s variable %q", field, entry)
		}
		seen[entry] = struct{}{}
	}
	return nil
}

// DrainAndClose reads at most maxBytes from body into io.Discard and closes
// body. If maxBytes <= 0, DefaultMaxDrainBytes is used. A nil body is a no-op.
func DrainAndClose(body io.ReadCloser, maxBytes int64) {
	if body == nil {
		return
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDrainBytes
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxBytes))
	_ = body.Close()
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
