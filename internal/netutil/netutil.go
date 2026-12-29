// Package netutil provides secret-safe HTTP URL, loopback address/header, and
// environment-variable-name validation, bounded HTTP response body draining and
// the method of an outgoing message, shared across config, auth, daemon, pool,
// and hub without creating cross-package dependencies.
package netutil

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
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
// zone-free IPv4/IPv6 loopback address (127.0.0.0/8, ::1).
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Zone() == "" && addr.IsLoopback()
}

// ValidateLoopbackListenAddr validates a host:port TCP bind address, strictly
// requiring a non-empty loopback host (127.0.0.0/8, ::1, or localhost; no zone)
// and numeric port in [0, 65535].
func ValidateLoopbackListenAddr(addr string) (host, port string, err error) {
	if strings.TrimSpace(addr) == "" {
		return "", "", errors.New("listen address is required")
	}
	if strings.IndexFunc(addr, unicode.IsSpace) >= 0 {
		return "", "", errors.New("listen address must not contain whitespace")
	}
	host, port, err = net.SplitHostPort(addr)
	if err != nil {
		return "", "", fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if host == "" {
		return "", "", fmt.Errorf("listen address %q requires an explicit loopback host", addr)
	}
	if strings.HasPrefix(addr, "[") {
		if !isLoopbackIPv6(host) {
			return "", "", fmt.Errorf("listen address host %q must be a zone-free IPv6 loopback address", host)
		}
	} else if !IsLoopbackHost(host) {
		return "", "", fmt.Errorf("listen address host %q is not a loopback address", host)
	}
	if portErr := validateNumericPort(port, true); portErr != nil {
		return "", "", fmt.Errorf("invalid listen address %q: %w", addr, portErr)
	}
	return host, port, nil
}

// ValidateLoopbackHostHeader validates an HTTP Host header value (host or
// host:port, with IPv6 brackets when applicable) and requires a loopback host.
func ValidateLoopbackHostHeader(hostHeader string) error {
	if strings.TrimSpace(hostHeader) == "" {
		return errors.New("host header is required")
	}
	if strings.IndexFunc(hostHeader, unicode.IsSpace) >= 0 {
		return errors.New("host header must not contain whitespace")
	}

	host, port, hasPort, bracketed, err := splitHostHeader(hostHeader)
	if err != nil {
		return fmt.Errorf("invalid host header %q: %w", hostHeader, err)
	}
	if host == "" {
		return fmt.Errorf("host header %q requires a loopback host", hostHeader)
	}
	if bracketed {
		if !isLoopbackIPv6(host) {
			return fmt.Errorf("host header %q is not a loopback address", hostHeader)
		}
	} else if !IsLoopbackHost(host) {
		return fmt.Errorf("host header %q is not a loopback address", hostHeader)
	}
	if hasPort {
		if err := validateNumericPort(port, false); err != nil {
			return fmt.Errorf("invalid host header %q: %w", hostHeader, err)
		}
	}
	return nil
}

// ValidateLoopbackOriginHeader validates an HTTP Origin header value, requiring
// an http(s) origin with a loopback host and no userinfo, path, query, or fragment.
func ValidateLoopbackOriginHeader(origin string) error {
	if strings.TrimSpace(origin) == "" {
		return errors.New("origin header is required")
	}
	if strings.IndexFunc(origin, unicode.IsSpace) >= 0 {
		return errors.New("origin header must not contain whitespace")
	}
	if strings.EqualFold(origin, "null") {
		return errors.New(`origin header "null" is not allowed`)
	}
	u, err := url.Parse(origin)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			// Unwrap *url.Error so malformed credential-bearing origins never echo raw values.
			return fmt.Errorf("invalid origin header: %w", urlErr.Err)
		}
		return errors.New("invalid origin header")
	}
	if u.User != nil {
		// Omit origin so embedded credentials never reach logs or error output.
		return errors.New("origin header must not contain embedded credentials")
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
	default:
		return fmt.Errorf("origin header requires http or https scheme, got %q", u.Scheme)
	}
	if u.Opaque != "" {
		return errors.New("origin header must not be opaque")
	}
	if u.Path != "" {
		return errors.New("origin header must not contain a path")
	}
	if u.RawQuery != "" || strings.Contains(origin, "?") {
		return errors.New("origin header must not contain a query")
	}
	if u.Fragment != "" || strings.Contains(origin, "#") {
		return errors.New("origin header must not contain a fragment")
	}
	if err := ValidateLoopbackHostHeader(u.Host); err != nil {
		return fmt.Errorf("invalid origin header host: %w", err)
	}
	return nil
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

func isLoopbackIPv6(host string) bool {
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Is6() && addr.Zone() == "" && addr.IsLoopback()
}

func splitHostHeader(hostHeader string) (host, port string, hasPort, bracketed bool, err error) {
	if strings.HasPrefix(hostHeader, "[") {
		if strings.HasSuffix(hostHeader, "]") {
			return hostHeader[1 : len(hostHeader)-1], "", false, true, nil
		}
		host, port, err = net.SplitHostPort(hostHeader)
		return host, port, true, true, err
	}
	if strings.Contains(hostHeader, ":") {
		host, port, err = net.SplitHostPort(hostHeader)
		return host, port, true, false, err
	}
	return hostHeader, "", false, false, nil
}

func validateNumericPort(port string, allowZero bool) error {
	if port == "" {
		return errors.New("port is required")
	}
	for i := range len(port) {
		if port[i] < '0' || port[i] > '9' {
			return fmt.Errorf("invalid port %q (must be numeric)", port)
		}
	}
	minPort := 1
	if allowZero {
		minPort = 0
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < minPort || p > 65535 {
		return fmt.Errorf("port %q out of range (%d..65535)", port, minPort)
	}
	return nil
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

// CancelledNotice is the method of the notice that a request was cancelled.
// go-sdk posts it on that request's context, at any moment, so what it meets is
// not to be taken for what the request met.
const CancelledNotice = "notifications/cancelled"

// MessageMethod is the method of the JSON-RPC message req carries, or "" when it
// carries none. It reads a copy of the body, and leaves req's own to be sent.
func MessageMethod(req *http.Request) string {
	if req.GetBody == nil {
		return ""
	}
	body, err := req.GetBody()
	if err != nil {
		return ""
	}
	defer func() { _ = body.Close() }()
	// Key by key, to stop at the method: go-sdk writes params, which can be large,
	// after it.
	dec := json.NewDecoder(body)
	if start, _ := dec.Token(); start != json.Delim('{') {
		return ""
	}
	for dec.More() {
		key, _ := dec.Token()
		if key == "method" {
			var method string
			_ = dec.Decode(&method)
			return method
		}
		if dec.Decode(new(json.RawMessage)) != nil {
			return ""
		}
	}
	return ""
}
