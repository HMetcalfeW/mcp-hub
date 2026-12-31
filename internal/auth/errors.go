// Package auth implements OAuth 2.1 token persistence, the sources of a server's
// token and the HTTP layer that adds it, and interactive loopback login/logout
// flows for mcp-hub.
package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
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
	// ErrUnavailable indicates a token endpoint that could not be reached or read.
	ErrUnavailable = errors.New("authorization server unavailable")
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

// IsInsufficientScope reports whether header contains a Bearer
// WWW-Authenticate challenge with error="insufficient_scope".
func IsInsufficientScope(header http.Header) bool {
	return hasBearerError(header, "insufficient_scope")
}

func hasBearerError(header http.Header, code string) bool {
	if header == nil {
		return false
	}
	challenges, err := oauthex.ParseWWWAuthenticate(header.Values("WWW-Authenticate"))
	if err != nil {
		return false
	}
	for _, c := range challenges {
		if strings.EqualFold(c.Scheme, "bearer") && strings.EqualFold(c.Params["error"], code) {
			return true
		}
	}
	return false
}

// ClassifyAuthResponse maps HTTP 401 and 403 responses to *AuthRequiredError
// (for 401 Unauthorized or 403 insufficient_scope) or ErrForbidden (for plain
// 403 Forbidden). Returns nil for all other status codes or a nil response.
// Does not drain or close resp.Body.
func ClassifyAuthResponse(server, endpoint, hint string, resp *http.Response) error {
	if resp == nil {
		return nil
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return NewAuthRequiredError(
			server,
			endpoint,
			hint,
			"upstream server returned HTTP 401 Unauthorized",
		)
	case http.StatusForbidden:
		if IsInsufficientScope(resp.Header) {
			return NewAuthRequiredError(
				server,
				endpoint,
				hint,
				"upstream server requires additional OAuth scopes (insufficient_scope)",
			)
		}
		if hasBearerError(resp.Header, "invalid_token") && hint != "" {
			return fmt.Errorf("%w: server %q returned HTTP 403 Forbidden and calls the token invalid; if this goes on, %s",
				ErrForbidden, server, hint)
		}
		return fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, server)
	default:
		return nil
	}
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

const redactedInvalidURL = "[redacted-invalid-url]"

// redactEndpointURL strips userinfo, query parameters (including bare '?'), and
// fragments from raw while preserving scheme, host, port, and path.
// Non-HTTP(S), opaque, hostless, or unparseable URLs return "[redacted-invalid-url]".
func redactEndpointURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Opaque != "" || u.Host == "" {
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

// originURL is redactEndpointURL without the path, which can hold a secret too.
func originURL(raw string) string {
	redacted := redactEndpointURL(raw)
	u, err := url.Parse(redacted)
	if err != nil || u.Host == "" {
		return redacted
	}
	return originOf(u)
}

// redactErrorURLs cuts the request addresses in err, and any other mention of
// the endpoints, down to scheme, host and port. errors.Is and errors.As see
// through the result.
func redactErrorURLs(err error, endpoints ...string) error {
	if err == nil {
		return nil
	}
	msg := netutil.QuoteText(err.Error())
	for _, ep := range endpoints {
		msg = netutil.CutAddress(msg, ep)
	}
	msg = mismatch.ReplaceAllStringFunc(msg, func(found string) string {
		parts := mismatch.FindStringSubmatch(found)
		if parts[2] != parts[3] {
			return found
		}
		return "metadata " + parts[1] + " " + parts[2] + " differs from the expected one after the host"
	})
	return netutil.Reword(err, msg)
}

// mismatch is go-sdk naming two issuers, or two resources, that differ. Cut to
// their hosts, they can read the same.
var mismatch = regexp.MustCompile(`(?:got )?metadata (issuer|resource) ("[^"]*")(?: does not match issuer URL|, want) ("[^"]*")`)

// quotedAddress is an address in a reason go-sdk gives for not using a
// document. netutil.QuoteText cuts those of requests and of parse errors.
var quotedAddress = regexp.MustCompile(`((?:URL|resource|want) )"((?:[^"\\]|\\.)*)"`)

// contentTypeRest is what follows the media type in a document's Content-Type.
var contentTypeRest = regexp.MustCompile(`(bad content type "[^";]*)(?:[^"\\]|\\.)*"`)

// metadataReason is err, from reading resource metadata, without what in it can
// hold the server's key: each address it quotes is cut to its origin, and what
// the JSON decoder says is left out, as it quotes the start of what it could
// not read. It is cut before it stands in front of another error, because
// QuoteText can cut past the end of an address it cannot parse.
func metadataReason(err error) error {
	var syntax *json.SyntaxError
	var mistyped *json.UnmarshalTypeError
	if errors.As(err, &syntax) || errors.As(err, &mistyped) {
		return errors.New("it is not the JSON expected")
	}
	reason := contentTypeRest.ReplaceAllString(netutil.QuoteText(err.Error()), `$1"`)
	return netutil.Reword(err, quotedAddress.ReplaceAllStringFunc(reason, func(found string) string {
		parts := quotedAddress.FindStringSubmatch(found)
		return parts[1] + strconv.Quote(originURL(parts[2]))
	}))
}

// opaqueError answers errors.Is for its cause and hands out nothing else of it,
// whose text may quote a secret.
type opaqueError struct {
	msg   string
	cause error
}

func (e *opaqueError) Error() string        { return e.msg }
func (e *opaqueError) Is(target error) bool { return errors.Is(e.cause, target) }

// minScrubbedSecret keeps a short stand-in value from blanking ordinary words.
const minScrubbedSecret = 6

// scrubSecrets blanks the secrets of creds, as they are or form-encoded.
func scrubSecrets(text string, creds ...Credential) string {
	for _, c := range creds {
		for _, secret := range []string{c.RefreshToken, c.AccessToken, c.ClientSecret} {
			if len(secret) >= minScrubbedSecret {
				text = strings.ReplaceAll(text, secret, "[redacted]")
				text = strings.ReplaceAll(text, url.QueryEscape(secret), "[redacted]")
			}
		}
	}
	return text
}
