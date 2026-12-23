package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// BearerRoundTripperOptions configures an HTTP RoundTripper that injects a
// Bearer token resolved from an environment variable.
type BearerRoundTripperOptions struct {
	Server    string
	Endpoint  string
	EnvVar    string
	EnvLookup func(string) (string, bool) // default os.LookupEnv
	Base      http.RoundTripper           // default http.DefaultTransport
}

type bearerRoundTripper struct {
	server    string
	endpoint  string
	envVar    string
	envLookup func(string) (string, bool)
	base      http.RoundTripper
}

// NewBearerRoundTripper returns an http.RoundTripper that injects Bearer auth
// without mutating caller requests and translates 401/403 into typed auth errors.
func NewBearerRoundTripper(opts BearerRoundTripperOptions) http.RoundTripper {
	envLookup := opts.EnvLookup
	if envLookup == nil {
		envLookup = os.LookupEnv
	}
	base := opts.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return &bearerRoundTripper{
		server:    opts.Server,
		endpoint:  opts.Endpoint,
		envVar:    strings.TrimSpace(opts.EnvVar),
		envLookup: envLookup,
		base:      base,
	}
}

func (rt *bearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.envVar == "" {
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			"configure auth_env for bearer authentication",
			"bearer auth_env is not configured",
		)
	}

	token, ok := rt.envLookup(rt.envVar)
	token = strings.TrimSpace(token)
	if !ok || token == "" {
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			"set environment variable "+rt.envVar,
			"environment variable "+rt.envVar+" is not set",
		)
	}

	cloned := req.Clone(req.Context())
	cloned.Header.Set("Authorization", "Bearer "+token)

	resp, err := rt.base.RoundTrip(cloned)
	if err != nil {
		return nil, err
	}

	if authErr := ClassifyAuthResponse(rt.server, rt.endpoint, "set environment variable "+rt.envVar, resp); authErr != nil {
		netutil.DrainAndClose(resp.Body, 0)
		return nil, authErr
	}
	return resp, nil
}

// OAuthRoundTripperOptions configures an HTTP RoundTripper backed by an
// OAuthHandler (used by legacy SSEClientTransport, which lacks OAuthHandler).
type OAuthRoundTripperOptions struct {
	Server   string
	Endpoint string
	Handler  mcpauth.OAuthHandler
	Base     http.RoundTripper // default http.DefaultTransport
}

type oauthRoundTripper struct {
	server   string
	endpoint string
	handler  mcpauth.OAuthHandler
	base     http.RoundTripper
}

// NewOAuthRoundTripper returns an http.RoundTripper that injects OAuth tokens
// from Handler without mutating caller requests and delegates 401/403 to Handler.Authorize.
func NewOAuthRoundTripper(opts OAuthRoundTripperOptions) http.RoundTripper {
	base := opts.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return &oauthRoundTripper{
		server:   opts.Server,
		endpoint: opts.Endpoint,
		handler:  opts.Handler,
		base:     base,
	}
}

func (rt *oauthRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.handler == nil {
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			loginHint(rt.server),
			"OAuth handler is not configured",
		)
	}

	ts, err := rt.handler.TokenSource(req.Context())
	if err != nil {
		return nil, err
	}
	if ts == nil {
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			loginHint(rt.server),
			"no stored OAuth token",
		)
	}

	tok, err := ts.Token()
	if err != nil {
		return nil, err
	}
	if tok == nil || tok.AccessToken == "" {
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			loginHint(rt.server),
			"empty OAuth access token",
		)
	}

	cloned := req.Clone(req.Context())
	cloned.Header.Set("Authorization", "Bearer "+tok.AccessToken)

	resp, err := rt.base.RoundTrip(cloned)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		authErr := rt.handler.Authorize(req.Context(), cloned, resp)
		// Guard against custom OAuthHandler implementations that return without
		// draining/closing resp.Body.
		netutil.DrainAndClose(resp.Body, 0)
		if authErr != nil {
			return nil, authErr
		}
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			loginHint(rt.server),
			"upstream server rejected OAuth credentials",
		)
	}

	return resp, nil
}

// ErrOffOrigin is in an error about a request that left the server's origin.
var ErrOffOrigin = errors.New("request outside the server's origin")

type originRoundTripper struct {
	server string
	origin *url.URL
	base   http.RoundTripper
}

// NewOriginRoundTripper keeps a token on the scheme, host and port of endpoint.
// A redirect to another origin is refused. Any other request elsewhere, which is
// an address the server named, goes without the Authorization header. Put it
// below whatever adds the token.
func NewOriginRoundTripper(server, endpoint string, base http.RoundTripper) http.RoundTripper {
	origin, err := url.Parse(endpoint)
	if err != nil {
		origin = &url.URL{} // nothing is on this origin
	}
	return &originRoundTripper{server: server, origin: origin, base: base}
}

func (rt *originRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if from := rt.redirectedFrom(req); from != nil && !sameOrigin(from, req.URL) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, fmt.Errorf("%w: server %q: redirect to %s refused", ErrOffOrigin, rt.server, originOf(req.URL))
	}
	if sameOrigin(rt.origin, req.URL) {
		return rt.base.RoundTrip(req)
	}
	bare := req.Clone(req.Context())
	bare.Header.Del("Authorization")
	resp, err := rt.base.RoundTrip(bare)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		return resp, nil
	}
	netutil.DrainAndClose(resp.Body, 0)
	return nil, fmt.Errorf("%w: server %q named the message address %s, which was sent no token and answered HTTP %d",
		ErrOffOrigin, rt.server, originOf(req.URL), resp.StatusCode)
}

// redirectedFrom is the address whose redirect made req, or nil.
func (rt *originRoundTripper) redirectedFrom(req *http.Request) *url.URL {
	switch {
	case req.Response == nil:
		return nil
	case req.Response.Request == nil:
		return rt.origin
	}
	return req.Response.Request.URL
}

// originOf leaves out the path, the query and any userinfo.
func originOf(u *url.URL) string {
	return u.Scheme + "://" + u.Host
}

func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) &&
		lowerASCII(a.Hostname()) == lowerASCII(b.Hostname()) &&
		effectivePort(a) == effectivePort(b)
}

// lowerASCII leaves other letters alone. Unicode case folding equates some of
// them with ASCII letters, while DNS takes them for another name.
func lowerASCII(s string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	return "80"
}
