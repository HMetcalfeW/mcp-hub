package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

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
	return &originRoundTripper{server: server, origin: parseEndpoint(endpoint), base: base}
}

// parseEndpoint is the address of a server. Nothing is on the origin of one that
// cannot be read.
func parseEndpoint(endpoint string) *url.URL {
	u, err := url.Parse(endpoint)
	if err != nil {
		return &url.URL{}
	}
	return u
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
