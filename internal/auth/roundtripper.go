package auth

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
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

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		if resp.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyDrainBytes))
			_ = resp.Body.Close()
		}
		return nil, NewAuthRequiredError(
			rt.server,
			rt.endpoint,
			"set environment variable "+rt.envVar,
			"upstream server returned HTTP 401 Unauthorized",
		)
	case http.StatusForbidden:
		insufficient := isInsufficientScope(resp.Header)
		if resp.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyDrainBytes))
			_ = resp.Body.Close()
		}
		if insufficient {
			return nil, NewAuthRequiredError(
				rt.server,
				rt.endpoint,
				"set environment variable "+rt.envVar,
				"upstream server returned HTTP 403 insufficient_scope",
			)
		}
		return nil, fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, rt.server)
	default:
		return resp, nil
	}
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
		if resp.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyDrainBytes))
			_ = resp.Body.Close()
		}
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
