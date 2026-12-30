package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// TokenSource supplies one server's access token. It is safe for concurrent use
// and does not panic.
type TokenSource interface {
	// Token is called for every request. An error means sign-in is required,
	// unless it is ErrLater or ctx has ended.
	Token(ctx context.Context) (string, error)
	// Rejected reports that the server refused token. When it returns nil and
	// the next Token differs, the request is sent once more.
	Rejected(ctx context.Context, token string, r Rejection) error
}

// Rejection is what the server said when it refused a token.
type Rejection struct {
	Status    int      // 401, or 403 with insufficient_scope
	Challenge []string // the WWW-Authenticate values
}

// ErrLater is in the error of a TokenSource that cannot give a token now, where
// signing in would not help.
var ErrLater = errors.New("no access token can be had now")

// TokenError is a token that could not be had. Its text leaves out the source's
// own, which may quote what it should not.
type TokenError struct{ cause error }

// Error says only that there was no token, unless this package made the cause and
// its text is safe to show.
func (e *TokenError) Error() string {
	if own, ok := e.cause.(*AuthRequiredError); ok { //nolint:errorlint // one that only wraps it may say anything
		return own.Error()
	}
	return "no access token"
}

// Unwrap says whether signing in or waiting will help.
func (e *TokenError) Unwrap() []error {
	if errors.Is(e.cause, ErrLater) {
		return []error{e.cause}
	}
	return []error{ErrAuthRequired, e.cause}
}

// NeedsSignIn says that err is a token that only a sign-in brings.
func NeedsSignIn(err error) bool {
	var e *TokenError
	return errors.As(err, &e) && !errors.Is(err, ErrLater)
}

// RefusedToken says that resp refuses the token it was asked with.
func RefusedToken(resp *http.Response) bool {
	return resp.StatusCode == http.StatusUnauthorized ||
		(resp.StatusCode == http.StatusForbidden && IsInsufficientScope(resp.Header))
}

// TokenLayer adds one server's token to the requests for its origin. The zero
// value adds nothing.
type TokenLayer struct {
	origin *url.URL
	tokens TokenSource
}

// NewTokenLayer is the layer for the server at endpoint. A nil source adds
// nothing.
func NewTokenLayer(endpoint string, tokens TokenSource) TokenLayer {
	return TokenLayer{origin: parseEndpoint(endpoint), tokens: tokens}
}

// Over sends with next, and once more with a new token if the server refuses the
// first. Put NewOriginRoundTripper in next: it refuses a redirect elsewhere.
func (l TokenLayer) Over(next http.RoundTripper) http.RoundTripper {
	return tokenRoundTripper{TokenLayer: l, next: next}
}

type tokenRoundTripper struct {
	TokenLayer
	next http.RoundTripper
}

func (t tokenRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.tokens == nil {
		return t.send(req, "")
	}
	token, err := t.token(req.Context())
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	// Another origin gets no token, and what it refuses says nothing of one. The
	// source is asked all the same: a call to a signed-out server is not sent.
	if !sameOrigin(t.origin, req.URL) {
		return t.send(req, "")
	}
	resp, err := t.send(req, token)
	if err != nil || !RefusedToken(resp) {
		return resp, err
	}

	// The server did not run a request whose token it refused.
	r := Rejection{Status: resp.StatusCode, Challenge: resp.Header.Values("WWW-Authenticate")}
	renewed, err := t.renewed(req.Context(), token, r)
	if err != nil && !NeedsSignIn(err) {
		netutil.DrainAndClose(resp.Body, 0)
		return nil, err
	}
	if err != nil || renewed == token || (req.Body != nil && req.GetBody == nil) {
		return resp, nil
	}
	again := req.Clone(req.Context())
	if req.GetBody != nil {
		if again.Body, err = req.GetBody(); err != nil {
			return resp, nil
		}
	}
	netutil.DrainAndClose(resp.Body, 0)
	return t.send(again, renewed)
}

func (t tokenRoundTripper) send(req *http.Request, token string) (*http.Response, error) {
	if token != "" {
		req = req.Clone(req.Context())
		req.Header.Set("Authorization", "Bearer "+token)
	}
	// A call that is over does not leave, and the server's last answer stands.
	if err := req.Context().Err(); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	return t.next.RoundTrip(req)
}

func (t tokenRoundTripper) token(ctx context.Context) (string, error) {
	token, err := t.tokens.Token(ctx)
	if err != nil {
		return "", noToken(ctx, err)
	}
	return token, nil
}

// renewed is the token to try after the server refused one.
func (t tokenRoundTripper) renewed(ctx context.Context, old string, r Rejection) (string, error) {
	if err := t.tokens.Rejected(ctx, old, r); err != nil {
		return "", noToken(ctx, err)
	}
	return t.token(ctx)
}

// noToken is a TokenError for err, or why ctx ended: a source that was not
// waited for has not said that it has no token.
func noToken(ctx context.Context, err error) error {
	if over := ctx.Err(); over != nil {
		return over
	}
	// A source that has the deadline on its own socket can be the first to see it.
	if end, ok := ctx.Deadline(); ok && !time.Now().Before(end) {
		return context.DeadlineExceeded
	}
	return &TokenError{err}
}

// EnvTokens is the token in an environment variable, which is read for every
// request.
type EnvTokens struct {
	Server   string
	Endpoint string
	Variable string
	Lookup   func(string) (string, bool) // nil is os.LookupEnv
}

// Token is the variable's value without the spaces around it.
func (e EnvTokens) Token(context.Context) (string, error) {
	name := strings.TrimSpace(e.Variable)
	if name == "" {
		return "", NewAuthRequiredError(e.Server, e.Endpoint,
			"configure auth_env for bearer authentication", "bearer auth_env is not configured")
	}
	lookup := e.Lookup
	if lookup == nil {
		lookup = os.LookupEnv
	}
	value, ok := lookup(name)
	if value = strings.TrimSpace(value); !ok || value == "" {
		return "", NewAuthRequiredError(e.Server, e.Endpoint,
			"set environment variable "+name, "environment variable "+name+" is not set")
	}
	return value, nil
}

// Rejected does nothing: the next Token reads the variable again.
func (EnvTokens) Rejected(context.Context, string, Rejection) error { return nil }
