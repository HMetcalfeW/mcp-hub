package core

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// newTransport carries one server's requests. The token is added above a guard
// that keeps it on the server's origin, redirects included.
func newTransport(s Server, base http.RoundTripper) *tokenTransport {
	return &tokenTransport{tokens: s.Tokens, next: auth.NewOriginRoundTripper(s.Spec.Name, s.Spec.URL, base)}
}

type tokenTransport struct {
	tokens TokenSource // nil adds nothing
	next   http.RoundTripper

	// What became of the last POST, for Status to say of a connection at rest that
	// it is signed out or cannot be reached. Why a connect or a list failed is
	// taken from its own requests. The notice that a request was cancelled does not
	// count.
	mu       sync.Mutex
	gone     string // why it did not get to the server; see goneBy
	status   int
	unsigned bool // the last answer asked for a sign-in
}

// unreached is goneBy of the last POST.
func (t *tokenTransport) unreached() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.gone
}

// goneBy is why a POST that failed with err did not get to the server, and empty
// when err is nil or does not say the server is gone.
func goneBy(err error) string {
	if err == nil || errors.Is(err, context.Canceled) {
		return ""
	}
	switch cause, _ := failure.CauseOf(nil, err, 0); cause {
	case "dns", "unreachable", "tls":
		return cause
	}
	return ""
}

func (t *tokenTransport) signedOut() (bool, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.unsigned, t.status
}

func (t *tokenTransport) record(resp *http.Response, err error) {
	// Before the lock: errors.Is and As run the methods of the program's errors,
	// which may ask for the status.
	signIn := needsSignIn(err)
	gone := goneBy(err)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.gone, t.status = gone, 0
	switch {
	case err == nil:
		t.status, t.unsigned = resp.StatusCode, refused(resp)
	case signIn:
		t.unsigned = true
	}
}

// Attempt is what happened to one tool call's request: to its tools/call
// message alone, each time it was posted.
type Attempt struct {
	mu      sync.Mutex
	posted  bool  // the request may have reached the server
	err     error // of the round trip
	status  int   // of the answer to it
	scope   bool  // the status is a 403 for insufficient_scope
	session bool  // the request named a session
}

type attemptKey struct{}

// WithAttempt returns a context whose tools/call request is recorded in the
// attempt.
func WithAttempt(ctx context.Context) (context.Context, *Attempt) {
	a := &Attempt{}
	return context.WithValue(ctx, attemptKey{}, a), a
}

func (a *Attempt) sending() {
	if a != nil {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.posted, a.status, a.scope = true, 0, false
	}
}

func (a *Attempt) answered(req *http.Request, resp *http.Response, err error) {
	if a == nil {
		return
	}
	unsent := failure.Unsent(err) // before the lock, as in record
	a.mu.Lock()
	defer a.mu.Unlock()
	a.err = err
	switch {
	case err == nil:
		a.status = resp.StatusCode
		a.scope = resp.StatusCode == http.StatusForbidden && auth.IsInsufficientScope(resp.Header)
		a.session = req.Header.Get("Mcp-Session-Id") != ""
	case unsent:
		a.posted = false
	}
}

// AttemptState is what an Attempt recorded, at one moment.
type AttemptState struct {
	Posted  bool  // the request may have reached the server
	Status  int   // of the answer to it
	Scope   bool  // the status is a 403 for insufficient_scope
	Session bool  // the request named a session
	Wire    error // of the round trip
}

// State is a copy of what was recorded, to be read without the lock: reading
// Wire runs the methods of the program's errors.
func (a *Attempt) State() AttemptState {
	a.mu.Lock()
	defer a.mu.Unlock()
	return AttemptState{Posted: a.posted, Status: a.status, Scope: a.scope, Session: a.session, Wire: a.err}
}

// SessionLost says that the server no longer had the session the request named.
func (a *Attempt) SessionLost() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.status == http.StatusNotFound && a.session
}

func (t *tokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost {
		return t.authorized(req, nil)
	}
	// The context of a call also carries what is not the call: the notice that it
	// was cancelled, and a new read of the list.
	method := netutil.MessageMethod(req)
	var a *Attempt
	if method == "tools/call" {
		a, _ = req.Context().Value(attemptKey{}).(*Attempt)
	}
	resp, err := t.authorized(req, a)
	if method != netutil.CancelledNotice {
		t.record(resp, err)
	}
	return resp, err
}

// authorized sends req with a token, and once more with a new one if the server
// refuses the first. What req meets is recorded in a, which may be nil.
func (t *tokenTransport) authorized(req *http.Request, a *Attempt) (*http.Response, error) {
	token, err := t.token(req.Context())
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	resp, err := t.send(req, a, token)
	if err != nil || t.tokens == nil || !refused(resp) {
		return resp, err
	}

	// The server did not run a request whose token it refused.
	r := Rejection{Status: resp.StatusCode, Challenge: resp.Header.Values("WWW-Authenticate")}
	next, err := t.renewed(req.Context(), token, r)
	if err != nil && !needsSignIn(err) {
		netutil.DrainAndClose(resp.Body, 0)
		return nil, err
	}
	if err != nil || next == token || (req.Body != nil && req.GetBody == nil) {
		return resp, nil
	}
	again := req.Clone(req.Context())
	if req.GetBody != nil {
		if again.Body, err = req.GetBody(); err != nil {
			return resp, nil
		}
	}
	netutil.DrainAndClose(resp.Body, 0)
	return t.send(again, a, next)
}

func refused(resp *http.Response) bool {
	return resp.StatusCode == http.StatusUnauthorized ||
		(resp.StatusCode == http.StatusForbidden && auth.IsInsufficientScope(resp.Header))
}

func (t *tokenTransport) send(req *http.Request, a *Attempt, token string) (*http.Response, error) {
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
	a.sending()
	resp, err := t.next.RoundTrip(req)
	a.answered(req, resp, err)
	return resp, err
}

func (t *tokenTransport) token(ctx context.Context) (string, error) {
	if t.tokens == nil {
		return "", nil
	}
	token, err := t.tokens.Token(ctx)
	if err != nil {
		return "", noToken(ctx, err)
	}
	return token, nil
}

// renewed is the token to try after the server refused one.
func (t *tokenTransport) renewed(ctx context.Context, old string, r Rejection) (string, error) {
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

// needsSignIn says that err is a token that only a sign-in brings.
func needsSignIn(err error) bool {
	var e *TokenError
	return errors.As(err, &e) && !errors.Is(err, ErrLater)
}

// TokenError is a token that could not be had. Its text leaves out the source's
// own, which may quote what it should not.
type TokenError struct{ cause error }

// Error says only that there was no token.
func (e *TokenError) Error() string { return "no access token" }

// Unwrap says whether signing in or waiting will help.
func (e *TokenError) Unwrap() []error {
	if errors.Is(e.cause, ErrLater) {
		return []error{e.cause}
	}
	return []error{auth.ErrAuthRequired, e.cause}
}
