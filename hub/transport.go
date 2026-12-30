package hub

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// newTransport carries one server's requests. The token is added above a guard
// that keeps it on the server's origin, redirects included.
func newTransport(s core.Server, base http.RoundTripper) *tokenTransport {
	return &tokenTransport{tokens: s.Tokens, next: auth.NewOriginRoundTripper(s.Spec.Name, s.Spec.URL, base)}
}

type tokenTransport struct {
	tokens core.TokenSource // nil adds nothing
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
	// which may ask the hub for its status.
	var noToken *tokenError
	signIn := errors.As(err, &noToken) && !errors.Is(err, core.ErrLater)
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

// attempt is what happened to one tool call's request: to its tools/call
// message alone, each time it was posted.
type attempt struct {
	mu      sync.Mutex
	posted  bool  // the request may have reached the server
	err     error // of the round trip
	status  int   // of the answer to it
	scope   bool  // the status is a 403 for insufficient_scope
	session bool  // the request named a session
}

type attemptKey struct{}

// withAttempt returns a context whose tools/call request is recorded in the
// attempt.
func withAttempt(ctx context.Context) (context.Context, *attempt) {
	a := &attempt{}
	return context.WithValue(ctx, attemptKey{}, a), a
}

func (a *attempt) sending() {
	if a != nil {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.posted, a.status, a.scope = true, 0, false
	}
}

func (a *attempt) answered(req *http.Request, resp *http.Response, err error) {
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

// result is a copy of what was recorded, to be read without the lock: reading
// wire runs the methods of the program's errors.
func (a *attempt) result() (posted bool, status int, scope, session bool, wire error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.posted, a.status, a.scope, a.session, a.err
}

func (a *attempt) sessionLost() bool {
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
	var a *attempt
	if method == "tools/call" {
		a, _ = req.Context().Value(attemptKey{}).(*attempt)
	}
	resp, err := t.authorized(req, a)
	if method != netutil.CancelledNotice {
		t.record(resp, err)
	}
	return resp, err
}

// authorized sends req with a token, and once more with a new one if the server
// refuses the first. What req meets is recorded in a, which may be nil.
func (t *tokenTransport) authorized(req *http.Request, a *attempt) (*http.Response, error) {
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
	r := core.Rejection{Status: resp.StatusCode, Challenge: resp.Header.Values("WWW-Authenticate")}
	if err := t.tokens.Rejected(req.Context(), token, r); err != nil {
		if errors.Is(err, core.ErrLater) {
			netutil.DrainAndClose(resp.Body, 0)
			return nil, &tokenError{err}
		}
		return resp, nil
	}
	next, err := t.token(req.Context())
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

func (t *tokenTransport) send(req *http.Request, a *attempt, token string) (*http.Response, error) {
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
		return "", &tokenError{err}
	}
	return token, nil
}

// tokenError is a token that could not be had. Its text leaves out the source's
// own, which may quote what it should not.
type tokenError struct{ cause error }

func (e *tokenError) Error() string { return "no access token" }

// Unwrap says whether signing in or waiting will help.
func (e *tokenError) Unwrap() []error {
	if errors.Is(e.cause, core.ErrLater) {
		return []error{e.cause}
	}
	return []error{auth.ErrAuthRequired, e.cause}
}
