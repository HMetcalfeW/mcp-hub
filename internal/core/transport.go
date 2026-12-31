package core

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// newTransport carries one server's requests. The token is added above a guard
// that keeps it on the server's origin, redirects included.
func newTransport(s Server, base http.RoundTripper) *tokenTransport {
	return &tokenTransport{
		tokens: auth.NewTokenLayer(s.Spec.URL, s.Tokens),
		next:   auth.NewOriginRoundTripper(s.Spec.Name, s.Spec.URL, base),
	}
}

type tokenTransport struct {
	tokens auth.TokenLayer // the zero value adds nothing
	next   http.RoundTripper
	posts  atomic.Uint64 // sent so far

	// What became of the newest POST, for Status to say of a connection at rest that
	// it is signed out or cannot be reached. Why a connect or a list failed is
	// taken from its own requests. What go-sdk posts beside the requests does not
	// count: the notice that one was cancelled, the ask for the event stream, and
	// the reply to a request of the server's, such as a ping.
	mu       sync.Mutex
	newest   uint64 // of those that said something; an answer to an earlier one comes too late to count
	gone     string // why it did not get to the server; see goneBy
	status   int
	unsigned bool // the last answer asked for a sign-in
}

// unreached is goneBy of the newest POST.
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

func (t *tokenTransport) record(post uint64, resp *http.Response, err error) {
	// Before the lock: errors.Is and As run the methods of the program's errors,
	// which may ask for the status.
	signIn := auth.NeedsSignIn(err)
	gone := goneBy(err)
	t.mu.Lock()
	defer t.mu.Unlock()
	if post < t.newest {
		return
	}
	if err == nil || signIn || gone != "" { // one given up says nothing
		t.newest = post
	}
	t.gone, t.status = gone, 0
	switch {
	case err == nil:
		t.status, t.unsigned = resp.StatusCode, auth.RefusedToken(resp)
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
		return t.send(req, nil)
	}
	// The context of a call also carries what is not the call: the notice that it
	// was cancelled, and a new read of the list.
	method := netutil.MessageMethod(req)
	var a *Attempt
	if method == "tools/call" {
		a, _ = req.Context().Value(attemptKey{}).(*Attempt)
	}
	post := t.posts.Add(1)
	resp, err := t.send(req, a)
	switch method {
	case "", netutil.CancelledNotice, "subscriptions/listen": // "" is a reply to the server
	default:
		t.record(post, resp, err)
	}
	return resp, err
}

// send sends req with the server's token. What it meets is recorded in a, which
// may be nil.
func (t *tokenTransport) send(req *http.Request, a *Attempt) (*http.Response, error) {
	return t.tokens.Over(recorded{a, t.next}).RoundTrip(req)
}

// recorded records in an Attempt each time its request is sent.
type recorded struct {
	a    *Attempt // may be nil
	next http.RoundTripper
}

func (r recorded) RoundTrip(req *http.Request) (*http.Response, error) {
	r.a.sending()
	resp, err := r.next.RoundTrip(req)
	r.a.answered(req, resp, err)
	return resp, err
}
