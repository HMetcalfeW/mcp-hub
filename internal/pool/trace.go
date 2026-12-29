package pool

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// Trace is what the HTTP POSTs made with one context met, the notice that a
// request was cancelled left out.
type Trace struct {
	mu     sync.Mutex
	posted bool
	status int
	err    error
}

type traceKey struct{}

// WithTrace returns a context whose requests are recorded in the Trace.
func WithTrace(ctx context.Context) (context.Context, *Trace) {
	t := &Trace{}
	return context.WithValue(ctx, traceKey{}, t), t
}

// CopyTrace returns ctx with the Trace of from, for a request made on another
// context than its caller's.
func CopyTrace(ctx, from context.Context) context.Context {
	if t, ok := from.Value(traceKey{}).(*Trace); ok {
		return context.WithValue(ctx, traceKey{}, t)
	}
	return ctx
}

// MarkSent records that the server already has what ctx goes on with.
func MarkSent(ctx context.Context) {
	if t, ok := ctx.Value(traceKey{}).(*Trace); ok {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.posted = true
	}
}

// Result says whether a request may have reached the server, and of the last one
// the status of its answer, or the failure where it got none.
func (t *Trace) Result() (posted bool, status int, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.posted, t.status, t.err
}

// record takes what a request met. ended says its context was over before it left.
func (t *Trace) record(resp *http.Response, err error, ended bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		// One that never left changes nothing: what the last answer said of the
		// call stands, and its status says nothing of err.
		t.posted = !ended && !failure.Unsent(err) || failure.Sent(t.posted, t.status, true)
		t.err, t.status = err, 0
		return
	}
	// An answer replaces what an earlier request met.
	t.posted, t.err, t.status = true, nil, resp.StatusCode
}

// tracedError keeps with a failed connect or tool list read what its own requests
// met. Callers share both, so a caller's Trace need not have them, and a
// connection's other requests are not among them.
type tracedError struct {
	error
	trace *Trace
}

func (e tracedError) Unwrap() error { return e.error }

// TraceOf returns the Trace of the connect or tool list read that err comes of,
// else t.
func TraceOf(err error, t *Trace) *Trace {
	var failed tracedError
	if errors.As(err, &failed) {
		return failed.trace
	}
	return t
}

type traceRoundTripper struct{ base http.RoundTripper }

func (rt traceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	ended := req.Context().Err() != nil
	resp, err := rt.base.RoundTrip(req)
	t, ok := req.Context().Value(traceKey{}).(*Trace)
	if ok && req.Method == http.MethodPost && netutil.MessageMethod(req) != netutil.CancelledNotice {
		t.record(resp, err, ended)
	}
	return resp, err
}
