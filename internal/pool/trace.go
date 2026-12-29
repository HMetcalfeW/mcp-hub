package pool

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/HMetcalfeW/mcp-hub/internal/core"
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

// Result says whether a request may have reached the server, the status of the
// last answer if it was not a success, and the last failure to get an answer.
func (t *Trace) Result() (posted bool, status int, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.posted, t.status, t.err
}

func (t *Trace) record(resp *http.Response, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		t.err = err
		if !core.Unsent(err) {
			t.posted = true
		}
		return
	}
	// An answer replaces what an earlier request met.
	t.posted, t.err, t.status = true, nil, 0
	if resp.StatusCode >= http.StatusMultipleChoices {
		t.status = resp.StatusCode
	}
}

// connectError keeps with a failed connect what its requests met: a connection
// that callers share is made on the pool's context, so no caller's Trace has it.
type connectError struct {
	error
	trace *Trace
}

func (e connectError) Unwrap() error { return e.error }

// ConnectTrace returns the Trace of the connect that err comes of, else t.
func ConnectTrace(err error, t *Trace) *Trace {
	var failed connectError
	if errors.As(err, &failed) {
		return failed.trace
	}
	return t
}

type traceRoundTripper struct{ base http.RoundTripper }

func (rt traceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	t, ok := req.Context().Value(traceKey{}).(*Trace)
	if ok && req.Method == http.MethodPost && netutil.MessageMethod(req) != netutil.CancelledNotice {
		t.record(resp, err)
	}
	return resp, err
}
