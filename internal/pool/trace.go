package pool

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
)

// Trace is what the HTTP POSTs made with one context met.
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

// Result says whether a request may have reached the server, the last status
// that was not a success, and the last failure to get an answer.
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
		var (
			op   *net.OpError
			cert *tls.CertificateVerificationError
		)
		// Neither a failed dial nor a refused certificate lets the request leave.
		if unsent := errors.As(err, &op) && op.Op == "dial" || errors.As(err, &cert); !unsent {
			t.posted = true
		}
		return
	}
	t.posted = true
	if resp.StatusCode >= http.StatusMultipleChoices {
		t.status = resp.StatusCode
	}
}

type traceRoundTripper struct{ base http.RoundTripper }

func (rt traceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if t, ok := req.Context().Value(traceKey{}).(*Trace); ok && req.Method == http.MethodPost {
		t.record(resp, err)
	}
	return resp, err
}
