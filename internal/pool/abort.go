package pool

import (
	"context"
	"io"
	"net/http"
)

// abortRoundTripper cuts a server's requests, and the reading of their answers,
// when abort ends. go-sdk sends some with a context of its own, which the end of
// a session would otherwise wait for. Once the pool's closing has ended a
// connect, only the end of a session the server had already opened is sent.
type abortRoundTripper struct {
	base       http.RoundTripper
	abort      context.Context
	closing    context.Context
	connecting func() bool
}

func newAbortRoundTripper(base http.RoundTripper, observer *httpStatusObserver, opts resolvedOptions) http.RoundTripper {
	return &abortRoundTripper{base: base, abort: opts.abort, closing: opts.closing, connecting: observer.isConnecting}
}

func (rt *abortRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	abandoned := req.Method != http.MethodDelete && rt.connecting() && rt.closing.Err() != nil
	if abandoned {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrPoolClosed
	}
	ctx, cancel := context.WithCancel(req.Context())
	stop := context.AfterFunc(rt.abort, cancel)
	release := func() {
		stop()
		cancel()
	}
	resp, err := rt.base.RoundTrip(req.WithContext(ctx))
	if err != nil || resp == nil || resp.Body == nil {
		release()
		return resp, err
	}
	resp.Body = &releasingBody{ReadCloser: resp.Body, release: release}
	return resp, nil
}

type releasingBody struct {
	io.ReadCloser
	release func()
}

func (b *releasingBody) Close() error {
	defer b.release()
	return b.ReadCloser.Close()
}
