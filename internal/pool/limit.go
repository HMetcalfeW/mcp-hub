package pool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// sizeWatch follows one outgoing request, to tell its caller that the answer was
// over the limit. go-sdk loses that error on the way up.
type sizeWatch struct {
	exceeded atomic.Bool
	cancel   context.CancelFunc
}

type sizeWatchKey struct{}

// limitResponses makes a request whose answer passed the limit fail with
// ErrResponseTooLarge. A legacy SSE connection answers everything on one stream,
// so there the limit ends every request that is waiting.
func limitResponses(client *mcp.Client, spec UpstreamSpec, observer *httpStatusObserver, legacy bool) {
	if spec.ResponseBytes <= 0 {
		return
	}
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			watched, cancel := context.WithCancel(ctx)
			defer cancel()
			watch := &sizeWatch{cancel: cancel}
			res, err := next(context.WithValue(watched, sizeWatchKey{}, watch), method, req)
			switch {
			case err == nil:
			case watch.exceeded.Load() && ctx.Err() == nil && errors.Is(err, context.Canceled):
				// Our own cancel: the caller did not give up.
				err = fmt.Errorf("%s: %w", method, ErrResponseTooLarge)
			case watch.exceeded.Load() || (legacy && observer.tooLarge.Load()):
				err = fmt.Errorf("%s: %w: %w", method, ErrResponseTooLarge, err)
			}
			return res, err
		}
	})
}

// markTooLarge adds ErrResponseTooLarge to a failed connect that hit the limit.
func (o *httpStatusObserver) markTooLarge(err error) error {
	if !o.tooLarge.Load() || errors.Is(err, ErrResponseTooLarge) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrResponseTooLarge, err)
}

// sdkMaxEventSize turns go-sdk's event limit off when the pool has its own, which
// also covers events and may be higher.
func sdkMaxEventSize(spec UpstreamSpec) int {
	if spec.ResponseBytes > 0 {
		return -1
	}
	return 0
}

type limitedRoundTripper struct {
	base     http.RoundTripper
	limit    int64
	observer *httpStatusObserver
}

func (rt *limitedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	// Only a successful answer is read as events. The others are read whole,
	// whatever type they claim. A legacy SSE stream is read as events whatever
	// type it claims.
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	events := resp.StatusCode >= 200 && resp.StatusCode < 300 &&
		(mediaType == "text/event-stream" ||
			(req.Method == http.MethodGet && req.Header.Get("Accept") == "text/event-stream"))
	watch, _ := req.Context().Value(sizeWatchKey{}).(*sizeWatch)
	resp.Body = &limitedBody{
		ReadCloser: resp.Body,
		limit:      rt.limit,
		events:     events,
		lineEmpty:  true,
		exceeded: func() {
			rt.observer.tooLarge.Store(true)
			if watch == nil {
				return
			}
			watch.exceeded.Store(true)
			// Cancelling stops go-sdk from resuming the stream and being sent
			// the same event again.
			if events {
				watch.cancel()
			}
		},
	}
	return resp, nil
}

// limitedBody fails the read that passes limit. With events, the count starts
// again at each blank line, so a long stream of small events is not cut off.
type limitedBody struct {
	io.ReadCloser
	limit     int64
	events    bool
	exceeded  func()
	used      int64
	lineEmpty bool
	err       error
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	n, err := b.ReadCloser.Read(p)
	for i, c := range p[:n] {
		b.used++
		if b.used > b.limit {
			b.err = fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, b.limit)
			b.exceeded()
			return i, b.err
		}
		if !b.events {
			continue
		}
		switch c {
		case '\n':
			if b.lineEmpty {
				b.used = 0
			}
			b.lineEmpty = true
		case '\r':
		default:
			b.lineEmpty = false
		}
	}
	return n, err
}
