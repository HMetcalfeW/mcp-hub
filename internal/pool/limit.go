package pool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// sizeWatch follows one outgoing request, to tell its caller that the answer was
// over the limit. go-sdk loses that error on the way up.
type sizeWatch struct {
	exceeded atomic.Bool
	cancel   context.CancelFunc
}

type sizeWatchKey struct{}

// explainErrors makes a request whose answer passed the limit fail with
// ErrResponseTooLarge, and cuts the address in a refusal. A legacy SSE
// connection answers everything on one stream, so there the limit ends every
// request that is waiting.
func explainErrors(client *mcp.Client, spec UpstreamSpec, observer *httpStatusObserver, legacy bool) {
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if spec.ResponseBytes <= 0 {
				res, err := next(ctx, method, req)
				if err != nil {
					err = quoteOrigin(err)
				}
				return res, err
			}
			watched, cancel := context.WithCancel(ctx)
			defer cancel()
			watch := &sizeWatch{cancel: cancel}
			res, err := next(context.WithValue(watched, sizeWatchKey{}, watch), method, req)
			switch {
			case err == nil:
				return res, nil
			case ctx.Err() != nil: // the caller gave up
			case watch.exceeded.Load() && errors.Is(err, context.Canceled):
				// Our own cancel.
				err = fmt.Errorf("%s: %w", method, ErrResponseTooLarge)
			case watch.exceeded.Load() || (legacy && observer.tooLarge.Load()):
				err = fmt.Errorf("%s: %w: %w", method, ErrResponseTooLarge, err)
			}
			return res, quoteOrigin(err)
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
	// streamOver is set when the stream that no request is waiting on passed
	// the limit. go-sdk would open it again, and be sent the same again.
	streamOver atomic.Bool
}

func (rt *limitedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	watch, _ := req.Context().Value(sizeWatchKey{}).(*sizeWatch)
	eventsAsked := req.Method == http.MethodGet && req.Header.Get("Accept") == "text/event-stream"
	if eventsAsked && watch == nil && rt.streamOver.Load() {
		return silentStream(req), nil
	}
	resp, err := rt.base.RoundTrip(req)
	if err != nil || resp.Body == nil {
		return resp, err
	}
	// Only a successful answer is read as events. The others are read whole,
	// whatever type they claim. A legacy SSE stream is read as events whatever
	// type it claims.
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	events := resp.StatusCode >= 200 && resp.StatusCode < 300 &&
		(mediaType == "text/event-stream" || eventsAsked)
	resp.Body = &limitedBody{
		ReadCloser: resp.Body,
		limit:      rt.limit,
		events:     events,
		lineEmpty:  true,
		exceeded: func() {
			rt.observer.tooLarge.Store(true)
			if watch == nil {
				if eventsAsked {
					rt.streamOver.Store(true)
					rt.observer.streamOver.Store(true)
					rt.observer.logger.Warn("closed a stream that passed the response limit",
						"func", "pool.limitedRoundTripper.RoundTrip",
						"server", rt.observer.server,
						"limit", rt.limit,
					)
				}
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

// silentStream answers for a stream that stays closed: nothing is sent and
// nothing arrives until the connection closes. An error here would end the
// whole connection.
func silentStream(req *http.Request) *http.Response {
	reader, writer := io.Pipe()
	stop := context.AfterFunc(req.Context(), func() { _ = writer.Close() })
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       &silentBody{PipeReader: reader, stop: stop},
		Request:    req,
	}
}

type silentBody struct {
	*io.PipeReader
	stop func() bool
}

func (b *silentBody) Close() error {
	b.stop()
	return b.PipeReader.Close()
}

// refusedURL is the address http.Client puts around a refusal, ours or go-sdk's
// of a redirect. It is matched as text because go-sdk drops the error chain of a
// stream it could not open.
var refusedURL = regexp.MustCompile(`( "[a-zA-Z]+://)(?:[^/"?#@]*@)?([^/"?#\\]*)(?:[^"\\]|\\.)*(": (?:redirect not followed|` +
	regexp.QuoteMeta(auth.ErrOffOrigin.Error()) + `))`)

// quoteOrigin cuts the address of a refusal down to scheme, host and port.
func quoteOrigin(err error) error {
	msg := refusedURL.ReplaceAllString(err.Error(), "$1$2$3")
	if msg == err.Error() {
		return err
	}
	return &rewordedError{msg: msg, err: err}
}

type rewordedError struct {
	msg string
	err error
}

func (e *rewordedError) Error() string { return e.msg }
func (e *rewordedError) Unwrap() error { return e.err }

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
