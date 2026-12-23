package pool

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// Timings of the standalone stream. Tests shorten them.
var (
	streamRetryBase   = time.Second      // the wait after the first failure
	streamRetryMax    = time.Minute      // the longest wait
	streamStableAfter = 5 * time.Second  // a stream this old did not fail
	streamOpenWait    = 3 * time.Second  // how long Connect waits for the first answer
	streamHeaderWait  = 30 * time.Second // how long one attempt may go unanswered
)

const streamMaxRedirects = 5

// go-sdk opens the standalone event stream with the context of Connect, detached,
// and every other request with the context of the call that makes it. The two
// marks tell them apart: a GET that resumes a call's stream carries requestKey.
type (
	connectionKey struct{}
	requestKey    struct{}
)

// markRequests marks every request's context. It also notices the end of a
// 2026-07-28 listen stream that was to bring list changes, which go-sdk neither
// reports nor opens again.
func markRequests(observer *httpStatusObserver, logger *slog.Logger) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(context.WithValue(ctx, requestKey{}, true), method, req)
			if method == "subscriptions/listen" && ctx.Err() == nil && wantsListChanges(req) {
				observer.streamLost.Store(true)
				observer.warnStreamLost(logger, "the subscriptions/listen stream ended", slog.LevelWarn)
			}
			return res, err
		}
	}
}

func wantsListChanges(req mcp.Request) bool {
	params, ok := req.GetParams().(*mcp.SubscriptionsListenParams)
	if !ok || params == nil || params.Notifications == nil {
		return false
	}
	n := params.Notifications
	return n.ToolsListChanged || n.PromptsListChanged || n.ResourcesListChanged
}

func isStandaloneStream(req *http.Request) bool {
	ctx := req.Context()
	return req.Method == http.MethodGet && ctx.Value(connectionKey{}) != nil && ctx.Value(requestKey{}) == nil
}

// EventStreamLost reports that messages the server sends outside a call, list
// changes among them, are not being received now. Lists held for this upstream
// can be out of date without notice, and what was sent meanwhile is not sent again
// unless the server keeps events.
func (u *Upstream) EventStreamLost() bool {
	o := u.httpObserver
	return o != nil && (o.streamLost.Load() || o.streamOver.Load())
}

// streamBack ends a loss. A change made in the gap was never told, so the gap
// counts as one: the next use of the tool list reads it again.
func (o *httpStatusObserver) streamBack() {
	if o.streamLost.Swap(false) && o.marks != nil {
		o.marks.changed.Add(1)
	}
}

// warnStreamLost logs the loss once a session.
func (o *httpStatusObserver) warnStreamLost(logger *slog.Logger, reason string, level slog.Level) {
	if !o.streamWarned.CompareAndSwap(false, true) {
		return
	}
	logger.Log(context.Background(), level,
		"event stream not received: list changes, resource updates, log messages and requests sent outside a call may not arrive",
		"func", "pool.httpStatusObserver.warnStreamLost",
		"server", o.server,
		"reason", reason,
	)
}

// standaloneStreamGuard keeps the standalone event stream, which the protocol
// makes optional, from ending or delaying the session: go-sdk gives the session up
// when the stream fails or cannot be held open, and waits for its first answer
// while connecting. go-sdk is handed one stream that lasts as long as the session,
// and the guard fills it from as many of the server's as it takes.
type standaloneStreamGuard struct {
	base     http.RoundTripper
	observer *httpStatusObserver
	logger   *slog.Logger
	// token gives the Authorization header of a new attempt, where go-sdk and
	// not the transport adds it. Nil otherwise.
	token    func(context.Context) (string, error)
	maxEvent int
	gone     atomic.Bool // the server no longer knows the session
	count    func(server string) (earlier int)
}

func (g *standaloneStreamGuard) panicked() (earlier int) {
	g.observer.streamLost.Store(true)
	if g.count == nil {
		return 0
	}
	return g.count(g.observer.server)
}

func (g *standaloneStreamGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	// Once the session is gone go-sdk has to see the server's own answer.
	if !isStandaloneStream(req) || g.gone.Load() {
		return g.base.RoundTrip(req)
	}
	ctx, cancel := context.WithCancel(req.Context())
	reader, writer := io.Pipe()
	stop := context.AfterFunc(ctx, func() { _ = writer.Close() })
	first := make(chan int, 1)
	t := streamTimings()
	goSafe(g.logger, g.observer.server, "event stream", g.panicked, func() { g.fill(ctx, req, writer, first, t) })

	select {
	case status := <-first:
		if status == http.StatusMethodNotAllowed {
			cancel()
			return streamResponse(req, status, http.NoBody), nil
		}
	case <-time.After(streamOpenWait):
		g.observer.streamLost.Store(true)
	case <-ctx.Done():
	}
	return streamResponse(req, http.StatusOK, &filledBody{PipeReader: reader, cancel: cancel, stop: stop}), nil
}

func streamResponse(req *http.Request, status int, body io.ReadCloser) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       body,
		Request:    req,
	}
}

type filledBody struct {
	*io.PipeReader
	cancel context.CancelFunc
	stop   func() bool
}

func (b *filledBody) Close() error {
	b.stop()
	b.cancel()
	return b.PipeReader.Close()
}

type timings struct{ base, max, stable, header time.Duration }

func streamTimings() timings {
	return timings{streamRetryBase, streamRetryMax, streamStableAfter, streamHeaderWait}
}

// wait grows with each failure in a row, and is no shorter than the server asked.
func (t timings) wait(failures int, asked time.Duration) time.Duration {
	d := t.base
	for i := 1; i < failures && d < t.max; i++ {
		d *= 2
	}
	return min(max(d, asked), t.max)
}

// fill copies the server's streams into out until the connection closes, the
// server says it has no stream, or it no longer knows the session. The status of
// the first attempt is sent on first.
func (g *standaloneStreamGuard) fill(
	ctx context.Context,
	req *http.Request,
	out *io.PipeWriter,
	first chan<- int,
	t timings,
) {
	defer func() { _ = out.Close() }()
	client := &http.Client{Transport: g.base, CheckRedirect: sameOriginRedirect}
	var (
		lastID   string
		asked    time.Duration
		failures int
		opened   bool
	)
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(t.wait(failures, asked)):
			}
		}
		attemptCtx, cancel := context.WithCancel(ctx)
		resp, status, reason := g.open(attemptCtx, cancel, client, req, lastID, t.header)
		if ctx.Err() != nil {
			cancel()
			return
		}
		if resp != nil {
			opened = true
			// After failures the stream has to prove itself before it counts.
			proven := time.AfterFunc(t.stable, func() { g.observer.streamBack() })
			if failures == 0 {
				g.observer.streamBack()
			}
			if attempt == 0 {
				first <- status
			}
			start := time.Now()
			progress := g.copyEvents(out, resp.Body, &lastID, &asked)
			proven.Stop()
			_ = resp.Body.Close()
			cancel()
			g.observer.streamLost.Store(true)
			if progress || time.Since(start) >= t.stable {
				failures = 0
				continue
			}
			failures++
			g.observer.warnStreamLost(g.logger, "it keeps closing without an event", slog.LevelWarn)
			continue
		}
		cancel()
		if status == http.StatusNotFound && opened && req.Header.Get(mcpSessionIDHeader) != "" {
			g.gone.Store(true)
			return
		}
		g.observer.streamLost.Store(true)
		// A server that answers 405 at first says it has no stream, which is no fault.
		none := status == http.StatusMethodNotAllowed && attempt == 0
		level := slog.LevelWarn
		if none {
			level = slog.LevelDebug
		}
		g.observer.warnStreamLost(g.logger, reason, level)
		if attempt == 0 {
			first <- status
		}
		if none {
			// Ending go-sdk's stream would make it ask again, and count that.
			<-ctx.Done()
			return
		}
		failures++
	}
}

// open makes one attempt. It returns the response when it is an event stream, and
// otherwise the status, zero if there was none, and why.
func (g *standaloneStreamGuard) open(
	ctx context.Context,
	cancel context.CancelFunc,
	client *http.Client,
	original *http.Request,
	lastID string,
	headerWait time.Duration,
) (*http.Response, int, string) {
	req := original.Clone(ctx)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	if g.token != nil {
		req.Header.Del("Authorization")
		token, err := g.token(ctx)
		if err != nil {
			return nil, 0, err.Error()
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}
	unanswered := time.AfterFunc(headerWait, cancel)
	defer unanswered.Stop()
	resp, err := client.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err // the address can hold a secret
		}
		return nil, 0, err.Error()
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && mediaType == "text/event-stream" {
		return resp, resp.StatusCode, ""
	}
	netutil.DrainAndClose(resp.Body, 0)
	return nil, resp.StatusCode, "HTTP " + resp.Status + " " + mediaType
}

func sameOriginRedirect(req *http.Request, via []*http.Request) error {
	from := via[0].URL
	if len(via) >= streamMaxRedirects || req.URL.Scheme != from.Scheme || !strings.EqualFold(req.URL.Host, from.Host) {
		return errors.New("redirect not followed")
	}
	return nil
}

// copyEvents copies whole events from in to out, so that a stream cut inside one
// does not run into the next. It reports whether an event had a new ID.
func (g *standaloneStreamGuard) copyEvents(out io.Writer, in io.Reader, lastID *string, asked *time.Duration) bool {
	var (
		event    bytes.Buffer
		line     int // where the current line starts in event
		id       string
		progress bool
	)
	reader := bufio.NewReader(in)
	for {
		part, err := reader.ReadSlice('\n')
		event.Write(part)
		if event.Len() > g.maxEvent {
			return progress
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return progress
		}
		text := strings.TrimRight(string(event.Bytes()[line:]), "\r\n")
		line = event.Len()
		if text != "" {
			field, value, _ := strings.Cut(text, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "id":
				id = value
			case "retry":
				if ms, err := strconv.Atoi(value); err == nil && ms > 0 {
					*asked = time.Duration(ms) * time.Millisecond
				}
			}
			continue
		}
		if _, err := out.Write(event.Bytes()); err != nil {
			return progress
		}
		if id != "" && id != *lastID {
			*lastID, progress = id, true
		}
		event.Reset()
		line, id = 0, ""
	}
}
