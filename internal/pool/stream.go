package pool

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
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
	streamRetryBase   = time.Second // the wait after the first failure
	streamRetryMax    = time.Minute // the longest wait of its own, before the spread
	streamServerMax   = time.Hour   // the longest wait a server can ask for
	streamEventLimit  = mcp.DefaultMaxEventSize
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
				observer.warnStreamLost(logger, ReasonListenEnded, slog.LevelWarn)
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

// unheardFresh is how often the lists are read again while the stream stays lost.
var unheardFresh = time.Minute

// RefreshMissed reads the lists again when a change to them may have gone
// unnoticed, by the rule FreshTools follows for tools. It reports whether it did.
// After an error they are as out of date as before, and the next use tries again.
func (u *Upstream) RefreshMissed(ctx context.Context) (bool, error) {
	o := u.httpObserver
	if o == nil || o.noStream.Load() {
		return false, nil
	}
	now := u.listNow()
	u.toolsMu.RLock()
	last := u.allRead
	u.toolsMu.RUnlock()
	if !u.mayBeOld(last, now.at) {
		return false, nil
	}
	if _, err := u.RefreshTools(ctx); err != nil {
		return false, err
	}
	if _, err := u.RefreshResources(ctx); err != nil {
		return false, err
	}
	if _, err := u.RefreshResourceTemplates(ctx); err != nil {
		return false, err
	}
	if _, err := u.RefreshPrompts(ctx); err != nil {
		return false, err
	}
	u.toolsMu.Lock()
	u.allRead = now
	u.toolsMu.Unlock()
	return true, nil
}

// The reasons for a lost stream that are this package's own words. Any other can
// quote the server, its address or a token source.
const (
	ReasonStreamKeepsClosing = "it keeps closing without an event"
	ReasonListenEnded        = "the subscriptions/listen stream ended"
)

// StreamLostFunc is the "func" attribute of the line about a lost stream.
const StreamLostFunc = "pool.httpStatusObserver.warnStreamLost"

// warnStreamLost logs the loss once a session.
func (o *httpStatusObserver) warnStreamLost(logger *slog.Logger, reason string, level slog.Level) {
	if !o.streamWarned.CompareAndSwap(false, true) {
		return
	}
	logger.Log(context.Background(), level,
		"event stream not received: list changes, resource updates, log messages and requests sent outside a call may not arrive",
		"func", StreamLostFunc,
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

type timings struct{ base, max, server, stable, header, open time.Duration }

func streamTimings() timings {
	return timings{streamRetryBase, streamRetryMax, streamServerMax, streamStableAfter, streamHeaderWait, streamOpenWait}
}

// wait grows with each failure in a row and, as in go-sdk, is spread over up to
// twice that, so that clients cut off together do not return together. It is no
// shorter than the server asked.
func (t timings) wait(failures int, asked time.Duration) time.Duration {
	d := t.base
	for i := 1; i < failures && d < t.max; i++ {
		d *= 2
	}
	d = min(d, t.max)
	if d > 0 {
		d += rand.N(d) //nolint:gosec // spreading reconnects needs no secure source
	}
	return max(d, min(asked, t.server))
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
		asking := time.Now()
		resp, status, reason := g.open(attemptCtx, cancel, client, req, lastID, t.header)
		if ctx.Err() != nil {
			cancel()
			return
		}
		if resp != nil {
			opened = true
			// What the server sent before this stream was there is not on it. This
			// is counted before the stream stops reading as lost.
			if attempt > 0 || time.Since(asking) >= t.open {
				g.observer.streamOpened.Add(1)
			}
			// After failures the stream has to prove itself before it counts.
			proven := time.AfterFunc(t.stable, func() { g.observer.streamLost.Store(false) })
			if failures == 0 {
				g.observer.streamLost.Store(false)
			}
			if attempt == 0 {
				first <- status
			}
			start := time.Now()
			progress, tooLarge := g.copyEvents(out, resp.Body, &lastID, &asked)
			proven.Stop()
			_ = resp.Body.Close()
			cancel()
			g.observer.streamLost.Store(true)
			if tooLarge {
				// The server would send it again, and be asked for it for ever.
				g.observer.streamOver.Store(true)
				g.logger.Warn("closed the event stream: an event is over the size limit",
					"func", "pool.standaloneStreamGuard.fill",
					"server", g.observer.server,
					"limit", g.maxEvent,
				)
				<-ctx.Done()
				return
			}
			if progress || time.Since(start) >= t.stable {
				failures = 0
				continue
			}
			failures++
			g.observer.warnStreamLost(g.logger, ReasonStreamKeepsClosing, slog.LevelWarn)
			continue
		}
		cancel()
		if status == http.StatusNotFound && opened && req.Header.Get(mcpSessionIDHeader) != "" {
			g.gone.Store(true)
			return
		}
		g.observer.streamLost.Store(true)
		// Like go-sdk, ask a server that never served a stream once, when its
		// answer says it has none.
		none := !opened && saysNoStream(status)
		if none {
			g.observer.noStream.Store(true)
		}
		level := slog.LevelWarn
		if status == http.StatusMethodNotAllowed && none {
			level = slog.LevelDebug // the protocol's own way to say so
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

// saysNoStream reports an answer that asking again would not change. A success
// that is no event stream is one of them.
func saysNoStream(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return true
	}
	return status >= 200 && status < 300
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
// does not run into the next. It reports whether an event had a new ID, and
// whether one was over the size limit.
func (g *standaloneStreamGuard) copyEvents(
	out io.Writer,
	in io.Reader,
	lastID *string,
	asked *time.Duration,
) (progress, tooLarge bool) {
	var (
		event bytes.Buffer
		line  int // where the current line starts in event
		id    string
	)
	reader := bufio.NewReader(in)
	for {
		part, err := reader.ReadSlice('\n')
		event.Write(part)
		if event.Len() > g.maxEvent {
			return progress, true
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return progress, false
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
			return progress, false
		}
		if id != "" && id != *lastID {
			*lastID, progress = id, true
		}
		event.Reset()
		line, id = 0, ""
	}
}
