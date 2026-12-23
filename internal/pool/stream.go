package pool

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// go-sdk opens the standalone event stream with the context of Connect, detached,
// and every other request with the context of the call that makes it. The two
// marks tell them apart: a GET that resumes a call's stream carries requestKey.
type (
	connectionKey struct{}
	requestKey    struct{}
)

func markRequests(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		return next(context.WithValue(ctx, requestKey{}, true), method, req)
	}
}

// watchListen is EventStreamLost for 2026-07-28, where notices arrive on a
// subscriptions/listen request: go-sdk does not open another when one ends.
func (o *httpStatusObserver) watchListen(logger *slog.Logger) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method != methodSubscriptionsListen || ctx.Err() != nil || !mcp.HasParams(req) {
				return res, err
			}
			params, ok := req.GetParams().(*mcp.SubscriptionsListenParams)
			if ok && params.Notifications != nil && params.Notifications.ToolsListChanged &&
				o.streamLost.CompareAndSwap(false, true) {
				logger.Warn("event stream ended: list changes will not arrive",
					"func", "pool.watchListen", "server", o.server)
			}
			return res, err
		}
	}
}

func isStandaloneStream(req *http.Request) bool {
	ctx := req.Context()
	return req.Method == http.MethodGet && ctx.Value(connectionKey{}) != nil && ctx.Value(requestKey{}) == nil
}

// EventStreamLost reports that the server's standalone event stream is not being
// received, so list changes and other messages sent outside a call do not arrive.
// Lists held for this upstream can be out of date without notice.
func (u *Upstream) EventStreamLost() bool {
	return u.httpObserver != nil && u.httpObserver.streamLost.Load()
}

// standaloneStreamGuard keeps the standalone event stream, which the protocol
// makes optional, from ending the session: go-sdk does that when the stream
// fails or cannot be held open. It sees one request at a time.
type standaloneStreamGuard struct {
	base     http.RoundTripper
	observer *httpStatusObserver
	logger   *slog.Logger

	opened bool   // a stream was served
	lastID string // the last event ID go-sdk resumed from
	idle   int    // streams in a row that brought no new event ID, as go-sdk counts them
	errs   int    // transport errors in a row
}

func (g *standaloneStreamGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	if !isStandaloneStream(req) {
		return g.base.RoundTrip(req)
	}
	// A redirect and a retry after an error belong to a reconnect already counted.
	if g.opened && g.errs == 0 && req.Response == nil {
		if id := req.Header.Get("Last-Event-ID"); id != "" && id != g.lastID {
			g.lastID, g.idle = id, 0
		} else {
			g.idle++
		}
		// One more such stream and go-sdk gives up on the session.
		if g.idle >= streamableMaxRetries {
			return g.giveUp(req, "it keeps closing without an event"), nil
		}
	}

	resp, err := g.base.RoundTrip(req)
	switch {
	case req.Context().Err() != nil:
		return resp, err
	case err != nil:
		if !g.opened && errors.Is(err, auth.ErrAuthRequired) {
			return nil, err
		}
		g.errs++
		// go-sdk makes one attempt more for the first GET than for a reconnect.
		attempts := streamableMaxRetries
		if !g.opened {
			attempts++
		}
		if g.errs < attempts && !errors.Is(err, auth.ErrForbidden) {
			return nil, err
		}
		return g.giveUp(req, err.Error()), nil
	}
	g.errs = 0

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch {
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return resp, nil
	case resp.StatusCode == http.StatusNotFound && req.Header.Get(mcpSessionIDHeader) != "":
		return resp, nil // the session is gone
	case resp.StatusCode >= 200 && resp.StatusCode < 300 && mediaType == "text/event-stream":
		g.opened = true
		return resp, nil
	}
	if !g.opened {
		if resp.StatusCode == http.StatusUnauthorized ||
			(resp.StatusCode == http.StatusForbidden && auth.IsInsufficientScope(resp.Header)) {
			return resp, nil // about the token
		}
		// go-sdk goes on without the stream after most answers.
		if resp.StatusCode < 500 && resp.StatusCode != http.StatusForbidden {
			g.lost("HTTP "+resp.Status, resp.StatusCode == http.StatusMethodNotAllowed)
			return resp, nil
		}
	}
	netutil.DrainAndClose(resp.Body, 0)
	return g.giveUp(req, "HTTP "+resp.Status), nil
}

// giveUp answers go-sdk so that it asks no more: before a stream was served,
// that the server has none; after, with a stream on which nothing arrives.
func (g *standaloneStreamGuard) giveUp(req *http.Request, reason string) *http.Response {
	g.lost(reason, false)
	if g.opened {
		return silentStream(req)
	}
	return &http.Response{
		StatusCode: http.StatusMethodNotAllowed,
		Header:     http.Header{},
		Body:       io.NopCloser(http.NoBody),
		Request:    req,
	}
}

// lost records and logs, once a session, that the stream is not received. A
// server that answers 405 says it has none, which is no fault.
func (g *standaloneStreamGuard) lost(reason string, expected bool) {
	if !g.observer.streamLost.CompareAndSwap(false, true) {
		return
	}
	level := slog.LevelWarn
	if expected {
		level = slog.LevelDebug
	}
	g.logger.Log(context.Background(), level,
		"event stream not received: list changes, resource updates, log messages and requests sent outside a call will not arrive",
		"func", "pool.standaloneStreamGuard",
		"server", g.observer.server,
		"reason", reason,
	)
}
