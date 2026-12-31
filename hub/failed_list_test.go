package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// withoutSessions is a server that speaks protocol 2026-07-28: beside its requests the hub keeps an
// event stream open, asked for with a POST of its own.
func withoutSessions(t *testing.T) http.RoundTripper {
	t.Helper()
	s := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
	s.AddTool(&mcp.Tool{Name: "a", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
	ts := httptest.NewTestServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s },
		&mcp.StreamableHTTPOptions{Stateless: true}))
	transport := ts.Client().Transport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	return transport
}

// failingList answers the tool list with status. The event stream is answered after that, or, unless
// opens, never. Either way the stream is the last of the connection's requests to be done with.
func failingList(t *testing.T, status int, opens bool) http.RoundTripper {
	t.Helper()
	next := withoutSessions(t)
	var (
		asked, failed, opened          = make(chan struct{}), make(chan struct{}), make(chan struct{})
		sayAsked, sayFailed, sayOpened = closeOnce(asked), closeOnce(failed), closeOnce(opened)
		wait                           = func(c <-chan struct{}) {
			select {
			case <-c:
			case <-t.Context().Done():
			}
		}
	)
	return roundTrip(func(r *http.Request) (*http.Response, error) {
		var msg struct {
			Method string `json:"method"`
		}
		if r.Body != nil {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			_ = json.Unmarshal(body, &msg)
		}
		switch msg.Method {
		case "tools/list":
			wait(asked)
			return &http.Response{StatusCode: status, Header: http.Header{}, Request: r, Body: closeFunc(func() {
				sayFailed()
				if opens {
					wait(opened) // the stream's answer is in before the list's error goes on
				}
			})}, nil
		case "subscriptions/listen":
			sayAsked()
			select {
			case <-failed:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			if !opens {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return &http.Response{StatusCode: http.StatusOK, Request: r,
				Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body:   &silent{ctx: r.Context(), read: sayOpened, closed: make(chan struct{})}}, nil
		}
		return next.RoundTrip(r)
	})
}

func closeOnce(c chan struct{}) func() { return sync.OnceFunc(func() { close(c) }) }

// closeFunc is an empty body that runs a function when it is closed.
type closeFunc func()

func (closeFunc) Read([]byte) (int, error) { return 0, io.EOF }

func (f closeFunc) Close() error { f(); return nil }

// silent is an open stream that says nothing. read is called when it is first waited on.
type silent struct {
	ctx    context.Context
	read   func()
	closed chan struct{}
	once   sync.Once
}

func (s *silent) Read([]byte) (int, error) {
	s.read()
	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	case <-s.closed:
		return 0, io.ErrClosedPipe
	}
}

func (s *silent) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

// The hub says why a list failed from the requests of that list, not from whatever the connection was
// answered last.
func TestAFailedListNamesItsOwnAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		opens  bool
		cause  hub.Cause
	}{
		"the stream opens after the list failed": {http.StatusBadGateway, true, hub.CauseHTTP},
		"the stream is never answered":           {http.StatusBadGateway, false, hub.CauseHTTP},
		"a token refused, the stream open":       {http.StatusUnauthorized, true, hub.CauseSignIn},
		"access refused, the stream open":        {http.StatusForbidden, true, hub.CauseForbidden},
		"access refused, the stream unanswered":  {http.StatusForbidden, false, hub.CauseForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			var rec records
			h := newHub(t, hub.Options{Observe: rec.observe},
				hub.Server{Name: "s", URL: "http://localhost/mcp", Transport: failingList(t, tc.status, tc.opens)})
			_, err := call(t, h, "s__a", "")
			var failure *hub.ServerError
			require.ErrorAs(t, err, &failure)
			assert.Equal(t, tc.cause, failure.Cause)
			assert.Equal(t, tc.status, failure.HTTPStatus)
			assert.Equal(t, tc.cause, rec.last(t).Cause)
			assert.Equal(t, tc.status, rec.last(t).HTTPStatus)
			now := h.Status()[0]
			assert.Equal(t, tc.cause, now.Cause)
			assert.Equal(t, tc.status, now.HTTPStatus)
		})
	}
}

// The same for a list read again on a connection made before.
func TestAListReadAgainNamesItsOwnAnswer(t *testing.T) {
	var broken atomic.Bool
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{named("a", "")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			if !broken.Load() || !bytes.Contains(body, []byte(`"tools/list"`)) {
				return false
			}
			w.WriteHeader(http.StatusBadGateway)
			return true
		},
	})
	h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Fresh: time.Nanosecond}}, fake(server))
	_, err := call(t, h, "fake__a", "")
	require.NoError(t, err)

	broken.Store(true)
	nextTick()
	_, err = call(t, h, "fake__a", "")
	var failure *hub.ServerError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, hub.CauseHTTP, failure.Cause)
	assert.Equal(t, http.StatusBadGateway, failure.HTTPStatus)
}

// The answer that opens the event stream can come after a call was refused. The refusal stays in the status.
func TestAStreamOpenedLateDoesNotHideARefusedCall(t *testing.T) {
	refused, opened := make(chan struct{}), make(chan struct{})
	sayRefused, sayOpened := closeOnce(refused), closeOnce(opened)
	next := withoutSessions(t)
	h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "s", URL: "http://localhost/mcp", Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		switch netutil.MessageMethod(r) {
		case "tools/call":
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Request: r, Body: closeFunc(sayRefused)}, nil
		case "subscriptions/listen":
			select {
			case <-refused:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return &http.Response{StatusCode: http.StatusOK, Request: r,
				Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body:   &silent{ctx: r.Context(), read: sayOpened, closed: make(chan struct{})}}, nil
		}
		return next.RoundTrip(r)
	})})

	_, err := call(t, h, "s__a", "")
	require.ErrorIs(t, err, hub.ErrSignInRequired)
	select {
	case <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the event stream was not opened")
	}

	now := h.Status()[0]
	assert.Equal(t, hub.CauseSignIn, now.Cause)
	assert.Equal(t, http.StatusUnauthorized, now.HTTPStatus)
}

// A slow call sent before the token ran out can be answered after a later call was refused.
func TestASlowCallAnsweredLateDoesNotHideARefusedCall(t *testing.T) {
	sent, answer := make(chan struct{}), make(chan struct{})
	answerSlow := closeOnce(answer)
	defer answerSlow()
	next := withoutSessions(t)
	var calls atomic.Int32
	h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "s", URL: "http://localhost/mcp", Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if netutil.MessageMethod(r) == "tools/call" {
			if calls.Add(1) > 1 {
				return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Request: r, Body: http.NoBody}, nil
			}
			close(sent)
			<-answer
		}
		return next.RoundTrip(r)
	})})

	slow := make(chan error, 1)
	go func() {
		_, err := h.Call(t.Context(), hub.CallRequest{ID: "s__a"})
		slow <- err
	}()
	<-sent
	_, err := call(t, h, "s__a", "")
	require.ErrorIs(t, err, hub.ErrSignInRequired)
	answerSlow()
	require.NoError(t, <-slow)

	now := h.Status()[0]
	assert.Equal(t, hub.CauseSignIn, now.Cause)
	assert.Equal(t, http.StatusUnauthorized, now.HTTPStatus)
}

// A list over the size limit has the status it came with, as a call has.
func TestAListOverTheLimitHasItsStatus(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", strings.Repeat("x", 4096))}})
	h := newHub(t, hub.Options{Limits: hub.Limits{ResponseBytes: 2048}}, fake(server))
	_, err := call(t, h, "fake__a", "")
	require.ErrorIs(t, err, hub.ErrTooLarge)
	var failure *hub.ServerError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, hub.CauseTooLarge, failure.Cause)
	assert.Equal(t, http.StatusOK, failure.HTTPStatus)
}

// A server of an older protocol answers server/discover with 400, and initialize, sent next, with
// nothing. The 400 is not why the connect failed.
func TestAConnectWithoutAnAnswerHasNoStatus(t *testing.T) {
	h := newHub(t, hub.Options{}, hub.Server{Name: "s", URL: "http://localhost/mcp",
		Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Contains(body, []byte(`"server/discover"`)) {
				return nil, io.ErrUnexpectedEOF
			}
			return &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{}, Request: r, Body: http.NoBody}, nil
		})})
	_, err := call(t, h, "s__a", "")
	var failure *hub.ServerError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, hub.CauseNetwork, failure.Cause)
	assert.Zero(t, failure.HTTPStatus)
}

// While a call waits for its slot the list fails for another caller with 500. The list the call then
// reads itself fails with 502.
func TestAFailedCallNamesItsOwnListRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var status atomic.Int64
		release := make(chan struct{})
		slow := hubtest.Tool{Definition: &mcp.Tool{Name: "slow"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			<-release
			return &mcp.CallToolResult{}, nil
		}}
		server := hubtest.NewServer(t, hubtest.ServerOptions{
			Tools: []hubtest.Tool{slow, named("change", "")},
			Intercept: func(w http.ResponseWriter, r *http.Request) bool {
				body, _ := io.ReadAll(r.Body)
				code := int(status.Load())
				if code == 0 || !bytes.Contains(body, []byte(`"tools/list"`)) {
					return false
				}
				w.WriteHeader(code)
				return true
			},
		})
		h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Inflight: 1, Fresh: time.Second}}, fake(server))
		first, queued := make(chan error, 1), make(chan error, 1)
		run := func(id string, out chan<- error) {
			_, err := h.Call(t.Context(), hub.CallRequest{ID: id})
			out <- err
		}
		go run("fake__slow", first)
		synctest.Wait()
		go run("fake__change", queued)
		synctest.Wait() // it waits for the one slot
		require.Empty(t, queued)

		time.Sleep(2 * time.Second) // fake time: the list is old
		status.Store(http.StatusInternalServerError)
		_, err := h.Tool(t.Context(), "fake__change")
		require.Error(t, err)
		require.Equal(t, http.StatusInternalServerError, h.Status()[0].HTTPStatus)

		status.Store(http.StatusBadGateway)
		close(release)
		assert.Equal(t, http.StatusBadGateway, callError(t, <-queued).HTTPStatus)
		require.NoError(t, <-first)
	})
}
