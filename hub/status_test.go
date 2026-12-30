package hub_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// refuses is a transport on which no connection can be made.
type refuses struct{ err error }

func (r refuses) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	if r.err != nil {
		return nil, r.err
	}
	return nil, &net.OpError{Op: "dial", Err: io.ErrClosedPipe}
}

// answering makes every request meet one HTTP status.
func answering(t *testing.T, status int) *hubtest.Server {
	t.Helper()
	return hubtest.NewServer(t, hubtest.ServerOptions{Intercept: func(w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(status)
		return true
	}})
}

func TestStatusSaysWhyAServerCannotBeUsed(t *testing.T) {
	gone, broken, forbidden := answering(t, 404), answering(t, 500), answering(t, 403)
	set := func(name string, s *hubtest.Server) hub.Server {
		return hub.Server{Name: name, URL: s.URL(), Transport: s.Transport()}
	}
	dns := refuses{&net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", IsNotFound: true}}}
	var rec records
	h := newHub(t, hub.Options{Observe: rec.observe},
		set("a_dns", gone), set("b_refused", gone), set("c_gone", gone), set("d_broken", broken), set("e_forbidden", forbidden))
	require.NoError(t, h.SetServers([]hub.Server{
		{Name: "a_dns", URL: gone.URL(), Transport: dns},
		{Name: "b_refused", URL: gone.URL(), Transport: refuses{}},
		set("c_gone", gone), set("d_broken", broken), set("e_forbidden", forbidden),
	}))
	r, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)

	type why struct {
		cause  hub.Cause
		status int
		reason string
	}
	var got []why
	for _, s := range r.Unavailable {
		got = append(got, why{s.Cause, s.HTTPStatus, s.Reason})
	}
	assert.Equal(t, []why{
		{hub.CauseDNS, 0, "its host name does not resolve"},
		{hub.CauseUnreachable, 0, "no connection could be made"},
		{hub.CauseHTTP, 404, "it answers HTTP 404"},
		{hub.CauseHTTP, 500, "it answers HTTP 500"},
		{hub.CauseForbidden, 403, "it refuses access"},
	}, got)

	_, err = call(t, h, "d_broken__x", "")
	require.ErrorIs(t, err, hub.ErrUnavailable)
	var failure *hub.ServerError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, "d_broken", failure.Server)
	assert.Equal(t, hub.CauseHTTP, failure.Cause)
	assert.Equal(t, 500, failure.HTTPStatus)
	assert.Equal(t, hub.CauseHTTP, rec.last(t).Cause)
	assert.Equal(t, 500, rec.last(t).HTTPStatus)
}

func TestRefusedTokenShowsInTheStatusAtOnce(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
	var rec records
	h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe}, fake(server))
	_, err := call(t, h, "fake__change", "")
	require.NoError(t, err)

	server.Fail(hubtest.FaultReject, 1)
	_, err = call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrSignInRequired)
	failure := callError(t, err)
	assert.Equal(t, hub.CauseSignIn, failure.Cause)
	assert.Equal(t, 401, failure.HTTPStatus)
	assert.Equal(t, hub.OutcomeSignInRequired, rec.last(t).Outcome)
	assert.Equal(t, hub.CauseSignIn, rec.last(t).Cause)
	status := h.Status()[0]
	assert.Equal(t, hub.StateSignInRequired, status.State)
	assert.Equal(t, hub.CauseSignIn, status.Cause)
	assert.Equal(t, 401, status.HTTPStatus)

	_, err = call(t, h, "fake__change", "")
	require.NoError(t, err)
	assert.Equal(t, hub.StateReady, h.Status()[0].State, "signed in again")
}

func TestStatusNamesTheServerAndTheFirstListIsLogged(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		named("a", ""), named("b", ""), named("c", ""),
	}})
	var (
		mu    sync.Mutex
		lines []string
	)
	h := newHub(t, hub.Options{Limits: hub.Limits{Tools: 2, Fresh: time.Nanosecond}, Log: func(_ hub.Level, msg string, _ ...any) {
		mu.Lock()
		defer mu.Unlock()
		if msg != "started shared upstream" {
			lines = append(lines, msg)
		}
	}}, fake(server))
	for range 3 {
		_, err := h.Tool(t.Context(), "fake__a")
		require.NoError(t, err)
		nextTick()
	}
	status := h.Status()[0]
	assert.Equal(t, hub.ServerInfo{Name: "hubtest", Version: "1"}, status.ServerInfo)
	assert.NotEmpty(t, status.ProtocolVersion)
	assert.Equal(t, 2, status.Tools)
	assert.Equal(t, 1, status.OverLimit)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"server listed", "tools left out: the server lists more than Limits.Tools"}, lines)
}

func TestAServerThatIsDownIsLoggedAsAWarning(t *testing.T) {
	var (
		mu     sync.Mutex
		levels = map[string]hub.Level{}
	)
	h := newHub(t, hub.Options{Log: func(level hub.Level, msg string, _ ...any) {
		mu.Lock()
		defer mu.Unlock()
		levels[msg] = level
	}}, hub.Server{Name: "a", URL: "https://example.invalid/mcp", Transport: refuses{io.ErrUnexpectedEOF}})
	_, err := h.Tool(t.Context(), "a__get")
	require.Error(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, levels, "server not usable")
	assert.Equal(t, hub.LevelWarn, levels["server not usable"])
}

type contextKey struct{}

func TestObserverGetsTheCallersValues(t *testing.T) {
	var got atomic.Value
	h := newHub(t, hub.Options{Observe: func(ctx context.Context, _ hub.CallRecord) {
		got.Store([]any{ctx.Value(contextKey{}), ctx.Err()})
	}})
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), contextKey{}, "request-7"))
	cancel()
	_, err := h.Call(ctx, hub.CallRequest{ID: "none__a"})
	require.Error(t, err)
	assert.Equal(t, []any{"request-7", nil}, got.Load())
}

func TestRepairedArgumentsAreSaid(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{
		Name: "change",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{
			"filter": map[string]any{"type": "object"},
		}},
	}}}})
	h := newHub(t, hub.Options{Policy: allow}, fake(server))
	res, err := call(t, h, "fake__change", `{"filter":"{\"a\":1}"}`)
	require.NoError(t, err)
	assert.True(t, res.Repaired)
	assert.JSONEq(t, `{"filter":{"a":1}}`, text(t, res))
	res, err = call(t, h, "fake__change", `{ "filter" : {"a":1} }`)
	require.NoError(t, err)
	assert.False(t, res.Repaired, "spacing is not a repair")
}

func TestErrorsNameTheServerAndTheRule(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", "")}})
	verdict := hub.Verdict{Action: hub.Ask, Rule: "ask-all"}
	h := newHub(t, hub.Options{Policy: func(context.Context, hub.PolicyCall) hub.Verdict { return verdict }}, fake(server))
	_, err := call(t, h, "fake__a", "")
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	assert.Equal(t, "ask-all", ask.Rule)
	assert.Equal(t, "fake", ask.Server)

	verdict = hub.Verdict{Action: hub.Refuse, Rule: "none"}
	_, err = call(t, h, "fake__a", "")
	var refused *hub.RefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "fake", refused.Server)
}

// The hash pins what says what a tool does. A new field of a definition has to
// be put on one side or the other.
func TestWhatTheHashCovers(t *testing.T) {
	var fields []string
	for _, f := range reflect.VisibleFields(reflect.TypeFor[mcp.Tool]()) {
		if len(f.Index) == 1 {
			fields = append(fields, f.Name)
		}
	}
	assert.ElementsMatch(t, []string{"Name", "Title", "Description", "InputSchema", "OutputSchema", "Annotations", "Meta", "Icons"}, fields)

	hash := func(def mcp.Tool) string {
		server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &def}}})
		h := newHub(t, hub.Options{}, fake(server))
		tool, err := h.Tool(t.Context(), "fake__a")
		require.NoError(t, err)
		return tool.Hash
	}
	base := hash(mcp.Tool{Name: "a"})
	assert.Equal(t, base, hash(mcp.Tool{Name: "a", Meta: mcp.Meta{"k": "v"}, Icons: []mcp.Icon{{Source: "https://a.example/i.png"}}}))
	assert.NotEqual(t, base, hash(mcp.Tool{Name: "a", Title: "other"}))
}

func TestSearchWithoutWaiting(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Intercept: func(_ http.ResponseWriter, r *http.Request) bool {
		<-r.Context().Done()
		return true
	}})
	h := newHub(t, hub.Options{Limits: hub.Limits{Connect: time.Hour}}, fake(server))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	r, err := h.Search(ctx, hub.SearchRequest{Wait: -1})
	require.NoError(t, err)
	assert.Len(t, r.Unavailable, 1)
	ended, stop := context.WithCancel(context.Background())
	stop()
	require.NoError(t, h.Close(ended))
}

// failing carries requests until it is told to fail them.
type failing struct {
	next http.RoundTripper
	err  atomic.Pointer[error]
}

func (f *failing) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := f.err.Load(); err != nil {
		return refuses{*err}.RoundTrip(r)
	}
	return f.next.RoundTrip(r)
}

// A server that was listed and can no longer be reached says so, and nothing of
// a call to it counts as sent.
func TestListedServerThatGoesAway(t *testing.T) {
	for cause, fault := range map[hub.Cause]error{
		hub.CauseUnreachable: &net.OpError{Op: "dial", Err: io.ErrClosedPipe},
		hub.CauseDNS:         &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host"}},
		hub.CauseTLS:         &tls.CertificateVerificationError{Err: io.ErrClosedPipe},
	} {
		t.Run(string(cause), func(t *testing.T) {
			server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("change", "")}})
			wire := &failing{next: server.Transport()}
			h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "fake", URL: server.URL(), Transport: wire})
			_, err := call(t, h, "fake__change", "")
			require.NoError(t, err)

			wire.err.Store(&fault)
			_, err = call(t, h, "fake__change", "")
			require.ErrorIs(t, err, hub.ErrUnavailable)
			assert.Equal(t, cause, callError(t, err).Cause)
			assert.False(t, callError(t, err).Sent)
			status := h.Status()[0]
			assert.Equal(t, hub.StateUnavailable, status.State)
			assert.Equal(t, cause, status.Cause)
			assert.NotEmpty(t, status.Reason)

			wire.err.Store(nil)
			_, err = call(t, h, "fake__change", "")
			require.NoError(t, err)
			assert.Equal(t, hub.StateReady, h.Status()[0].State)
		})
	}
}

func TestAServerThatStopsAfterItRefusedASignInIsUnavailable(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("change", "")}})
	wire := &failing{next: server.Transport()}
	h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "fake", URL: server.URL(), Transport: wire})
	_, err := call(t, h, "fake__change", "")
	require.NoError(t, err)
	server.Fail(hubtest.FaultReject, 1)
	_, err = call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrSignInRequired)

	var stopped error = &net.OpError{Op: "dial", Err: io.ErrClosedPipe}
	wire.err.Store(&stopped)
	_, err = call(t, h, "fake__change", "")

	require.ErrorIs(t, err, hub.ErrUnavailable)
	status := h.Status()[0]
	assert.Equal(t, hub.StateUnavailable, status.State)
	assert.Equal(t, hub.CauseUnreachable, status.Cause)
	assert.Zero(t, status.HTTPStatus)
}

func TestToolsThatCannotBeUsedAreCounted(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "twice", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "a", InputSchema: map[string]any{"type": "object"}}, nil)
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if list, ok := res.(*mcp.ListToolsResult); ok {
				list.Tools = append(list.Tools, list.Tools[0], &mcp.Tool{InputSchema: map[string]any{"type": "object"}})
			}
			return res, err
		}
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	t.Cleanup(ts.Close)
	h := newHub(t, hub.Options{}, hub.Server{Name: "twice", URL: ts.URL})
	r, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	assert.Len(t, r.Matches, 1)
	status := h.Status()[0]
	assert.Equal(t, 2, status.Unusable)
	assert.Contains(t, status.Reason, "2 tools left out: name missing or listed twice")
}

func TestRecordSaysWhy(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", "")}})
	verdict := hub.Verdict{Action: hub.Refuse, Rule: "r", Reason: "not on Fridays"}
	var rec records
	h := newHub(t, hub.Options{Observe: rec.observe, Policy: func(context.Context, hub.PolicyCall) hub.Verdict { return verdict }}, fake(server))
	_, err := call(t, h, "fake__a", "")
	require.Error(t, err)
	assert.Equal(t, "not on Fridays", rec.last(t).Reason)

	verdict = hub.Verdict{}
	_, err = call(t, h, "fake__a", "")
	require.Error(t, err)
	assert.Equal(t, "the policy refused it", rec.last(t).Reason)

	verdict = hub.Verdict{Action: hub.Ask, Reason: "it writes"}
	_, err = call(t, h, "fake__a", "")
	require.Error(t, err)
	assert.Equal(t, "it writes", rec.last(t).Reason)
}

func TestRecordNamesAListedToolOfAServerThatIsGone(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("change", "")}})
	wire := &failing{next: server.Transport()}
	var rec records
	h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe, Limits: hub.Limits{Fresh: time.Nanosecond}},
		hub.Server{Name: "fake", URL: server.URL(), Transport: wire})
	_, err := call(t, h, "fake__change", "")
	require.NoError(t, err)

	var gone error = &net.OpError{Op: "dial", Err: io.ErrClosedPipe}
	wire.err.Store(&gone)
	// Until the connection has been found lost, and then as a server that is down.
	for range 3 {
		nextTick()
		_, err = call(t, h, "fake__change", "")
		require.ErrorIs(t, err, hub.ErrUnavailable)
		assert.Equal(t, "change", rec.last(t).Tool)
	}
	_, err = call(t, h, "fake__never", "")
	require.Error(t, err)
	assert.Empty(t, rec.last(t).Tool, "none that the hub knows")
}
