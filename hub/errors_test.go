package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// wire is an MCP server on a loopback port whose answers to tool calls, and to
// the notices that one was cancelled, a test can replace.
type wire struct {
	URL     string
	mcp     *mcp.Server
	onCall  atomic.Pointer[http.HandlerFunc]
	notice  atomic.Pointer[http.HandlerFunc]
	calls   atomic.Int32
	notices atomic.Int32
	starts  atomic.Int32
}

func newWire(t *testing.T) *wire {
	t.Helper()
	w := &wire{mcp: mcp.NewServer(&mcp.Implementation{Name: "wire", Version: "1"}, nil)}
	w.mcp.AddTool(&mcp.Tool{Name: "change", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
		})
	backend := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return w.mcp }, nil)
	ts := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var msg struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &msg)
		switch msg.Method {
		case "initialize", "server/discover":
			w.starts.Add(1)
		case "tools/call":
			w.calls.Add(1)
			if h := w.onCall.Load(); h != nil {
				(*h)(rw, r)
				return
			}
		case "notifications/cancelled":
			w.notices.Add(1)
			if h := w.notice.Load(); h != nil {
				(*h)(rw, r)
				return
			}
		}
		backend.ServeHTTP(rw, r)
	}))
	w.URL = ts.URL
	t.Cleanup(ts.Close)
	return w
}

func (w *wire) on(h http.HandlerFunc) { w.onCall.Store(&h) }

func (w *wire) onNotice(h http.HandlerFunc) { w.notice.Store(&h) }

// answer replies to the call with a JSON-RPC error.
func answer(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var msg struct {
			ID any `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&msg)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": code, "message": "SERVER TEXT"},
		})
	}
}

func callError(t *testing.T, err error) *hub.CallError {
	t.Helper()
	var ce *hub.CallError
	require.ErrorAs(t, err, &ce)
	assert.Equal(t, "fake__change", ce.ID)
	assert.Contains(t, ce.Error(), `server "fake"`)
	assert.NotContains(t, ce.Error(), "SERVER TEXT")
	return ce
}

func TestFailedCallsSayWhetherTheyMayHaveRun(t *testing.T) {
	drop := func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}
	hang := func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}
	status := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
	}
	for name, tc := range map[string]struct {
		onCall  http.HandlerFunc
		is      []error
		isNot   []error
		sent    bool
		outcome hub.Outcome
	}{
		"connection closed": {drop, []error{hub.ErrNoAnswer}, []error{hub.ErrServer}, true, hub.OutcomeFailed},
		"status 500":        {status(500), []error{hub.ErrNoAnswer}, []error{hub.ErrServer}, true, hub.OutcomeFailed},
		"no answer in time": {hang, []error{hub.ErrNoAnswer, context.DeadlineExceeded}, nil, true, hub.OutcomeTimeout},
		"invalid params":    {answer(-32602), []error{hub.ErrInvalidArgs, hub.ErrServer}, []error{hub.ErrNoAnswer}, true, hub.OutcomeFailed},
		"server's error":    {answer(-32000), []error{hub.ErrServer}, []error{hub.ErrNoAnswer, hub.ErrInvalidArgs}, true, hub.OutcomeFailed},
		"refused account":   {status(403), []error{hub.ErrServer}, []error{hub.ErrNoAnswer}, false, hub.OutcomeFailed},
		"token refused":     {status(401), []error{hub.ErrSignInRequired}, []error{hub.ErrNoAnswer}, false, hub.OutcomeSignInRequired},
		"answer too large": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(bytes.Repeat([]byte(" "), 1<<20))
		}, []error{hub.ErrTooLarge, hub.ErrNoAnswer}, nil, true, hub.OutcomeFailed},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWire(t)
			w.on(tc.onCall)
			var rec records
			o := hub.Options{Policy: allow, Observe: rec.observe, Limits: hub.Limits{ResponseBytes: 64 << 10}}
			if name == "no answer in time" {
				o.Limits.Call = 200 * time.Millisecond
			}
			h := newHub(t, o, hub.Server{Name: "fake", URL: w.URL})

			res, err := call(t, h, "fake__change", "")
			assert.Nil(t, res)
			ce := callError(t, err)
			for _, want := range tc.is {
				require.ErrorIs(t, err, want)
			}
			for _, not := range tc.isNot {
				require.NotErrorIs(t, err, not)
			}
			assert.Equal(t, tc.sent, ce.Sent)
			assert.Equal(t, int32(1), w.calls.Load(), "not sent again")
			got := rec.last(t)
			assert.Equal(t, tc.sent, got.Sent)
			assert.Equal(t, tc.outcome, got.Outcome)
			if name == "server's error" {
				var rpc *jsonrpc.Error
				require.ErrorAs(t, err, &rpc)
				assert.Equal(t, "SERVER TEXT", rpc.Message)
			}
		})
	}
}

func TestLostSessionIsStartedAgain(t *testing.T) {
	w := newWire(t)
	var lost atomic.Bool
	w.on(func(rw http.ResponseWriter, _ *http.Request) {
		if lost.CompareAndSwap(false, true) {
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		w.onCall.Store(nil)
		rw.WriteHeader(http.StatusNotFound)
	})
	h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "fake", URL: w.URL})
	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	before := w.starts.Load()

	_, err = call(t, h, "fake__change", "")
	ce := callError(t, err)
	assert.False(t, ce.Sent)
	require.ErrorIs(t, err, hub.ErrUnavailable)
	assert.Equal(t, int32(2), w.calls.Load(), "once more and no further")
	assert.Greater(t, w.starts.Load(), before)

	lost.Store(false)
	w.on(func(rw http.ResponseWriter, _ *http.Request) {
		lost.Store(true)
		w.onCall.Store(nil)
		rw.WriteHeader(http.StatusNotFound)
	})
	res, err := call(t, h, "fake__change", "")
	require.NoError(t, err)
	assert.Equal(t, "done", text(t, res))
}

// A call that meets a lost session does not wait for one still running on it.
func TestALostSessionDoesNotWaitForARunningCall(t *testing.T) {
	holding, release := make(chan struct{}), make(chan struct{})
	var latest, forgotten atomic.Value
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{
			{Definition: &mcp.Tool{Name: "change"}},
			{Definition: &mcp.Tool{Name: "hold"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				close(holding)
				<-release
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "held"}}}, nil
			}},
		},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			sid := r.Header.Get("Mcp-Session-Id")
			if sid == "" {
				return false
			}
			latest.Store(sid)
			if sid != forgotten.Load() {
				return false
			}
			// In JSON-RPC, so that go-sdk fails this request and no other.
			var msg struct{ ID any }
			_ = json.NewDecoder(r.Body).Decode(&msg)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32001, "message": "session not found"},
			})
			return true
		},
	})
	var (
		mu   sync.Mutex
		lost [][]any // of the line about the loss
	)
	h := newHub(t, hub.Options{Policy: allow, Log: func(_ hub.Level, msg string, kv ...any) {
		mu.Lock()
		defer mu.Unlock()
		if msg == "HTTP session lost; a new one is made when needed" {
			lost = append(lost, kv)
		}
	}}, fake(server))
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free) // before the hub closes, which waits for the call

	type answered struct {
		res *hub.CallResult
		err error
	}
	start := func(id string) <-chan answered {
		out := make(chan answered, 1)
		go func() {
			res, err := h.Call(context.Background(), hub.CallRequest{ID: id})
			out <- answered{res, err}
		}()
		return out
	}
	held := start("fake__hold")
	<-holding
	forgotten.Store(latest.Load())

	select {
	case got := <-start("fake__change"):
		require.NoError(t, got.err)
	case <-time.After(5 * time.Second):
		t.Fatal("the call waits for the one on the lost session")
	}
	assert.Empty(t, held, "which still runs")
	mu.Lock()
	assert.Equal(t, [][]any{{"server", "fake", "scope", "shared", "calls_in_flight", int64(2)}}, lost, "the held call and the one that met the loss")
	mu.Unlock()
	free()
	got := <-held
	require.NoError(t, got.err)
	assert.Equal(t, "held", text(t, got.res))
}

func TestCancelledCall(t *testing.T) {
	w := newWire(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w.on(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		cancel()
		<-r.Context().Done()
	})
	var rec records
	h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe}, hub.Server{Name: "fake", URL: w.URL})
	_, err := h.Call(ctx, hub.CallRequest{ID: "fake__change"})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, hub.ErrNoAnswer)
	assert.True(t, callError(t, err).Sent)
	assert.Equal(t, hub.OutcomeCancelled, rec.last(t).Outcome)
}

func TestErrorsBeforeACall(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	var (
		rec   records
		asked atomic.Int32
	)
	h := newHub(t, hub.Options{Observe: rec.observe, Policy: func(context.Context, hub.PolicyCall) hub.Verdict {
		asked.Add(1)
		return hub.Verdict{Action: hub.Allow}
	}}, fake(server), hub.Server{Name: "down", URL: down.URL})

	for _, tc := range []struct {
		id, args string
		is       error
		text     string
		server   string
		outcome  hub.Outcome
	}{
		{"nonsense", "", hub.ErrUnknownTool, "<server>__<tool>", "", hub.OutcomeFailed},
		{"none__change", "", hub.ErrUnknownTool, `server "none": there is no such server`, "", hub.OutcomeFailed},
		{"fake__none", "", hub.ErrUnknownTool, `server "fake": it has no tool "none"; search`, "fake", hub.OutcomeFailed},
		{"fake__change", `[1]`, hub.ErrInvalidArgs, "correct the arguments", "fake", hub.OutcomeFailed},
		{"fake__change", `{} {}`, hub.ErrInvalidArgs, "correct the arguments", "fake", hub.OutcomeFailed},
		{"down__change", "", hub.ErrUnavailable, `server "down": no connection could be made; call again later`, "down", hub.OutcomeUnavailable},
	} {
		_, err := call(t, h, tc.id, tc.args)
		require.ErrorIs(t, err, tc.is, tc.id)
		assert.Contains(t, err.Error(), tc.text)
		got := rec.last(t)
		assert.Equal(t, tc.server, got.Server, tc.id)
		assert.Empty(t, got.Tool, tc.id)
		assert.Equal(t, tc.outcome, got.Outcome, tc.id)
	}
	assert.Equal(t, 6, rec.count(), "one record per call")
	assert.Zero(t, asked.Load())

	status := h.Status()
	require.Len(t, status, 2)
	assert.Equal(t, hub.StateUnavailable, status[0].State)
	assert.Equal(t, "no connection could be made", status[0].Reason)
	assert.Equal(t, hub.CauseUnreachable, status[0].Cause)
	assert.False(t, status[0].NextTry.IsZero())
	assert.Equal(t, hub.StateReady, status[1].State)
	assert.Equal(t, 1, status[1].Tools)
	assert.False(t, status[1].Listed.IsZero())
}

func TestToolErrorIsAResult(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{
		Definition: &mcp.Tool{Name: "change"},
		Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "no"}}}, nil
		},
	}}})
	var rec records
	h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe}, fake(server))
	res, err := call(t, h, "fake__change", "")
	require.NoError(t, err)
	assert.True(t, res.Result.IsError)
	assert.Equal(t, hub.OutcomeToolError, rec.last(t).Outcome)
}

func TestRequestForInputIsNotAnswered(t *testing.T) {
	w := newWire(t)
	// Nothing but a state: go-sdk left alone would send the call again.
	w.on(func(rw http.ResponseWriter, r *http.Request) {
		var msg struct {
			ID any `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&msg)
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(map[string]any{
			"jsonrpc": "2.0", "id": msg.ID,
			"result": map[string]any{"resultType": "input_required", "requestState": "again"},
		})
	})
	h := newHub(t, hub.Options{Policy: allow}, hub.Server{Name: "fake", URL: w.URL})
	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrNeedsInput)
	assert.True(t, callError(t, err).Sent)
	assert.Equal(t, int32(1), w.calls.Load())
}

func TestProgressIsRelayed(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{
		Definition: &mcp.Tool{Name: "change"},
		Handler: func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			err := req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: req.Params.GetProgressToken(), Progress: 1, Total: 2, Message: "half",
			})
			return &mcp.CallToolResult{}, err
		},
	}}})
	h := newHub(t, hub.Options{Policy: allow}, fake(server))
	got := make(chan *mcp.ProgressNotificationParams, 1)
	_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__change", Progress: func(p *mcp.ProgressNotificationParams) {
		got <- p
	}})
	require.NoError(t, err)
	select {
	case p := <-got:
		assert.Equal(t, "half", p.Message)
		assert.InDelta(t, 2, p.Total, 0)
	case <-t.Context().Done():
		t.Fatal("no progress")
	}
}
