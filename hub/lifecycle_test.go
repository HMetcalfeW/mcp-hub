package hub_test

import (
	"bytes"
	"context"
	"net/http"
	"runtime/pprof"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func labelled(t *testing.T) bool {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, pprof.Lookup("goroutine").WriteTo(&buf, 1))
	return bytes.Contains(buf.Bytes(), []byte(`"mcp-hub":`))
}

func oneTool(t *testing.T) *hubtest.Server {
	t.Helper()
	return hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
}

func TestNothingRunsBeforeAServerIsUsed(t *testing.T) {
	server := oneTool(t)
	h := newHub(t, hub.Options{}, fake(server))
	require.NoError(t, h.SetServers([]hub.Server{{Name: "other", URL: "https://example.com"}, fake(server)}))
	status := h.Status()
	require.NoError(t, h.SetServers([]hub.Server{fake(server)}))
	assert.False(t, labelled(t))
	assert.Empty(t, server.Requests())
	require.Len(t, status, 2)
	assert.Equal(t, hub.StateIdle, status[0].State)

	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	assert.True(t, labelled(t), "the leak check sees a connected server")
	require.NoError(t, h.Close(t.Context()))
}

func TestClosedHubRefusesWork(t *testing.T) {
	var rec records
	h := newHub(t, hub.Options{Observe: rec.observe}, fake(oneTool(t)))
	require.NoError(t, h.Close(t.Context()))
	require.NoError(t, h.Close(t.Context()))

	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.ErrorIs(t, err, hub.ErrClosed)
	_, err = h.Tool(t.Context(), "fake__change")
	require.ErrorIs(t, err, hub.ErrClosed)
	_, err = call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrClosed)
	require.ErrorIs(t, h.SetServers(nil), hub.ErrClosed)
	assert.Equal(t, hub.OutcomeCancelled, rec.last(t).Outcome)
}

func TestSettingsThatKeepTheConnection(t *testing.T) {
	server := oneTool(t)
	connects := func() int {
		n := 0
		for _, r := range server.Requests() {
			if r.Method == http.MethodPost && r.Header.Get("Mcp-Session-Id") == "" {
				n++
			}
		}
		return n
	}
	set := fake(server)
	h := newHub(t, hub.Options{}, set)
	search := func() {
		t.Helper()
		res, err := h.Search(t.Context(), hub.SearchRequest{})
		require.NoError(t, err)
		require.Equal(t, 1, res.Tools)
	}
	search()
	first := connects()

	set.Tags = []string{"other"}
	require.NoError(t, h.SetServers([]hub.Server{set}))
	search()
	assert.Equal(t, first, connects())

	set.Tokens = &tokens{list: []string{"t"}}
	require.NoError(t, h.SetServers([]hub.Server{set}))
	search()
	assert.Greater(t, connects(), first)
}

func TestTwoHubsDoNotAffectEachOther(t *testing.T) {
	server := oneTool(t)
	refusing := newHub(t, hub.Options{Policy: func(context.Context, hub.PolicyCall) hub.Verdict {
		return hub.Verdict{}
	}}, fake(server))
	allowing := newHub(t, hub.Options{}, fake(server))
	require.NoError(t, allowing.SetServers([]hub.Server{fake(server)}))

	_, err := call(t, allowing, "fake__change", "")
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	require.NoError(t, refusing.SetServers(nil))
	_, err = allowing.Tool(t.Context(), "fake__change")
	require.NoError(t, err)

	other := newHub(t, hub.Options{}, fake(server))
	_, err = other.Call(t.Context(), hub.CallRequest{ID: "fake__change", Approval: ask.State})
	require.ErrorAs(t, err, &ask, "an approval belongs to the hub that asked for it")
}

func TestCloseLetsCallsRunThenCancelsThem(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{
		Definition: &mcp.Tool{Name: "change"},
		Handler: func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			case <-t.Context().Done():
			}
			return &mcp.CallToolResult{}, nil
		},
	}}})
	run := func(h *hub.Hub) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := h.Call(context.Background(), hub.CallRequest{ID: "fake__change"})
			done <- err
		}()
		<-started
		return done
	}

	h := newHub(t, hub.Options{Policy: allow}, fake(server))
	done := run(h)
	closed := make(chan error, 1)
	go func() { closed <- h.Close(context.Background()) }()
	close(release)
	require.NoError(t, <-done, "a call in flight finishes")
	require.NoError(t, <-closed)

	release = make(chan struct{})
	h = newHub(t, hub.Options{Policy: allow}, fake(server))
	done = run(h)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, h.Close(ended))
	err := <-done
	require.ErrorIs(t, err, hub.ErrClosed)
	require.ErrorIs(t, err, hub.ErrNoAnswer)
}

func TestCloseEndsAConnectThatHangs(t *testing.T) {
	server := oneTool(t)
	reached := make(chan struct{}, 8)
	set := fake(server)
	set.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		reached <- struct{}{}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	h := newHub(t, hub.Options{}, set, hub.Server{Name: "up", URL: server.URL(), Transport: server.Transport()})

	res, err := h.Search(t.Context(), hub.SearchRequest{Wait: 500 * time.Millisecond})
	require.NoError(t, err, "one hung server does not fail a search")
	assert.Equal(t, 1, res.Tools)
	require.Len(t, res.Unavailable, 1)
	assert.Equal(t, "fake", res.Unavailable[0].Name)
	<-reached
	_, err = call(t, h, "up__change", "")
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask, "nor delay a call to another")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	require.NoError(t, h.Close(ctx))
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A function of the program's that ignores its context cannot be stopped, only
// reported.
func TestCloseNamesAFunctionThatDoesNotReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		h, err := hub.New(hub.Options{Name: "test", Version: "1"})
		require.NoError(t, err)
		server := oneTool(t)
		require.NoError(t, h.SetServers([]hub.Server{fake(server)}))
		var stuck atomic.Bool
		h2, err := hub.New(hub.Options{
			Name: "test", Version: "1",
			Policy: func(context.Context, hub.PolicyCall) hub.Verdict {
				stuck.Store(true)
				<-release
				return hub.Verdict{}
			},
		})
		require.NoError(t, err)
		require.NoError(t, h2.SetServers([]hub.Server{fake(server)}))

		_, err = h2.Call(t.Context(), hub.CallRequest{ID: "fake__change"})
		require.ErrorContains(t, err, "did not answer in time")
		require.True(t, stuck.Load())
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		require.ErrorContains(t, h2.Close(ctx), "still running after Close: policy;")
		assert.Less(t, time.Since(start), 3*time.Second, "the context bounds the wait")
		require.NoError(t, h.Close(t.Context()))
		close(release)
		synctest.Wait()
	})
}

func TestPanickingObserverAndLoggerDoNotFailACall(t *testing.T) {
	h := newHub(t, hub.Options{
		Policy:  allow,
		Observe: func(context.Context, hub.CallRecord) { panic("observer") },
		Log:     func(hub.Level, string, ...any) { panic("logger") },
	}, fake(oneTool(t)))
	_, err := call(t, h, "fake__change", "")
	require.NoError(t, err)
}
