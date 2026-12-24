package hub_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

// hanging is an MCP server over TCP that can stop answering: it goes on taking
// connections and requests, and says nothing.
type hanging struct {
	url     string
	hang    atomic.Pointer[func(*http.Request) bool]
	conns   sync.Map // the open connections
	release chan struct{}
	called  chan struct{}
	stop    func() // the server is gone: no connection, and none accepted
}

func newHanging(t *testing.T) *hanging {
	t.Helper()
	s := &hanging{release: make(chan struct{}), called: make(chan struct{}, 8)}
	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "hanging", Version: "1"}, nil)
	mcpServer.AddTool(&mcp.Tool{Name: "change", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			s.called <- struct{}{}
			<-s.release
			return &mcp.CallToolResult{}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, nil)
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hang := s.hang.Load(); hang != nil && (*hang)(r) {
			// Read, or the server does not see the client give up.
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-s.release:
			}
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	ts.Config.ConnState = func(c net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			s.conns.Store(c, true)
		case http.StateClosed, http.StateHijacked:
			s.conns.Delete(c)
		}
	}
	ts.Start()
	s.url = ts.URL
	s.stop = func() {
		_ = ts.Listener.Close()
		ts.CloseClientConnections()
	}
	t.Cleanup(func() {
		close(s.release)
		ts.CloseClientConnections()
		ts.Close()
	})
	return s
}

func (s *hanging) hangOn(match func(*http.Request) bool) { s.hang.Store(&match) }

func every(*http.Request) bool { return true }

func deletes(r *http.Request) bool { return r.Method == http.MethodDelete }

func (s *hanging) open() (n int) {
	s.conns.Range(func(any, any) bool { n++; return true })
	return n
}

// listedHub has read the list of every server, so it holds a session with each.
func listedHub(t *testing.T, servers map[string]*hanging) *hub.Hub {
	t.Helper()
	hubtest.CheckLeaks(t)
	h, err := hub.New(hub.Options{Name: "test", Version: "1", Policy: allow})
	require.NoError(t, err)
	var set []hub.Server
	for name, s := range servers {
		set = append(set, hub.Server{Name: name, URL: s.url})
	}
	require.NoError(t, h.SetServers(set))
	res, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	require.Equal(t, len(servers), res.Tools)
	return h
}

func closeSoon(t *testing.T, h *hub.Hub) error {
	t.Helper()
	const limit = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	start := time.Now()
	err := h.Close(ctx)
	took := time.Since(start)
	t.Logf("Close took %v: %v", took.Round(time.Millisecond), err)
	// The limit, the grace after it, and room for a slow machine.
	assert.Less(t, took, limit+1500*time.Millisecond)
	return err
}

// noneOpen waits for the client to give up every connection, for less long than
// a request that nothing cancels takes to give up on its own.
func noneOpen(t *testing.T, servers ...*hanging) {
	t.Helper()
	for _, s := range servers {
		assert.Eventually(t, func() bool { return s.open() == 0 }, 2*time.Second, 10*time.Millisecond,
			"a connection stayed open")
	}
}

func TestCloseKeepsToItsContext(t *testing.T) {
	t.Run("a server that does not answer the end of its session", func(t *testing.T) {
		s := newHanging(t)
		h := listedHub(t, map[string]*hanging{"stuck": s})
		s.hangOn(deletes)
		err := closeSoon(t, h)
		require.ErrorContains(t, err, "not closed in time: stuck")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		noneOpen(t, s)
	})

	t.Run("several servers that answer nothing", func(t *testing.T) {
		servers := map[string]*hanging{}
		for _, name := range []string{"a", "b", "c", "d"} {
			servers[name] = newHanging(t)
		}
		h := listedHub(t, servers)
		for _, s := range servers {
			s.hangOn(every)
		}
		err := closeSoon(t, h)
		require.ErrorContains(t, err, "not closed in time: a, b, c, d")
		for _, s := range servers {
			noneOpen(t, s)
		}
	})

	t.Run("a server that is gone", func(t *testing.T) {
		s := newHanging(t)
		h := listedHub(t, map[string]*hanging{"gone": s})
		s.stop()
		err := closeSoon(t, h)
		require.NoError(t, err)
	})

	t.Run("a call in flight to a server that answers nothing", func(t *testing.T) {
		s := newHanging(t)
		h := listedHub(t, map[string]*hanging{"stuck": s})
		done := make(chan error, 1)
		go func() {
			_, err := h.Call(context.Background(), hub.CallRequest{ID: "stuck__change"})
			done <- err
		}()
		<-s.called
		s.hangOn(every)
		err := closeSoon(t, h)
		require.ErrorContains(t, err, "not closed in time: stuck")
		require.ErrorIs(t, <-done, hub.ErrClosed)
		noneOpen(t, s)
	})

	t.Run("a connect that gets no answer", func(t *testing.T) {
		s := newHanging(t)
		s.hangOn(every)
		hubtest.CheckLeaks(t)
		h, err := hub.New(hub.Options{Name: "test", Version: "1"})
		require.NoError(t, err)
		require.NoError(t, h.SetServers([]hub.Server{{Name: "stuck", URL: s.url}}))
		_, err = h.Search(t.Context(), hub.SearchRequest{Wait: 100 * time.Millisecond})
		require.NoError(t, err)
		_ = closeSoon(t, h) // whether the connect has ended by then is chance
		noneOpen(t, s)
	})

	t.Run("a server that answers is closed in order", func(t *testing.T) {
		s := newHanging(t)
		var ended atomic.Int32
		h := listedHub(t, map[string]*hanging{"well": s})
		s.hangOn(func(r *http.Request) bool {
			if deletes(r) {
				ended.Add(1)
			}
			return false
		})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, h.Close(ctx), "even with a context that has ended")
		assert.Equal(t, int32(1), ended.Load(), "the server is told that the session is over")
		noneOpen(t, s)
	})

	t.Run("a connect cut after the server opened a session", func(t *testing.T) {
		s := newHanging(t)
		handshake := make(chan struct{}, 8)
		var ended atomic.Int32
		s.hangOn(func(r *http.Request) bool {
			if deletes(r) {
				ended.Add(1)
				return false
			}
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if !bytes.Contains(body, []byte(`"notifications/initialized"`)) {
				return false
			}
			handshake <- struct{}{}
			return true
		})
		hubtest.CheckLeaks(t)
		h, err := hub.New(hub.Options{Name: "test", Version: "1"})
		require.NoError(t, err)
		require.NoError(t, h.SetServers([]hub.Server{{Name: "slow", URL: s.url}}))
		_, err = h.Search(t.Context(), hub.SearchRequest{Wait: -1})
		require.NoError(t, err)
		<-handshake
		_ = closeSoon(t, h)
		assert.Equal(t, int32(1), ended.Load(), "the server is told that the session is over")
		noneOpen(t, s)
	})

	t.Run("a connect with no answer and a context that never ends", func(t *testing.T) {
		s := newHanging(t)
		s.hangOn(every)
		hubtest.CheckLeaks(t)
		h, err := hub.New(hub.Options{Name: "test", Version: "1"})
		require.NoError(t, err)
		require.NoError(t, h.SetServers([]hub.Server{{Name: "stuck", URL: s.url}}))
		_, err = h.Search(t.Context(), hub.SearchRequest{Wait: 100 * time.Millisecond})
		require.NoError(t, err)
		start := time.Now()
		require.NoError(t, h.Close(context.Background()))
		assert.Less(t, time.Since(start), 2*time.Second, "nothing is sent that would be waited for")
		noneOpen(t, s)
	})

	t.Run("a replaced server that is slow to end its session", func(t *testing.T) {
		s := newHanging(t)
		h := listedHub(t, map[string]*hanging{"old": s})
		var ended atomic.Int32
		s.hangOn(func(r *http.Request) bool {
			if deletes(r) {
				time.Sleep(1500 * time.Millisecond)
				ended.Add(1)
			}
			return false
		})
		require.NoError(t, h.SetServers(nil))
		require.NoError(t, h.Close(context.Background()))
		assert.Equal(t, int32(1), ended.Load())
		noneOpen(t, s)
	})

	t.Run("a replaced server that does not answer", func(t *testing.T) {
		s := newHanging(t)
		h := listedHub(t, map[string]*hanging{"old": s})
		s.hangOn(every)
		require.NoError(t, h.SetServers(nil))
		err := closeSoon(t, h)
		require.ErrorContains(t, err, "hub: not closed in time: old")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		noneOpen(t, s)
	})
}

// shortGraceHub waits briefly for a server that does not answer, and has read
// the list of the one given.
func shortGraceHub(t *testing.T, o hub.Options, name string, s *hanging) *hub.Hub {
	t.Helper()
	hubtest.CheckLeaks(t)
	o.Name, o.Version, o.Policy = "test", "1", allow
	h, err := hub.New(o)
	require.NoError(t, err)
	hub.SetCloseGrace(h, 300*time.Millisecond)
	require.NoError(t, h.SetServers([]hub.Server{{Name: name, URL: s.url}}))
	_, err = h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	return h
}

func TestCloseReportsOnlyWhatItDidNotClose(t *testing.T) {
	old := newHanging(t)
	failed := make(chan struct{}, 1)
	h := shortGraceHub(t, hub.Options{Log: func(_ hub.Level, msg string, _ ...any) {
		if msg == "a server did not close cleanly" {
			failed <- struct{}{}
		}
	}}, "old", old)
	old.hangOn(every)
	require.NoError(t, h.SetServers(nil))
	<-failed
	old.hangOn(func(*http.Request) bool { return false })
	require.NoError(t, h.SetServers([]hub.Server{{Name: "old", URL: old.url}}))
	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, h.Close(ctx))
}

// With time to spare, it is the connection that gives up, and says which server.
func TestCloseNamesTheServerWhenItsContextLeavesTime(t *testing.T) {
	for name, replaced := range map[string]bool{"in the set": false, "replaced": true} {
		t.Run(name, func(t *testing.T) {
			s := newHanging(t)
			h := shortGraceHub(t, hub.Options{}, "old", s)
			s.hangOn(every)
			if replaced {
				require.NoError(t, h.SetServers(nil))
			}
			err := h.Close(context.Background())
			require.EqualError(t, err, "hub: not closed in time: old")
		})
	}
}

func TestCloseKeepsToItsContextWhenTheLogDoesNotReturn(t *testing.T) {
	s := newHanging(t)
	release := make(chan struct{})
	h := shortGraceHub(t, hub.Options{Log: func(level hub.Level, _ string, _ ...any) {
		if level >= hub.LevelWarn {
			<-release
		}
	}}, "stuck", s)
	t.Cleanup(func() { close(release) }) // before the check for leaks
	s.hangOn(every)

	closed := make(chan error, 1)
	go func() { closed <- closeSoon(t, h) }()
	select {
	case err := <-closed:
		require.ErrorContains(t, err, "not closed in time: stuck")
		require.ErrorContains(t, err, "still running after Close: disconnect;")
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return")
	}
}
