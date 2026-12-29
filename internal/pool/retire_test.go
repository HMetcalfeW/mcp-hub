package pool

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// forgetfulServer is a Streamable HTTP server whose tool "hold" answers once
// release is closed, and which can forget a session while a call runs on it.
type forgetfulServer struct {
	*httptest.Server
	holding    chan struct{} // receives as a call of "hold" starts
	release    chan struct{}
	forgotten  atomic.Value // the session ID it no longer knows
	hangDelete atomic.Bool  // no answer to the end of that session
}

// newForgetfulPool returns a pool, a server for it and what releases the held
// call. It is released before the pool closes, which would wait for it.
func newForgetfulPool(t *testing.T, opts Options) (*Pool, *forgetfulServer, func()) {
	t.Helper()
	s := &forgetfulServer{holding: make(chan struct{}, 1), release: make(chan struct{})}
	server := newTestHTTPMCPServer(nil)
	server.AddTool(&mcp.Tool{Name: "hold", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			s.holding <- struct{}{}
			<-s.release
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "held"}}}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s.Server = newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sid := r.Header.Get(mcpSessionIDHeader); sid == "" || sid != s.forgotten.Load() {
			handler.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete && s.hangDelete.Load() {
			<-r.Context().Done()
			return
		}
		// Said in JSON-RPC, which go-sdk takes to be about this request alone:
		// the connection and the other calls on it go on.
		var request struct{ ID json.RawMessage }
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"session not found"}}`,
			cmp.Or(string(request.ID), "null"))
	}))
	p := newTestPool(t, opts)
	answer := sync.OnceFunc(func() { close(s.release) })
	t.Cleanup(answer)
	return p, s, answer
}

type answered struct {
	res *mcp.CallToolResult
	err error
}

func startCallTool(u *Upstream, tool string) <-chan answered {
	out := make(chan answered, 1)
	go func() {
		res, err := u.CallTool(context.Background(), tool, nil)
		out <- answered{res, err}
	}()
	return out
}

func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("still waiting for %s", what)
		var none T
		return none
	}
}

func acquireWithin(t *testing.T, p *Pool, spec UpstreamSpec) *Upstream {
	t.Helper()
	type acquired struct {
		u   *Upstream
		err error
	}
	out := make(chan acquired, 1)
	go func() {
		u, err := p.Acquire(context.Background(), "s", "", spec)
		out <- acquired{u, err}
	}()
	got := within(t, out, "a connection")
	require.NoError(t, got.err)
	return got.u
}

// loseSessionUnderACall leaves one call running on a connection whose session
// the server has forgotten, and has a second call find that out.
func loseSessionUnderACall(t *testing.T, p *Pool, s *forgetfulServer, scope string) (
	spec UpstreamSpec, old *Upstream, held, finder <-chan answered,
) {
	t.Helper()
	spec = UpstreamSpec{Name: "held", Transport: TransportHTTP, URL: s.URL, Scope: scope}
	old = acquireWithin(t, p, spec)
	held = startCallTool(old, "hold")
	within(t, s.holding, "the call to hold")
	s.forgotten.Store(old.session.ID())
	finder = startCallTool(old, "ping_tool")
	within(t, old.done, "the lost session to be noticed")
	return spec, old, held, finder
}

func TestALostHTTPSessionIsReplacedWhileACallRuns(t *testing.T) {
	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			var logs syncBuffer
			p, s, answer := newForgetfulPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			spec, old, held, finder := loseSessionUnderACall(t, p, s, scope)

			fresh := acquireWithin(t, p, spec)
			require.NotSame(t, old, fresh)
			res := within(t, startCallTool(fresh, "ping_tool"), "an answer on the new connection")
			require.NoError(t, res.err)
			require.ErrorIs(t, within(t, finder, "the call that found the session gone").err, ErrSessionReset)
			assert.Empty(t, held, "the old call still runs")

			answer()
			first := within(t, held, "the old call")
			require.NoError(t, first.err)
			assert.Equal(t, "held", first.res.Content[0].(*mcp.TextContent).Text)
			// The old connection then ends on its own, and the loss is logged
			// though the upstream was closed by then.
			require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
			assert.Equal(t, 1, strings.Count(logs.String(), "upstream exited unexpectedly"))
		})
	}
}

// Pool.Close knows of a connection that is closing in the background, though the
// pool's maps hold another one by then.
func TestCloseWaitsForAReplacedConnection(t *testing.T) {
	startClose := func(p *Pool, limit time.Duration) <-chan error {
		out := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), limit)
			defer cancel()
			out <- p.Close(ctx)
		}()
		return out
	}
	replaced := func(t *testing.T) (*Pool, *forgetfulServer, func(), *Upstream, <-chan answered) {
		t.Helper()
		p, s, answer := newForgetfulPool(t, Options{})
		spec, old, held, finder := loseSessionUnderACall(t, p, s, ScopeShared)
		acquireWithin(t, p, spec)
		require.ErrorIs(t, within(t, finder, "the call that found the session gone").err, ErrSessionReset)
		return p, s, answer, old, held
	}

	t.Run("its call finishes within the limit", func(t *testing.T) {
		p, _, answer, old, held := replaced(t)
		closed := startClose(p, time.Minute)
		within(t, old.gate.stop, "Close to reach the old connection")
		assert.Empty(t, closed)

		answer()
		require.NoError(t, within(t, held, "the old call").err)
		require.NoError(t, within(t, closed, "Close"))
		assert.True(t, old.quiet())
		requireNoLeak(t)
	})

	t.Run("its call is cancelled past the limit", func(t *testing.T) {
		p, _, _, old, held := replaced(t)

		require.NoError(t, within(t, startClose(p, 100*time.Millisecond), "Close"))
		require.ErrorIs(t, within(t, held, "the old call").err, ErrPoolClosed)
		assert.True(t, old.quiet())
		requireNoLeak(t)
	})

	t.Run("it is named if it does not end", func(t *testing.T) {
		p, s, _, old, held := replaced(t)
		s.hangDelete.Store(true)

		err := within(t, startClose(p, 100*time.Millisecond), "Close")
		require.ErrorIs(t, err, ErrNotClosed)
		require.ErrorContains(t, err, "not closed in time: held")
		require.Error(t, within(t, held, "the old call").err)
		require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
		requireNoLeak(t)
	})
}

// Another connection starting at that moment would drop a quiet one, and Close
// would not know of the close still to run.
func TestAReplacedConnectionIsNotQuietBeforeItsCloseBegins(t *testing.T) {
	// With one processor the close does not begin until this goroutine waits.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	p, s, _ := newForgetfulPool(t, Options{})
	u := acquireWithin(t, p, UpstreamSpec{Name: "held", Transport: TransportHTTP, URL: s.URL, Scope: ScopeShared})
	require.NoError(t, u.session.Close())
	<-u.monDone
	require.True(t, u.quiet(), "nothing but the close can keep it")

	u.retire()
	assert.False(t, u.quiet())
	require.Eventually(t, u.quiet, 5*time.Second, time.Millisecond)
}

// Two processes of one command server can fight over files or ports.
func TestACommandServerEndsBeforeItsReplacementStarts(t *testing.T) {
	p := newTestPool(t, Options{TerminateDuration: time.Second})
	dir := t.TempDir()
	// The held call is never answered: it ends with its process.
	answer, begin, starts := filepath.Join(dir, "answer"), filepath.Join(dir, "begin"), filepath.Join(dir, "starts")
	exists := func(path string) func() bool {
		return func() bool {
			_, err := os.Stat(path)
			return err == nil
		}
	}
	old := acquireWithin(t, p, mockSpec(t, "one", ScopeShared, "slow"))
	held := make(chan error, 1)
	go func() {
		_, err := old.CallTool(context.Background(), "sleep", json.RawMessage(fmt.Sprintf(`{"until":%q}`, answer)))
		held <- err
	}()
	require.Eventually(t, exists(answer+".entered"), 5*time.Second, time.Millisecond)

	// The replacement notes that it has started, then waits to go on.
	spec := mockSpec(t, "one", ScopeShared, "normal", "--starts-file", starts, "--start-after", begin)
	replaced := make(chan error, 1)
	go func() {
		_, err := p.Acquire(context.Background(), "s", "", spec)
		replaced <- err
	}()
	require.Eventually(t, exists(starts), 10*time.Second, time.Millisecond)

	assert.True(t, testutil.ProcessGone(old.pgid), "the old process still runs beside the new one")
	require.NoError(t, os.WriteFile(begin, nil, 0o600))
	require.NoError(t, within(t, replaced, "the replacement"))
	require.Error(t, within(t, held, "the old call"))
}
