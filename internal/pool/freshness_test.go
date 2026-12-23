package pool

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// memServer is an MCP server over in-memory connections, so synctest can fake
// the time the pool waits.
type memServer struct {
	spec UpstreamSpec
	mcp  *mcp.Server

	status     atomic.Int64 // non-zero: answer every request with it
	retryAfter atomic.Value // string
	requests   atomic.Int64
	lists      atomic.Int64
	empty      atomic.Int64 // tools/list answers that are still empty
	hidden     atomic.Bool  // hide "late" from tools/list

	release chan struct{} // closed: "hold" answers
}

type memListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *memListener) Addr() net.Addr { return &net.UnixAddr{Name: "mem"} }

func (l *memListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
		return nil, errors.New("server gone")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// newMemServer must be called inside the synctest bubble, before the pool.
// A stateless one speaks 2026-07-28; the other keeps a session, as before it.
func newMemServer(t *testing.T, name string, stateless ...bool) *memServer {
	t.Helper()
	m := &memServer{
		mcp:     mcp.NewServer(&mcp.Implementation{Name: name, Version: "1"}, nil),
		release: make(chan struct{}),
	}
	m.addTool("echo")
	mcp.AddTool(m.mcp, &mcp.Tool{Name: "hold"}, func(ctx context.Context, req *mcp.CallToolRequest, _ map[string]any) (*mcp.CallToolResult, any, error) {
		if token := req.Params.GetProgressToken(); token != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{ProgressToken: token, Progress: 1})
		}
		select {
		case <-m.release:
		case <-ctx.Done():
		}
		return &mcp.CallToolResult{}, nil, nil
	})
	m.mcp.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			list, ok := res.(*mcp.ListToolsResult)
			if !ok {
				return res, err
			}
			m.lists.Add(1)
			cp := *list
			// An hour in go-sdk's own cache, unless the pool turns it off.
			cp.TTLMs = int(time.Hour / time.Millisecond)
			cp.Tools = nil
			if m.empty.Add(-1) >= 0 {
				cp.Tools = []*mcp.Tool{}
				return &cp, err
			}
			for _, tool := range list.Tools {
				if tool.Name != "late" || !m.hidden.Load() {
					cp.Tools = append(cp.Tools, tool)
				}
			}
			return &cp, err
		}
	})

	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return m.mcp },
		&mcp.StreamableHTTPOptions{Stateless: slices.Contains(stateless, true)})
	listener := &memListener{conns: make(chan net.Conn), done: make(chan struct{})}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.requests.Add(1)
		if code := m.status.Load(); code != 0 {
			if v, _ := m.retryAfter.Load().(string); v != "" {
				w.Header().Set("Retry-After", v)
			}
			w.WriteHeader(int(code))
			return
		}
		handler.ServeHTTP(w, r)
	})}
	go func() { _ = server.Serve(listener) }()
	transport := &http.Transport{DialContext: listener.dial}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = server.Close()
		for session := range m.mcp.Sessions() {
			_ = session.Close()
		}
	})
	m.spec = UpstreamSpec{Name: name, Transport: TransportHTTP, URL: "http://127.0.0.1/mcp", RoundTripper: transport}
	return m
}

func (m *memServer) addTool(name string) {
	mcp.AddTool(m.mcp, &mcp.Tool{Name: name}, func(context.Context, *mcp.CallToolRequest, map[string]any) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{}, nil, nil
	})
}

func newMemPool(t *testing.T, opts Options) *Pool {
	t.Helper()
	p := New(opts)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = p.Close(ctx)
	})
	return p
}

func acquire(t *testing.T, p *Pool, m *memServer) *Upstream {
	t.Helper()
	u, err := p.Acquire(t.Context(), "", "", m.spec)
	require.NoError(t, err)
	return u
}

func toolNames(t *testing.T, u *Upstream) []string {
	t.Helper()
	tools, err := u.FreshTools(t.Context())
	require.NoError(t, err)
	names := []string{}
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

var protocols = map[string]bool{"2025-11-25": false, "2026-07-28": true}

func TestFreshToolsReadsAnOldListAgain(t *testing.T) {
	for version, stateless := range protocols {
		t.Run(version, func(t *testing.T) { testOldListIsReadAgain(t, version, stateless) })
	}
}

func testOldListIsReadAgain(t *testing.T, version string, stateless bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a", stateless)
		m.addTool("late")
		m.hidden.Store(true)
		u := acquire(t, newMemPool(t, Options{Fresh: 10 * time.Minute}), m)
		require.Equal(t, version, u.ProtocolVersion())
		first := u.Listed()
		m.hidden.Store(false) // no list_changed notice for this

		time.Sleep(10*time.Minute - time.Second)
		assert.NotContains(t, toolNames(t, u), "late")
		assert.EqualValues(t, 1, m.lists.Load())

		time.Sleep(time.Second)
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() { assert.Contains(t, toolNames(t, u), "late") })
		}
		wg.Wait()
		assert.EqualValues(t, 2, m.lists.Load(), "one read for all callers, past go-sdk's cache")
		assert.Equal(t, 10*time.Minute, u.Listed().Sub(first))
	})
}

func TestFreshToolsReadsAfterListChanged(t *testing.T) {
	for _, stateless := range protocols {
		testListChanged(t, stateless)
	}
}

func testListChanged(t *testing.T, stateless bool) {
	t.Helper()
	for _, fresh := range []time.Duration{0, time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			m := newMemServer(t, "a", stateless)
			u := acquire(t, newMemPool(t, Options{Fresh: fresh}), m)
			synctest.Wait()

			m.addTool("late")
			time.Sleep(time.Second)
			synctest.Wait()

			if fresh == 0 {
				time.Sleep(24 * time.Hour)
				assert.NotContains(t, toolNames(t, u), "late", "off keeps the first list")
				assert.EqualValues(t, 1, m.lists.Load())
				return
			}
			assert.Contains(t, toolNames(t, u), "late")
			assert.EqualValues(t, 2, m.lists.Load())
			toolNames(t, u)
			assert.EqualValues(t, 2, m.lists.Load(), "one notice is one read")
		})
	}
}

func TestEmptyFirstListIsReadAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.empty.Store(1)
		start := time.Now()
		u := acquire(t, newMemPool(t, Options{}), m)
		assert.Equal(t, emptyListWait, time.Since(start))
		assert.Contains(t, toolNames(t, u), "echo")
		assert.EqualValues(t, 2, m.lists.Load())
	})
}

func TestEmptyListIsNeverFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.empty.Store(3)
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		assert.Empty(t, u.Tools(), "believed after two reads")
		assert.Empty(t, toolNames(t, u))
		assert.Contains(t, toolNames(t, u), "echo")
		assert.EqualValues(t, 4, m.lists.Load())
		toolNames(t, u)
		assert.EqualValues(t, 4, m.lists.Load())
	})
}

func TestFailedConnectsBackOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.status.Store(http.StatusInternalServerError)
		p := newMemPool(t, Options{RetryMax: 8 * time.Second})
		try := func() error {
			_, err := p.Acquire(t.Context(), "", "", m.spec)
			return err
		}

		for _, step := range []time.Duration{1, 2, 4, 8, 8, 8} {
			step *= time.Second
			before := m.requests.Load()
			err := try()
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrBackingOff)
			assert.Greater(t, m.requests.Load(), before)
			wait := time.Until(p.NextTry("a"))
			assert.GreaterOrEqual(t, wait, step/2)
			assert.LessOrEqual(t, wait, step)

			before = m.requests.Load()
			time.Sleep(wait - time.Millisecond)
			require.ErrorIs(t, try(), ErrBackingOff)
			assert.Equal(t, before, m.requests.Load(), "nothing is sent while waiting")
			time.Sleep(time.Millisecond)
		}

		// Success starts the count again.
		m.status.Store(0)
		u := acquire(t, p, m)
		require.NoError(t, u.Close())
		m.status.Store(http.StatusInternalServerError)
		require.Error(t, try())
		assert.LessOrEqual(t, time.Until(p.NextTry("a")), time.Second)

		// So does another spec, and eviction.
		other := m.spec
		other.MaxInflight = 2
		_, err := p.Acquire(t.Context(), "", "", other)
		require.NotErrorIs(t, err, ErrBackingOff)
		require.NoError(t, p.EvictSharedIfSpec(t.Context(), "a", other))
		assert.Zero(t, p.NextTry("a"))
		require.Error(t, try())
		require.NoError(t, p.EvictShared(t.Context(), "a"))
		assert.Zero(t, p.NextTry("a"))
	})
}

func TestBackOffHonoursRetryAfter(t *testing.T) {
	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		synctest.Test(t, func(t *testing.T) {
			m := newMemServer(t, "a")
			m.status.Store(int64(code))
			m.retryAfter.Store("120")
			p := newMemPool(t, Options{RetryMax: 5 * time.Second})
			_, err := p.Acquire(t.Context(), "", "", m.spec)
			require.Error(t, err)
			wait := time.Until(p.NextTry("a"))
			assert.GreaterOrEqual(t, wait, 120*time.Second)
			assert.LessOrEqual(t, wait, 150*time.Second)
		})
	}
}

func TestNoBackOff(t *testing.T) {
	for name, tc := range map[string]struct {
		retryMax time.Duration
		status   int
	}{
		"off":             {0, http.StatusInternalServerError},
		"sign-in refused": {time.Minute, http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMemServer(t, "a")
				m.status.Store(int64(tc.status))
				p := newMemPool(t, Options{RetryMax: tc.retryMax})
				for range 3 {
					before := m.requests.Load()
					_, err := p.Acquire(t.Context(), "", "", m.spec)
					require.Error(t, err)
					require.NotErrorIs(t, err, ErrBackingOff)
					assert.Greater(t, m.requests.Load(), before)
					assert.Equal(t, tc.status == http.StatusUnauthorized, errors.Is(err, auth.ErrAuthRequired))
				}
				assert.Zero(t, p.NextTry("a"))
			})
		})
	}
}

func TestRetryWait(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 50 {
		seen[retryWait(4, time.Minute, 0)] = true
		long := retryWait(1, time.Second, 48*time.Hour)
		assert.GreaterOrEqual(t, long, maxAskedWait)
		assert.LessOrEqual(t, long, maxAskedWait*5/4)
	}
	assert.Greater(t, len(seen), 40, "waits are spread")
	assert.LessOrEqual(t, retryWait(1000, time.Minute, 0), time.Minute)

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, 30*time.Second, retryAfter(now.Add(30*time.Second).Format(http.TimeFormat), now))
	assert.Equal(t, 7*time.Second, retryAfter("7", now))
	assert.Zero(t, retryAfter("soon", now))
}

type closeResult struct {
	err  error
	took time.Duration
}

func closeAsync(p *Pool, limit time.Duration) <-chan closeResult {
	out := make(chan closeResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		start := time.Now()
		err := p.Close(ctx)
		out <- closeResult{err, time.Since(start)}
	}()
	return out
}

func callAsync(u *Upstream, sink ProgressSink) <-chan error {
	out := make(chan error, 1)
	go func() {
		_, err := u.CallToolWithProgress(context.Background(), "hold", json.RawMessage(`{}`), sink)
		out <- err
	}()
	return out
}

func TestDrainingCloseLetsACallFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{DrainOnClose: true})
		u := acquire(t, p, m)
		call := callAsync(u, nil)
		synctest.Wait()

		closed := closeAsync(p, time.Minute)
		synctest.Wait()
		_, err := u.CallTool(t.Context(), "echo", nil)
		require.ErrorIs(t, err, ErrPoolClosed)
		_, err = u.RefreshTools(t.Context())
		require.ErrorIs(t, err, ErrPoolClosed)
		_, err = p.Acquire(t.Context(), "", "", m.spec)
		require.ErrorIs(t, err, ErrPoolClosed)

		time.Sleep(10 * time.Second)
		assert.Empty(t, closed, "Close waits for the call")
		close(m.release)
		require.NoError(t, <-call)
		res := <-closed
		require.NoError(t, res.err)
		assert.Equal(t, 10*time.Second, res.took)
	})
}

func TestDrainingCloseCancelsAtItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{DrainOnClose: true})
		u := acquire(t, p, m)
		call := callAsync(u, nil)
		synctest.Wait()

		res := <-closeAsync(p, 5*time.Second)
		require.ErrorIs(t, <-call, ErrPoolClosed)
		require.NoError(t, res.err)
		assert.Equal(t, 5*time.Second+cancelFlush, res.took)
		// synctest fails the test if a goroutine of the pool is still running.
	})
}

func TestDrainingCloseNamesAStuckCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{DrainOnClose: true})
		u := acquire(t, p, m)
		stuck := make(chan struct{})
		call := callAsync(u, func(context.Context, ProgressUpdate) { <-stuck })
		synctest.Wait()

		res := <-closeAsync(p, time.Second)
		require.ErrorContains(t, res.err, "still running after close: progress callback of a")
		assert.LessOrEqual(t, res.took, time.Second+closeGrace)
		require.ErrorIs(t, <-call, ErrPoolClosed)
		close(stuck)
	})
}

func TestAPanicFailsOnlyItsServer(t *testing.T) {
	for _, where := range []string{"progress callback", "event callback", "connect"} {
		t.Run(where, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := newMemServer(t, "a"), newMemServer(t, "b")
				close(a.release)
				logs := &syncBuffer{}
				opts := Options{
					Logger: slog.New(slog.NewTextHandler(logs, nil)),
					// A panic while the connection is being set up.
					OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
						panic("secret-from-the-server")
					},
				}
				if where == "event callback" {
					opts.Events = &UpstreamEventCallbacks{OnToolListChanged: func(server, _ string) {
						if server == "a" {
							panic("secret-from-the-server")
						}
					}}
				}
				p := newMemPool(t, opts)
				other := acquire(t, p, b)

				var first *Upstream
				switch where {
				case "connect":
					spec := a.spec
					spec.Auth = AuthOAuth
					_, err := p.Acquire(t.Context(), "", "", spec)
					require.ErrorIs(t, err, errPanicked)
				case "event callback":
					first = acquire(t, p, a)
					synctest.Wait()
					a.addTool("late")
					time.Sleep(time.Second)
				case "progress callback":
					first = acquire(t, p, a)
					require.NoError(t, <-callAsync(first, func(context.Context, ProgressUpdate) { panic("secret-from-the-server") }))
				}
				synctest.Wait()

				if first != nil {
					assert.False(t, first.Healthy())
				}
				next := acquire(t, p, a)
				assert.NotSame(t, first, next)
				_, err := next.CallTool(t.Context(), "echo", nil)
				require.NoError(t, err)
				_, err = other.CallTool(t.Context(), "echo", nil)
				require.NoError(t, err)

				out := logs.String()
				assert.Contains(t, out, "recovered from a panic")
				assert.Contains(t, out, "server=a task=")
				assert.Contains(t, out, "goroutine ")
				assert.NotContains(t, out, "secret-from-the-server")
			})
		})
	}
}
