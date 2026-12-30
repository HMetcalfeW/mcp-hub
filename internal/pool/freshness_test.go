package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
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
	noStream   atomic.Bool  // answer the event stream with 405
	badStream  atomic.Bool  // answer the event stream with 502
	notify     atomic.Bool  // report a change during every tools/list
	failAgain  atomic.Bool  // fail every tools/list but the first

	release chan struct{}         // closed: "hold" answers
	stall   atomic.Pointer[stall] // holds back tools/list answers
	drop    func()                // cuts every connection
}

type stall struct {
	open chan struct{}
	err  error
}

type memListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once

	mu       sync.Mutex
	accepted []net.Conn
}

func (l *memListener) drop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.accepted {
		_ = c.Close()
	}
	l.accepted = nil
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
		l.mu.Lock()
		l.accepted = append(l.accepted, server)
		l.mu.Unlock()
		return client, nil
	case <-l.done:
		return nil, errors.New("server gone")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var memServers atomic.Int64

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
			if m.lists.Add(1) > 1 && m.failAgain.Load() {
				return nil, errors.New("still starting")
			}
			if m.notify.Load() {
				m.addTool("echo")
				time.Sleep(time.Second) // for the notice to arrive first
			}
			// The answer is already made: what changes from here on is not in it.
			if st := m.stall.Load(); st != nil {
				<-st.open
				if st.err != nil {
					return nil, st.err
				}
			}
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
		if m.badStream.Load() && r.Method == http.MethodGet {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if m.noStream.Load() && r.Method == http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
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
	m.drop = listener.drop
	transport := &http.Transport{DialContext: listener.dial}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = server.Close()
		for session := range m.mcp.Sessions() {
			_ = session.Close()
		}
	})
	// Its own URL: a transport can get the address of an earlier test's, and
	// emptyServers would take the one server for the other.
	url := fmt.Sprintf("http://127.0.0.1/mcp/%d", memServers.Add(1))
	m.spec = UpstreamSpec{Name: name, Transport: TransportHTTP, URL: url, RoundTripper: transport}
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
	return names(tools)
}

func names(tools []*mcp.Tool) []string {
	out := []string{}
	for _, tool := range tools {
		out = append(out, tool.Name)
	}
	return out
}

func freshAsync(t *testing.T, u *Upstream) <-chan []string {
	t.Helper()
	out := make(chan []string, 1)
	go func() {
		tools, err := u.FreshTools(context.Background())
		assert.NoError(t, err)
		out <- names(tools)
	}()
	return out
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
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		for range 20 {
			wg.Go(func() {
				tools, err := u.FreshTools(context.Background())
				if assert.NoError(t, err) {
					assert.Contains(t, names(tools), "late")
				}
			})
		}
		synctest.Wait() // all of them are waiting on the one read
		close(st.open)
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
	for _, fresh := range []time.Duration{-1, time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			m := newMemServer(t, "a", stateless)
			u := acquire(t, newMemPool(t, Options{Fresh: fresh}), m)
			synctest.Wait()

			m.addTool("late")
			time.Sleep(time.Second)
			synctest.Wait()

			if fresh < 0 {
				time.Sleep(24 * time.Hour)
				assert.NotContains(t, toolNames(t, u), "late", "a negative Fresh keeps the first list")
				assert.EqualValues(t, 1, m.lists.Load())
				return
			}
			assert.Contains(t, toolNames(t, u), "late")
			assert.EqualValues(t, 2, m.lists.Load())
			time.Sleep(time.Second)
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

func TestEmptyListIsBelievedAfterTwoReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.empty.Store(2)
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		time.Sleep(time.Second)
		assert.Empty(t, toolNames(t, u))
		assert.EqualValues(t, 2, m.lists.Load())
	})
}

// The daemon lists a server through a pool of its own before the first call.
func TestAnEmptyServerIsWaitedForOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.empty.Store(100)
		start := time.Now()
		first := newMemPool(t, Options{})
		acquire(t, first, m)
		require.NoError(t, first.Close(t.Context()))
		acquire(t, newMemPool(t, Options{}), m)
		assert.Equal(t, emptyListWait, time.Since(start))
		assert.EqualValues(t, 3, m.lists.Load())

		time.Sleep(emptyRemembered)
		start = time.Now()
		acquire(t, newMemPool(t, Options{}), m)
		assert.Equal(t, emptyListWait, time.Since(start), "not remembered for ever")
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

		// So does another spec; eviction keeps the wait.
		other := m.spec
		other.MaxInflight = 2
		_, err := p.Acquire(t.Context(), "", "", other)
		require.NotErrorIs(t, err, ErrBackingOff)
		require.Error(t, err)
		require.NoError(t, p.EvictSharedIfSpec(t.Context(), "a", other))
		assert.NotZero(t, p.NextTry("a"))
		require.NoError(t, p.EvictShared(t.Context(), "a"))
		assert.NotZero(t, p.NextTry("a"))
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
			assert.GreaterOrEqual(t, wait, 4*time.Second, "as long as RetryMax allows")
			assert.LessOrEqual(t, wait, 5*time.Second)
		})
	}
}

func TestNoBackOff(t *testing.T) {
	for name, tc := range map[string]struct {
		retryMax time.Duration
		status   int
	}{
		"forbidden":       {time.Minute, http.StatusForbidden},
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
					assert.Equal(t, tc.status == http.StatusForbidden, errors.Is(err, auth.ErrForbidden))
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
		asked := retryWait(1, time.Hour, 2*time.Minute)
		assert.GreaterOrEqual(t, asked, 2*time.Minute)
		assert.LessOrEqual(t, asked, 150*time.Second)
		assert.LessOrEqual(t, retryWait(1, 5*time.Minute, 70*time.Minute), 5*time.Minute)
	}
	assert.Greater(t, len(seen), 40, "waits are spread")
	assert.LessOrEqual(t, retryWait(1000, time.Minute, 0), time.Minute)

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, 30*time.Second, retryAfter(now.Add(30*time.Second).Format(http.TimeFormat), now))
	assert.Equal(t, 7*time.Second, retryAfter("7", now))
	assert.Greater(t, retryAfter("2147483648", now), 24*time.Hour)
	assert.Greater(t, retryAfter("99999999999999999999", now), 24*time.Hour)
	assert.Zero(t, retryAfter("-99999999999999999999", now))
	assert.Zero(t, retryAfter("soon", now))
}

// A change reported during a read makes it read again, for whoever waits.
func TestFreshToolsAfterANoticeDoesNotTakeAnOlderRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		synctest.Wait()
		time.Sleep(time.Hour)
		synctest.Wait()

		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		first := freshAsync(t, u)
		synctest.Wait()

		m.stall.Store(nil)
		m.addTool("late")
		time.Sleep(time.Second)
		synctest.Wait()
		second := freshAsync(t, u)
		synctest.Wait()

		close(st.open)
		assert.Contains(t, <-first, "late")
		assert.Contains(t, <-second, "late")
		// One for the connect, the stale one, and again; the second caller reads
		// once more if the first is done before it wakes.
		assert.Contains(t, []int64{3, 4}, m.lists.Load())
	})
}

// 4: one read at a time, and everyone who waited gets its failure.
func TestFreshToolsSharesAFailedRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		time.Sleep(time.Hour)
		st := &stall{open: make(chan struct{}), err: errors.New("broken")}
		m.stall.Store(st)

		var failed atomic.Int64
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if _, err := u.FreshTools(t.Context()); err != nil {
					// Also who waited for another's read, and sent nothing.
					if posted, _, _ := TraceOf(err, &Trace{}).Result(); posted {
						failed.Add(1)
					}
				}
			})
		}
		synctest.Wait()
		close(st.open)
		wg.Wait()
		assert.EqualValues(t, 50, failed.Load(), "each failed, and can say what the read met")
		assert.EqualValues(t, 2, m.lists.Load())
	})
}

// 4: a caller that gives up does not fail the others.
func TestFreshToolsReadOutlivesTheCallerThatStartedIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		time.Sleep(time.Hour)
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)

		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan error, 1)
		go func() {
			_, err := u.FreshTools(ctx)
			first <- err
		}()
		synctest.Wait()
		second := freshAsync(t, u)
		synctest.Wait()

		m.stall.Store(nil)
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		assert.Contains(t, <-second, "echo")
		close(st.open)
	})
}

// 5: the age is taken from wall time, and a clock that went back is not trusted.
func TestListAgeUsesWallTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		var offset atomic.Int64
		u := acquire(t, newMemPool(t, Options{
			Fresh: time.Hour,
			Now:   func() time.Time { return time.Now().Add(time.Duration(offset.Load())) },
		}), m)
		time.Sleep(time.Second)
		toolNames(t, u)
		require.EqualValues(t, 1, m.lists.Load())

		offset.Store(int64(-24 * time.Hour))
		toolNames(t, u)
		assert.EqualValues(t, 2, m.lists.Load())
	})

	// Outside the bubble time.Now has a monotonic reading, which stops in sleep.
	m := newMemServer(t, "wall")
	listed := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m).Listed()
	assert.Equal(t, listed.Round(0), listed)
}

// 6: on 2026-07-28 the notices end with the request that carries them.
func TestALostListenStreamIsNotTrusted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a", true)
		logs := &syncBuffer{}
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour, Logger: slog.New(slog.NewTextHandler(logs, nil))}), m)
		synctest.Wait()
		require.False(t, u.EventStreamLost())

		m.drop()
		time.Sleep(time.Second)
		synctest.Wait()
		m.addTool("late")
		assert.True(t, u.EventStreamLost())
		assert.Contains(t, toolNames(t, u), "late")
		assert.Contains(t, logs.String(), "event stream not received")
	})
}

// A server does not repeat what it sent while the stream was away.
func TestAChangeMadeWhileTheStreamWasAwayIsRead(t *testing.T) {
	for _, fresh := range []time.Duration{0, time.Hour} {
		testChangeInAGap(t, fresh)
	}
}

func testChangeInAGap(t *testing.T, fresh time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: fresh}), m)
		time.Sleep(time.Minute)
		require.False(t, u.EventStreamLost())

		m.drop()
		synctest.Wait()
		m.addTool("late")
		time.Sleep(time.Minute)
		synctest.Wait()

		require.False(t, u.EventStreamLost(), "the stream is back")
		assert.Contains(t, toolNames(t, u), "late")
		reads := m.lists.Load()
		time.Sleep(time.Second)
		toolNames(t, u)
		assert.Equal(t, reads, m.lists.Load(), "one gap is one read")
	})
}

func TestAServerThatAlwaysReportsAChangeIsReadThreeTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		time.Sleep(time.Hour)
		m.notify.Store(true)
		_, err := u.FreshTools(t.Context())
		require.ErrorIs(t, err, ErrListChanged)
		assert.NotEmpty(t, u.Tools(), "the list is still there to show")
		assert.EqualValues(t, 1+maxReads, m.lists.Load())
	})
}

// A notice that arrives during a read is not covered by that read.
func TestANoticeDuringAReadLeavesTheListStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		time.Sleep(time.Second)
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		read := make(chan error, 1)
		go func() {
			_, err := u.RefreshTools(context.Background())
			read <- err
		}()
		synctest.Wait()

		m.stall.Store(nil)
		m.addTool("late")
		time.Sleep(time.Second)
		synctest.Wait()
		close(st.open)
		require.NoError(t, <-read)
		assert.Contains(t, toolNames(t, u), "late")
	})
}

// Some clocks are coarse: two uses can fall on one tick.
func TestUsesOnOneClockTickReadOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a", true)
		tick := time.Now()
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour, Now: func() time.Time { return tick }}), m)
		toolNames(t, u)
		assert.EqualValues(t, 1, m.lists.Load())

		synctest.Wait() // for the event stream to be open
		m.drop()
		time.Sleep(time.Second)
		synctest.Wait()
		for range 3 {
			toolNames(t, u)
			_, err := u.FreshLists(t.Context())
			require.NoError(t, err)
		}
		assert.EqualValues(t, 2, m.lists.Load(), "the loss is one read, which the two share")
	})
}

func TestCloseRefusesACallStillWaitingForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.spec.MaxInflight = 1
		p := newMemPool(t, Options{})
		u := acquire(t, p, m)
		running := callAsync(u, nil)
		synctest.Wait()
		queued := callAsync(u, nil)
		synctest.Wait()

		closed := closeAsync(p, time.Minute)
		synctest.Wait()
		require.Len(t, queued, 1, "refused while the first call still runs")
		require.ErrorIs(t, <-queued, ErrPoolClosed)
		close(m.release)
		require.NoError(t, <-running)
		require.NoError(t, (<-closed).err)
	})
}

func TestAChangeWhileACallWaitsForASlotStopsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.spec.MaxInflight = 1
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		running := callAsync(u, nil)
		synctest.Wait()
		queued := callAsync(u, nil)
		synctest.Wait()

		m.addTool("late")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		toolNames(t, u) // another caller reading it again does not help this one
		close(m.release)
		require.NoError(t, <-running)
		require.ErrorIs(t, <-queued, ErrListChanged)

		toolNames(t, u)
		require.NoError(t, <-callAsync(u, nil), "a list read since is good to call on")
	})
}

func TestAChangeAfterTheListWasReadStopsTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		time.Sleep(time.Second)
		toolNames(t, u)

		m.addTool("late")
		time.Sleep(time.Second)
		synctest.Wait()
		_, err := u.CallTool(t.Context(), "echo", nil)
		require.ErrorIs(t, err, ErrListChanged)
		require.ErrorContains(t, err, "read the tool again and retry")

		toolNames(t, u)
		_, err = u.CallTool(t.Context(), "echo", nil)
		require.NoError(t, err)
	})
}

// Unset is DefaultFresh, in which a gap in the stream counts as a change.
func TestByDefaultAGapStopsAQueuedCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.spec.MaxInflight = 1
		u := acquire(t, newMemPool(t, Options{}), m)
		time.Sleep(time.Minute)
		running := callAsync(u, nil)
		synctest.Wait()
		queued := callAsync(u, nil)
		synctest.Wait()

		// What the stream counts when it comes back. Cutting it here would cut
		// the running call too.
		u.httpObserver.streamOpened.Add(1)
		close(m.release)
		require.NoError(t, <-running)
		require.ErrorIs(t, <-queued, ErrListChanged)
	})
}

func TestAWaiterLeavesWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		time.Sleep(time.Hour)
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		first := freshAsync(t, u)
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := u.FreshTools(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, time.Second, time.Since(start))
		close(st.open)
		<-first
	})
}

func TestAFailedUpstreamIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
		u := acquire(t, p, m)
		running := callAsync(u, nil)
		synctest.Wait()
		u.fail()
		// Close does not forget it, though it has left the pool's maps.
		_ = acquire(t, p, m)
		closed := closeAsync(p, time.Second)
		synctest.Wait()
		close(m.release)
		assert.Len(t, []error{<-running}, 1) // how it ends is not the point
		<-closed
		assert.True(t, u.closed.Load())
		require.Error(t, u.session.Ping(t.Context(), nil), "the session is closed")
	})
}

func TestAPanicClosesTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{}), m)
		require.NoError(t, u.session.Ping(t.Context(), nil))
		u.fail()
		synctest.Wait()
		require.Error(t, u.session.Ping(t.Context(), nil))
	})
}

type panicOn string

func (p panicOn) Write(line []byte) (int, error) {
	if strings.Contains(string(line), string(p)) {
		panic("boom")
	}
	return len(line), nil
}

func TestAPanicInTheMonitorFailsTheUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		logger := slog.New(slog.NewTextHandler(panicOn("upstream exited unexpectedly"), nil))
		u := acquire(t, newMemPool(t, Options{Logger: logger}), m)
		_ = u.session.Close() // as if it ended by itself
		synctest.Wait()
		assert.True(t, u.failed.Load())
		assert.Equal(t, errPanicked.Error(), u.lastError())
	})
}

func TestAPanicInABridgeCallbackFailsTheUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		//nolint:staticcheck // SA1019: the bridge still carries MCP logging
		bridge := newBridgeDispatcher("a", &SessionBridge{OnLoggingMessage: func(string, *mcp.LoggingMessageParams) {
			panic("boom")
		}}, nil)
		defer bridge.close()
		u := &Upstream{done: make(chan struct{}), bridgeDispatch: bridge}
		u.adopt(resolveOptions(Options{}))
		//nolint:staticcheck // SA1019: as above
		bridge.logQueue.enqueue(&mcp.LoggingMessageParams{})
		synctest.Wait()
		assert.True(t, u.failed.Load())
	})
}

func TestCloseWaitsForASessionUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.spec.Scope = ScopeSession
		p := newMemPool(t, Options{})
		u, err := p.Acquire(t.Context(), "s1", "", m.spec)
		require.NoError(t, err)
		call := callAsync(u, nil)
		synctest.Wait()

		closed := closeAsync(p, time.Minute)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		assert.Empty(t, closed, "Close waits for the call")
		close(m.release)
		require.NoError(t, <-call)
		require.NoError(t, (<-closed).err)
	})
}

func TestARefusedSignInStartsTheCountAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{RetryMax: time.Hour})
		try := func(status int) {
			m.status.Store(int64(status))
			p.RetryNow("a")
			_, err := p.Acquire(t.Context(), "", "", m.spec)
			require.Error(t, err)
		}
		for range 5 {
			try(http.StatusInternalServerError)
		}
		try(http.StatusUnauthorized)
		try(http.StatusInternalServerError)
		assert.LessOrEqual(t, time.Until(p.NextTry("a")), time.Second)
	})
}

// reads counts the tool lists read in an hour with a use every 15 seconds.
func reads(t *testing.T, m *memServer, u *Upstream) int64 {
	t.Helper()
	before := m.lists.Load()
	for range 240 {
		time.Sleep(15 * time.Second)
		toolNames(t, u)
	}
	return m.lists.Load() - before
}

func TestListsReadInAnHour(t *testing.T) {
	for name, tc := range map[string]struct {
		stateless, noStream, cut bool
		least, most              int64
	}{
		"stream in place":       {least: 6, most: 6},
		"no stream, 405":        {noStream: true, least: 6, most: 6},
		"2026-07-28 stream cut": {stateless: true, cut: true, least: 55, most: 61},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMemServer(t, "a", tc.stateless)
				m.noStream.Store(tc.noStream)
				u := acquire(t, newMemPool(t, Options{Fresh: 10 * time.Minute}), m)
				time.Sleep(time.Minute)
				if tc.cut {
					m.drop()
					synctest.Wait()
				}
				got := reads(t, m, u)
				assert.GreaterOrEqual(t, got, tc.least)
				assert.LessOrEqual(t, got, tc.most)
			})
		})
	}
}

// A stream that stays broken is not a read before every use.
func TestABrokenStreamIsReadOnceAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.badStream.Store(true)
		u := acquire(t, newMemPool(t, Options{}), m)
		time.Sleep(time.Minute)
		require.True(t, u.EventStreamLost())

		var full int
		for range 240 {
			read, err := u.FreshLists(t.Context())
			require.NoError(t, err)
			if read {
				full++
			}
			time.Sleep(15 * time.Second)
		}
		assert.GreaterOrEqual(t, full, 55)
		assert.LessOrEqual(t, full, 61)
		got := reads(t, m, u)
		assert.GreaterOrEqual(t, got, int64(55))
		assert.LessOrEqual(t, got, int64(61))
	})
}

// A loss is read about at once, not after the minute.
func TestALossCountsAsANotice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a", true)
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		time.Sleep(time.Second)
		m.drop()
		time.Sleep(time.Second)
		synctest.Wait()
		toolNames(t, u)
		assert.EqualValues(t, 2, m.lists.Load())
		time.Sleep(unheardFresh - time.Second)
		toolNames(t, u)
		assert.EqualValues(t, 2, m.lists.Load())
		time.Sleep(time.Second)
		toolNames(t, u)
		assert.EqualValues(t, 3, m.lists.Load())
	})
}

func TestAnOlderReadThatFinishesLastIsNotKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{}), m)
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		older := make(chan error, 1)
		go func() {
			_, err := u.RefreshTools(context.Background())
			older <- err
		}()
		synctest.Wait()

		m.stall.Store(nil)
		m.addTool("late")
		_, err := u.RefreshTools(t.Context())
		require.NoError(t, err)
		close(st.open)
		require.NoError(t, <-older)
		assert.Contains(t, names(u.Tools()), "late")
	})
}

func TestRetryNowTriesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.status.Store(http.StatusInternalServerError)
		p := newMemPool(t, Options{RetryMax: time.Hour})
		p.RetryNow("a") // nothing to end
		for range 5 {
			_, err := p.Acquire(t.Context(), "", "", m.spec)
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrBackingOff)
			p.RetryNow("a")
		}
		_, err := p.Acquire(t.Context(), "", "", m.spec)
		require.Error(t, err)
		assert.Greater(t, time.Until(p.NextTry("a")), 10*time.Second, "the count of failures is kept")
		m.status.Store(0)
		p.RetryNow("a")
		acquire(t, p, m)
	})
}

func TestAFailedSecondReadIsNotRememberedAsEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.empty.Store(1)
		m.failAgain.Store(true)
		first := newMemPool(t, Options{})
		acquire(t, first, m)
		require.NoError(t, first.Close(t.Context()))

		m.failAgain.Store(false)
		m.empty.Store(1)
		assert.Contains(t, toolNames(t, acquire(t, newMemPool(t, Options{}), m)), "echo")
	})
}

// 2: the connection that replaces a failed one does not wait for its calls.
func TestAfterAPanicReconnectingDoesNotWaitForRunningCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
		first := acquire(t, p, m)
		running := callAsync(first, nil)
		panicked := callAsync(first, func(context.Context, ProgressUpdate) { panic("boom") })
		synctest.Wait()
		require.False(t, first.Healthy())

		next := make(chan *Upstream, 1)
		go func() {
			u, err := p.Acquire(t.Context(), "", "", m.spec)
			assert.NoError(t, err)
			next <- u
		}()
		synctest.Wait()
		assert.Len(t, next, 1, "waits for the old connection's calls")

		close(m.release)
		assert.Len(t, []error{<-running, <-panicked}, 2) // how they end is not the point
		<-next
	})
}

// 3: nothing of the caller's runs while the pool holds a lock.
func TestCallersCodeRunsOutsideTheLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		var p *Pool
		var locked atomic.Int64
		check := func() {
			if !p.mu.TryLock() {
				locked.Add(1)
				return
			}
			p.mu.Unlock()
		}
		p = newMemPool(t, Options{
			RetryMax: time.Minute,
			Logger:   slog.New(slog.NewTextHandler(writerFunc(check), nil)),
			Now:      func() time.Time { check(); return time.Now() },
		})
		m.status.Store(http.StatusInternalServerError)
		_, err := p.Acquire(t.Context(), "", "", m.spec)
		require.Error(t, err)
		synctest.Wait()
		_, err = p.Acquire(t.Context(), "", "", m.spec)
		require.ErrorIs(t, err, ErrBackingOff)
		p.NextTry("a")
		assert.Zero(t, locked.Load())
	})
}

type writerFunc func()

func (f writerFunc) Write(p []byte) (int, error) {
	f()
	return len(p), nil
}

// 8: a clock set back a day does not stop the retries for a day.
func TestBackOffEndsWhenTheClockGoesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.status.Store(http.StatusInternalServerError)
		var offset atomic.Int64
		p := newMemPool(t, Options{
			RetryMax: time.Minute,
			Now:      func() time.Time { return time.Now().Add(time.Duration(offset.Load())) },
		})
		_, err := p.Acquire(t.Context(), "", "", m.spec)
		require.Error(t, err)
		offset.Store(int64(-24 * time.Hour))
		assert.Zero(t, p.NextTry("a"))
		_, err = p.Acquire(t.Context(), "", "", m.spec)
		require.NotErrorIs(t, err, ErrBackingOff)
	})
}

// 8: a callback that panics on every connection logs its stack once.
func TestAPanicLogsItsStackOncePerServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := newMemServer(t, "a"), newMemServer(t, "b")
		close(a.release)
		close(b.release)
		logs := &syncBuffer{}
		p := newMemPool(t, Options{Logger: slog.New(slog.NewTextHandler(logs, nil))})
		for _, m := range []*memServer{a, a, a, b} {
			require.NoError(t, <-callAsync(acquire(t, p, m), func(context.Context, ProgressUpdate) { panic("boom") }))
			synctest.Wait()
		}
		out := logs.String()
		assert.Equal(t, 4, strings.Count(out, "recovered from a panic"))
		assert.Equal(t, 2, strings.Count(out, "stack="))
		assert.Contains(t, out, "earlier=2")
	})
}

// 7: a second Close waits like the first and returns the same.
func TestASecondCloseWaitsForTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
		stuck := make(chan struct{})
		call := callAsync(acquire(t, p, m), func(context.Context, ProgressUpdate) { <-stuck })
		synctest.Wait()

		first := closeAsync(p, 10*time.Second)
		synctest.Wait()
		short := <-closeAsync(p, time.Second)
		require.ErrorIs(t, short.err, context.DeadlineExceeded)
		assert.Equal(t, time.Second, short.took)
		second := closeAsync(p, time.Hour)
		synctest.Wait()
		assert.Empty(t, second)

		a, b := <-first, <-second
		require.Error(t, a.err)
		assert.Equal(t, a.err, b.err)
		require.ErrorIs(t, <-call, ErrPoolClosed)
		close(stuck)
	})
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

func TestCloseLetsACallFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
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

func TestCloseCancelsAtItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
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

func TestCloseNamesAStuckCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		p := newMemPool(t, Options{})
		u := acquire(t, p, m)
		stuck := make(chan struct{})
		call := callAsync(u, func(context.Context, ProgressUpdate) { <-stuck })
		synctest.Wait()

		res := <-closeAsync(p, time.Second)
		require.ErrorContains(t, res.err, "still running after close: progress callback of a")
		assert.LessOrEqual(t, res.took, time.Second+DefaultCloseGrace)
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

func TestAnUnsetFreshIsDefaultFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.noStream.Store(true)
		u := acquire(t, newMemPool(t, Options{}), m)
		time.Sleep(DefaultFresh - time.Second)
		toolNames(t, u)
		require.EqualValues(t, 1, m.lists.Load())
		time.Sleep(time.Second)
		toolNames(t, u)
		assert.EqualValues(t, 2, m.lists.Load())
	})
}

func TestANegativeFreshKeepsTheFirstListThroughAGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: -1}), m)
		time.Sleep(time.Minute)
		m.drop()
		synctest.Wait()
		m.addTool("late")
		time.Sleep(time.Hour)
		synctest.Wait()

		assert.NotContains(t, toolNames(t, u), "late")
		read, err := u.RereadTools(t.Context(), SessionListAge)
		require.NoError(t, err)
		assert.False(t, read)
		read, err = u.FreshLists(t.Context())
		require.NoError(t, err)
		assert.False(t, read)
		assert.EqualValues(t, 1, m.lists.Load())
	})
}

// On 2026-07-28 a handler for list changes makes go-sdk keep a stream open.
func TestANegativeFreshOpensNoListenStream(t *testing.T) {
	for fresh, want := range map[time.Duration]int64{-1: 0, time.Hour: 1} {
		synctest.Test(t, func(t *testing.T) {
			m := newMemServer(t, "a", true)
			var listens atomic.Int64
			m.mcp.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
				return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
					if method == "subscriptions/listen" {
						listens.Add(1)
					}
					return next(ctx, method, req)
				}
			})
			acquire(t, newMemPool(t, Options{Fresh: fresh}), m)
			time.Sleep(time.Second)
			synctest.Wait()
			assert.Equal(t, want, listens.Load(), "Fresh %v", fresh)
		})
	}
}

// A server without an event stream reports nothing: age is all there is.
func TestFreshListsReadsAllListsByAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.noStream.Store(true)
		m.mcp.AddPrompt(&mcp.Prompt{Name: "first"}, nil)
		u := acquire(t, newMemPool(t, Options{}), m)
		m.mcp.AddPrompt(&mcp.Prompt{Name: "late"}, nil)
		m.addTool("late")

		time.Sleep(DefaultFresh - time.Second)
		read, err := u.FreshLists(t.Context())
		require.NoError(t, err)
		require.False(t, read)
		require.Len(t, u.Prompts(), 1)

		time.Sleep(time.Second)
		read, err = u.FreshLists(t.Context())
		require.NoError(t, err)
		assert.True(t, read)
		assert.Contains(t, names(u.Tools()), "late")
		assert.Len(t, u.Prompts(), 2)
		read, err = u.FreshLists(t.Context())
		require.NoError(t, err)
		assert.False(t, read)
	})
}

func TestFreshListsReadsAStdioServerByAge(t *testing.T) {
	var offset atomic.Int64
	p := newTestPool(t, Options{Now: func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }})
	u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "a", ScopeShared, "normal"))
	require.NoError(t, err)

	read, err := u.FreshLists(t.Context())
	require.NoError(t, err)
	require.False(t, read)
	offset.Store(int64(DefaultFresh))
	read, err = u.FreshLists(t.Context())
	require.NoError(t, err)
	assert.True(t, read)
}

// What a client that starts is given.
func TestRereadToolsWithAShorterAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.noStream.Store(true)
		u := acquire(t, newMemPool(t, Options{}), m)
		m.addTool("late")

		time.Sleep(SessionListAge - time.Millisecond)
		read, err := u.RereadTools(t.Context(), SessionListAge)
		require.NoError(t, err)
		require.False(t, read)

		time.Sleep(time.Millisecond)
		read, err = u.RereadTools(t.Context(), SessionListAge)
		require.NoError(t, err)
		assert.True(t, read)
		assert.Contains(t, names(u.Tools()), "late")
	})
}

// A use of tools asks for no other list, and leaves them due for their own use.
func TestRereadToolsReadsNoOtherList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		m.noStream.Store(true)
		m.mcp.AddPrompt(&mcp.Prompt{Name: "first"}, nil)
		u := acquire(t, newMemPool(t, Options{}), m)
		m.mcp.AddPrompt(&mcp.Prompt{Name: "late"}, nil)
		time.Sleep(DefaultFresh)

		read, err := u.RereadTools(t.Context(), 0)
		require.NoError(t, err)
		require.True(t, read)
		require.Len(t, u.Prompts(), 1)

		read, err = u.FreshLists(t.Context())
		require.NoError(t, err)
		assert.True(t, read)
		assert.Len(t, u.Prompts(), 2)
		assert.EqualValues(t, 2, m.lists.Load(), "the tool list was not old")
	})
}

func TestFreshListsSharesTheReadOfFreshTools(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a")
		u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
		time.Sleep(time.Hour)
		st := &stall{open: make(chan struct{})}
		m.stall.Store(st)
		first := freshAsync(t, u)
		synctest.Wait()
		second := make(chan error, 1)
		go func() {
			_, err := u.FreshLists(context.Background())
			second <- err
		}()
		synctest.Wait()
		close(st.open)
		<-first
		require.NoError(t, <-second)
		assert.EqualValues(t, 2, m.lists.Load())
	})
}

// rereads are the two ways the daemon reads lists again.
var rereads = map[string]func(*Upstream, context.Context) (bool, error){
	"tools": func(u *Upstream, ctx context.Context) (bool, error) { return u.RereadTools(ctx, 0) },
	"all":   (*Upstream).FreshLists,
}

func TestAServerThatAlwaysReportsAChangeIsTakenAtItsLastList(t *testing.T) {
	for name, reread := range rereads {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMemServer(t, "a")
				u := acquire(t, newMemPool(t, Options{Fresh: time.Minute}), m)
				time.Sleep(time.Hour)
				m.notify.Store(true)
				read, err := reread(u, t.Context())
				require.NoError(t, err)
				assert.True(t, read)

				m.notify.Store(false)
				read, err = reread(u, t.Context())
				require.NoError(t, err)
				assert.True(t, read, "a change was reported while it was read")
			})
		})
	}
}

// Its answer may still come, so the next caller waits for it as long as it can.
func TestACallerThatGivesUpDoesNotSpeakForTheOthers(t *testing.T) {
	const patience, answersAfter = 3 * time.Second, 4 * time.Second
	limits := map[string]func(context.Context) (context.Context, context.CancelFunc){
		"its time ran out": func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, patience)
		},
		"it was cancelled": func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(ctx)
			time.AfterFunc(patience, cancel)
			return ctx, cancel
		},
	}
	for name, reread := range rereads {
		for why, limit := range limits {
			for _, joins := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s, joins a read %v", name, why, joins), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						m := newMemServer(t, "a")
						m.noStream.Store(true)
						u := acquire(t, newMemPool(t, Options{}), m)
						m.addTool("late")
						st := &stall{open: make(chan struct{})}
						m.stall.Store(st)
						time.Sleep(DefaultFresh)
						time.AfterFunc(answersAfter, func() { close(st.open) })
						if joins {
							go func() { _, _ = u.RereadTools(context.Background(), 0) }()
							synctest.Wait()
						}
						ctx, cancel := limit(t.Context())
						defer cancel()
						_, err := reread(u, ctx)
						require.ErrorIs(t, err, ctx.Err())

						_, err = reread(u, t.Context())

						require.NoError(t, err)
						assert.Contains(t, names(u.Tools()), "late")
					})
				})
			}
		}
	}
}

// Nothing but its age says that the list is old, so a server that does not give
// it again can still be used, and is asked again after unheardFresh.
func TestAListThatOnlyAgedStaysInUse(t *testing.T) {
	for name, reread := range rereads {
		for _, hangs := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, hangs %v", name, hangs), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					m := newMemServer(t, "a")
					m.noStream.Store(true)
					u := acquire(t, newMemPool(t, Options{ListToolsTimeout: time.Second}), m)
					st := &stall{open: make(chan struct{})}
					defer close(st.open)
					if hangs {
						m.stall.Store(st)
					}
					m.failAgain.Store(!hangs)
					time.Sleep(DefaultFresh)
					asked := func(want int64) {
						t.Helper()
						read, err := reread(u, t.Context())
						require.NoError(t, err)
						assert.False(t, read)
						assert.Equal(t, want, m.lists.Load())
					}
					asked(2)
					asked(2)
					time.Sleep(unheardFresh - time.Millisecond)
					asked(2)
					time.Sleep(time.Millisecond)
					asked(3)

					m.failAgain.Store(false)
					m.stall.Store(nil)
					time.Sleep(unheardFresh)
					read, err := reread(u, t.Context())
					require.NoError(t, err)
					assert.True(t, read)
				})
			})
		}
	}
}

func TestAListThatMayHaveChangedDoesNotStayInUse(t *testing.T) {
	for why, happens := range map[string]func(*memServer){
		"a notice":          func(m *memServer) { m.failAgain.Store(true); m.addTool("late") },
		"a gap":             func(m *memServer) { m.failAgain.Store(true); m.drop() },
		"a lost stream":     func(m *memServer) { m.failAgain.Store(true); m.badStream.Store(true); m.drop() },
		"a refused sign-in": func(m *memServer) { m.status.Store(http.StatusUnauthorized) },
	} {
		t.Run(why, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMemServer(t, "a")
				u := acquire(t, newMemPool(t, Options{}), m)
				time.Sleep(DefaultFresh)
				happens(m)
				time.Sleep(time.Minute)
				synctest.Wait()
				for range 2 {
					_, err := u.RereadTools(t.Context(), 0)
					require.Error(t, err)
					_, err = u.FreshLists(t.Context())
					require.Error(t, err)
				}
			})
		})
	}
}

func TestListAgainReadsTheNextUseOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := newMemServer(t, "a"), newMemServer(t, "b")
		p := newMemPool(t, Options{})
		perSession := a.spec
		perSession.Scope = ScopeSession
		one, err := p.Acquire(t.Context(), "one", "", perSession)
		require.NoError(t, err)
		two, err := p.Acquire(t.Context(), "two", "", perSession)
		require.NoError(t, err)
		conns := []*Upstream{acquire(t, p, a), one, two, acquire(t, p, b)}
		aReads, bReads := a.lists.Load(), b.lists.Load()

		p.ListAgain("a", one.Lists())
		for _, u := range conns {
			toolNames(t, u)
		}
		assert.Equal(t, aReads, a.lists.Load(), "they hold what was found")

		found := &Lists{tools: one.Tools()[1:]}
		p.ListAgain("a", found)
		for _, u := range conns {
			toolNames(t, u)
			toolNames(t, u)
		}

		assert.Equal(t, aReads+3, a.lists.Load(), "once on each connection to it")
		assert.Equal(t, bReads, b.lists.Load(), "another server")

		// Beside a new connection, for the race detector. It is to the other
		// server, whose change counter would otherwise order the two.
		other := b.spec
		other.Scope = ScopeSession
		var stop atomic.Bool
		var wg sync.WaitGroup
		wg.Go(func() {
			for !stop.Load() {
				p.ListAgain("a", found)
			}
		})
		_, err = p.Acquire(t.Context(), "three", "", other)
		stop.Store(true)
		wg.Wait()
		require.NoError(t, err)

		// A pool that keeps the first list counts no change.
		keeping := newMemPool(t, Options{Fresh: -1})
		kept := acquire(t, keeping, b)
		bReads = b.lists.Load()
		keeping.ListAgain("b", found)
		toolNames(t, kept)
		assert.Equal(t, bReads, b.lists.Load())
	})
}

func TestAListASyncFoundOutdatedIsSoUntilItsToolsChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newMemServer(t, "a")
		p := newMemPool(t, Options{})
		connected := time.Now()
		u := acquire(t, p, a)
		held := u.Lists()
		other := &Lists{tools: append(u.Tools()[1:], &mcp.Tool{Name: held.tools[0].Name})} // defined anew
		outdated := func() bool {
			_, is := u.Lists().OutdatedSince()
			return is
		}
		assert.False(t, outdated())

		time.Sleep(time.Minute)
		p.ListAgain("a", other)
		toolNames(t, u) // reads the same tools
		since, is := u.Lists().OutdatedSince()
		assert.True(t, is)
		assert.WithinDuration(t, connected, since, time.Second)

		p.ListAgain("a", held)
		assert.False(t, outdated(), "a later sync found what it holds")
		p.ListAgain("a", &Lists{tools: u.Tools()[1:]})
		assert.False(t, outdated(), "a sync found fewer, as while a server starts")

		p.ListAgain("a", other)
		a.addTool("late")
		assert.Contains(t, toolNames(t, u), "late")
		assert.False(t, outdated())

		p.ListAgain("a", other)
		assert.False(t, outdated(), "it changes its tools, so a new one can have others")
	})
}
