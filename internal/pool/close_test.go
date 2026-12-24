package pool

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestCloseKillsAChildThatOutlastsItsContext(t *testing.T) {
	for name, drain := range map[string]bool{"plain": false, "draining": true} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{DrainOnClose: drain, TerminateDuration: 3 * time.Second})
			u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "stuck", ScopeShared, "linger"))
			require.NoError(t, err)
			t.Cleanup(func() { testutil.KillProcess(u.pgid) })

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			err = p.Close(ctx)
			took := time.Since(start)
			t.Logf("Close took %v: %v", took.Round(time.Millisecond), err)

			assert.Less(t, took, 1700*time.Millisecond)
			require.ErrorContains(t, err, "not closed in time: stuck")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			// Well before the group would be ended without Close's context.
			assert.Eventually(t, func() bool { return testutil.ProcessGone(u.pgid) }, 2*time.Second, 10*time.Millisecond)
			_, held := killers.Load(u.pgid)
			assert.False(t, held, "nothing can signal the ID of an ended group")
		})
	}
}

func TestCloseKillsAChildStillConnecting(t *testing.T) {
	p := newTestPool(t, Options{TerminateDuration: 3 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := p.Acquire(ctx, "", "", mockSpec(t, "silent", ScopeShared, "hang-handshake"))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	start := time.Now()
	err = p.Close(ctx)
	took := time.Since(start)
	t.Logf("Close took %v: %v", took.Round(time.Millisecond), err)
	assert.Less(t, took, 1500*time.Millisecond)
}

// What a server started can outlive it, and is killed with it all the same.
func TestCloseKillsWhatAServerLeftBehind(t *testing.T) {
	for name, mode := range map[string]string{"connected": "helper", "still connecting": "helper-hang-handshake"} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: 3 * time.Second})
			pidFile := filepath.Join(t.TempDir(), "pid")
			acquired, stopWaiting := context.WithTimeout(t.Context(), time.Second)
			defer stopWaiting()
			_, _ = p.Acquire(acquired, "", "", mockSpec(t, "left", ScopeShared, mode, "--pid-file", pidFile))
			helper := helperPID(t, pidFile)

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = p.Close(ctx)

			assert.Eventually(t, func() bool { return testutil.ProcessGone(helper) }, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// helperPID waits for the process a helper server started, and kills it after the test.
func helperPID(t *testing.T, pidFile string) (pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		raw, err := os.ReadFile(pidFile)
		pid, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		return err == nil && pid > 0
	}, 5*time.Second, 10*time.Millisecond)
	t.Cleanup(func() { testutil.KillProcess(pid) })
	return pid
}

// An eviction goes on ending what the server left behind after the upstream has
// left the pool, and Close must not return before that is over.
func TestCloseEndsWhatAnEvictionIsStillClosing(t *testing.T) {
	evictShared := func(p *Pool) { _ = p.EvictShared(context.Background(), "left") }
	releaseSession := func(p *Pool) { _ = p.ReleaseSession(context.Background(), "s") }
	for name, c := range map[string]struct {
		scope, session string
		evict          func(*Pool)
		startAnother   bool // which makes the pool forget upstreams with nothing running
	}{
		"evicted":                       {scope: ScopeShared, evict: evictShared},
		"session released":              {scope: ScopeSession, session: "s", evict: releaseSession},
		"evicted before another starts": {scope: ScopeShared, evict: evictShared, startAnother: true},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: 2 * time.Second})
			pidFile := filepath.Join(t.TempDir(), "pid")
			spec := mockSpec(t, "left", c.scope, "helper-quiet", "--pid-file", pidFile)
			u, err := p.Acquire(t.Context(), c.session, t.TempDir(), spec)
			require.NoError(t, err)
			helper := helperPID(t, pidFile)
			evicted := make(chan struct{})
			go func() {
				defer close(evicted)
				c.evict(p)
			}()
			t.Cleanup(func() { <-evicted })
			require.Eventually(t, u.closed.Load, 2*time.Second, time.Millisecond)
			// The server is gone and the upstream has nothing running, while what
			// the server left behind is still being ended.
			<-u.monDone
			if c.startAnother {
				_, err = p.Acquire(t.Context(), "", "", mockSpec(t, "other", ScopeShared, "normal"))
				require.NoError(t, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			// Windows ends the group soon enough for Close to have nothing to report.
			if err := p.Close(ctx); err == nil {
				require.True(t, testutil.ProcessGone(helper), "Close returned while the group was still running")
			} else {
				require.ErrorContains(t, err, "not closed in time: left")
			}
			assert.Eventually(t, func() bool { return testutil.ProcessGone(helper) }, time.Second, 10*time.Millisecond)
		})
	}
}

// The ID of an ended group may be given to another program.
func TestAnEndedGroupCanNoLongerBeKilled(t *testing.T) {
	p := newTestPool(t, Options{})
	u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "a", ScopeShared, "normal"))
	require.NoError(t, err)
	held, ok := killers.Load(u.pgid)
	require.True(t, ok)
	stop, ok := held.(func() bool)
	require.True(t, ok)

	require.NoError(t, p.EvictShared(t.Context(), "a"))

	assert.False(t, stop(), "the kill on abort was still armed")
}

func TestNotClosedNamesEachServerOnce(t *testing.T) {
	err := NotClosed(t.Context(), []string{"b", "a", "b"})
	require.ErrorIs(t, err, ErrNotClosed)
	assert.EqualError(t, err, "not closed in time: a, b")
}

// An evicted upstream has left the maps before its close begins on another
// goroutine. Here it begins only once Close has seen what there is to close.
func TestCloseEndsAnUpstreamWhoseEvictionHasNotBegunToCloseIt(t *testing.T) {
	for name, c := range map[string]struct {
		scope, session string
		leave          func(*Pool) // what the eviction does under the lock
	}{
		"evicted":          {scope: ScopeShared, leave: func(p *Pool) { delete(p.shared, "left") }},
		"session released": {scope: ScopeSession, session: "s", leave: func(p *Pool) { p.detachSessionLocked("s") }},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: 2 * time.Second})
			pidFile := filepath.Join(t.TempDir(), "pid")
			spec := mockSpec(t, "left", c.scope, "helper-quiet", "--pid-file", pidFile)
			u, err := p.Acquire(t.Context(), c.session, t.TempDir(), spec)
			require.NoError(t, err)
			helper := helperPID(t, pidFile)
			p.mu.Lock()
			c.leave(p)
			p.mu.Unlock()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			closed := make(chan error, 1)
			go func() { closed <- p.Close(ctx) }()
			require.Eventually(t, func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return p.closed
			}, 2*time.Second, time.Millisecond)
			evicted := make(chan struct{})
			go func() {
				defer close(evicted)
				_ = u.Close()
			}()
			t.Cleanup(func() { <-evicted })

			require.NoError(t, <-closed)
			assert.True(t, testutil.ProcessGone(helper), "Close returned while the group was still running")
		})
	}
}

func TestEvictedUpstreamsAreForgotten(t *testing.T) {
	p := newTestPool(t, Options{})
	spec := mockSpec(t, "a", ScopeShared, "normal")
	for range 10 {
		_, err := p.Acquire(t.Context(), "", "", spec)
		require.NoError(t, err)
		require.NoError(t, p.EvictShared(t.Context(), "a"))
	}
	_, err := p.Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)

	p.mu.Lock()
	defer p.mu.Unlock()
	assert.Len(t, p.tracked, 1)
}

// What ending a session fails with names the URL, which may hold a secret.
func TestCloseKeepsTheURLOutOfItsErrorAndTheLog(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(map[bool]string{false: "no answer", true: "server gone"}[gone], func(t *testing.T) {
			server := mcp.NewServer(&mcp.Implementation{Name: "a", Version: "1"}, nil)
			handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
			release := make(chan struct{})
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					<-release
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(func() { close(release) })
			var logged lockedBuffer
			transport := &http.Transport{ResponseHeaderTimeout: 2 * time.Second}
			p := newTestPool(t, Options{
				Logger:     slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})),
				HTTPClient: &http.Client{Transport: transport},
			})
			_, err := p.Acquire(t.Context(), "", "", UpstreamSpec{
				Name: "a", Transport: TransportHTTP, URL: ts.URL + "?api_key=SECRET", Scope: ScopeShared,
			})
			require.NoError(t, err)
			if gone {
				require.NoError(t, ts.Listener.Close())
				ts.CloseClientConnections()
			}

			err = p.Close(context.Background())

			require.ErrorContains(t, err, `close server "a": `)
			assert.Equal(t, 1, strings.Count(err.Error(), `close server "a"`), err)
			for _, text := range []string{err.Error(), logged.String()} {
				assert.NotContains(t, text, "SECRET")
				assert.NotContains(t, text, "api_key")
			}
		})
	}
}

// The eviction has been told what its close failed with.
func TestCloseDoesNotRepeatAnEvictionsError(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "a", Version: "1"}, nil)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	// The close fails because its request is cut off. Closing the listener is not
	// enough: a connection it has just accepted can still answer the request, and
	// so can whoever takes the freed port.
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	entered, release := make(chan struct{}), make(chan struct{})
	p := newTestPool(t, Options{Events: &UpstreamEventCallbacks{
		OnToolListChanged: func(string, string) {
			close(entered)
			<-release
		},
	}})
	t.Cleanup(func() { close(release) })
	u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "a", Transport: TransportHTTP, URL: ts.URL, Scope: ScopeShared})
	require.NoError(t, err)
	u.events.handleToolListChanged(t.Context(), &mcp.ToolListChangedRequest{})
	<-entered
	require.ErrorContains(t, p.EvictShared(t.Context(), "a"), `close server "a"`)

	require.NoError(t, p.Close(t.Context()))
}

// A close can fail after the one who asked for it has stopped listening. Close
// still reports it, as long as the server's callback is running.
func TestCloseReportsAnErrorNobodyWasTold(t *testing.T) {
	for name, leave := range map[string]func(*testing.T, *Pool, *Upstream, chan struct{}){
		"the eviction's context ended": func(t *testing.T, p *Pool, u *Upstream, fail chan struct{}) {
			t.Helper()
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, p.EvictShared(ctx, "a"), context.Canceled)
			close(fail)
			require.Eventually(t, u.closeEnded.Load, 5*time.Second, time.Millisecond)
		},
		"retired": func(t *testing.T, _ *Pool, u *Upstream, fail chan struct{}) {
			t.Helper()
			close(fail)
			u.retire()
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := mcp.NewServer(&mcp.Implementation{Name: "a", Version: "1"}, nil)
			handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
			fail := make(chan struct{})
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					<-fail
					panic(http.ErrAbortHandler)
				}
				handler.ServeHTTP(w, r)
			}))
			entered, release := make(chan struct{}), make(chan struct{})
			p := newTestPool(t, Options{Events: &UpstreamEventCallbacks{
				OnToolListChanged: func(string, string) {
					close(entered)
					<-release
				},
			}})
			t.Cleanup(func() { close(release) })
			u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "a", Transport: TransportHTTP, URL: ts.URL, Scope: ScopeShared})
			require.NoError(t, err)
			u.events.handleToolListChanged(t.Context(), &mcp.ToolListChangedRequest{})
			<-entered

			leave(t, p, u, fail)

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			require.ErrorContains(t, p.Close(ctx), `close server "a"`)
		})
	}
}

// A server that panicked stays in the pool until it is evicted, which is told
// what closing it failed with.
func TestCloseDoesNotRepeatTheErrorOfAServerThatPanicked(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "a", Version: "1"}, nil)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	p := newTestPool(t, Options{})
	u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "a", Transport: TransportHTTP, URL: ts.URL, Scope: ScopeShared})
	require.NoError(t, err)
	u.fail()
	require.ErrorContains(t, p.EvictShared(t.Context(), "a"), `close server "a"`)

	require.NoError(t, p.Close(t.Context()))
}
