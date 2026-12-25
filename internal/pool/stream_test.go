package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// fastStream shortens the stream's timings for one test.
func fastStream(t *testing.T) {
	t.Helper()
	base, longest, stable, open, header := streamRetryBase, streamRetryMax, streamStableAfter, streamOpenWait, streamHeaderWait
	streamRetryBase, streamRetryMax = 10*time.Millisecond, 80*time.Millisecond
	streamStableAfter, streamOpenWait, streamHeaderWait = 150*time.Millisecond, 200*time.Millisecond, 3*time.Second
	t.Cleanup(func() {
		streamRetryBase, streamRetryMax, streamStableAfter, streamOpenWait, streamHeaderWait = base, longest, stable, open, header
	})
}

// streamFixture is a stateful server whose standalone GET is answered by get,
// with the count of those requests so far.
type streamFixture struct {
	server  *mcp.Server
	up      *Upstream
	pool    *Pool
	gets    atomic.Int32
	changes atomic.Int32
	logs    lockedBuffer
}

type streamGet func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler)

func startStreamFixture(t *testing.T, get streamGet, tune ...func()) *streamFixture {
	t.Helper()
	fastStream(t)
	for _, set := range tune {
		set()
	}
	f := &streamFixture{server: newTestHTTPMCPServer(nil)}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return f.server }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			get(f.gets.Add(1), w, r, handler)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	f.pool = New(Options{
		Logger: slog.New(slog.NewTextHandler(&f.logs, nil)),
		Events: &UpstreamEventCallbacks{OnToolListChanged: func(string, string) { f.changes.Add(1) }},
	})
	t.Cleanup(func() { _ = f.pool.Close(context.Background()) })
	u, err := f.pool.Acquire(t.Context(), "", "", limitSpec(ts.URL))
	require.NoError(t, err)
	f.up = u
	return f
}

func (f *streamFixture) requireAlive(t *testing.T) {
	t.Helper()
	assert.True(t, f.up.Healthy())
	require.NoError(t, callAfterAGap(t.Context(), f.up))
}

// callAfterAGap calls as one that has its own check does: after a lost stream a
// call without one is not sent.
func callAfterAGap(ctx context.Context, u *Upstream) error {
	_, err := u.CallToolWithOptions(ctx, "ping_tool", nil, CallOptions{Before: func() error { return nil }})
	return err
}

// requireListChange changes the server's tools until the pool hears of it.
func (f *streamFixture) requireListChange(t *testing.T) {
	t.Helper()
	before, n := f.changes.Load(), 0
	require.Eventually(t, func() bool {
		n++
		f.server.AddTool(&mcp.Tool{Name: fmt.Sprint("new", before, "-", n), InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			})
		return f.changes.Load() > before
	}, 10*time.Second, 50*time.Millisecond)
}

// requireNoLeak fails if a goroutine of the client's connection outlives it.
func requireNoLeak(t *testing.T) {
	t.Helper()
	assert.Eventually(t, func() bool {
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)
		return !strings.Contains(stacks.String(), "mcp.(*streamableClientConn)") &&
			!strings.Contains(stacks.String(), "pool.(*standaloneStreamGuard)") &&
			!strings.Contains(stacks.String(), "pool.silentStream")
	}, 5*time.Second, 20*time.Millisecond)
}

func dropStream(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, "retry: 10\n\n")
}

func answer(status int) streamGet {
	return func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) { w.WriteHeader(status) }
}

// held keeps an event stream open, after writing first, until the client leaves.
func held(w http.ResponseWriter, r *http.Request, first string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, first)
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func TestStandaloneStreamCannotEndSession(t *testing.T) {
	tests := []struct {
		name  string
		get   streamGet
		retry bool
	}{
		{name: "503 as a stream", retry: true, get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusServiceUnavailable)
		}},
		{name: "502", retry: true, get: answer(http.StatusBadGateway)},
		{name: "401", retry: true, get: answer(http.StatusUnauthorized)},
		{name: "403", retry: true, get: answer(http.StatusForbidden)},
		{name: "403 for a scope", retry: true, get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope"`)
			w.WriteHeader(http.StatusForbidden)
		}},
		{name: "404 with a session", get: answer(http.StatusNotFound)},
		{name: "400", get: answer(http.StatusBadRequest)},
		{name: "501", get: answer(http.StatusNotImplemented)},
		{name: "405", get: answer(http.StatusMethodNotAllowed)},
		{name: "405 after Connect stopped waiting", get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			time.Sleep(2 * streamOpenWait)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}},
		{name: "JSON", get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{}`)
		}},
		{name: "every connection is cut", retry: true, get: func(int32, http.ResponseWriter, *http.Request, http.Handler) {
			panic(http.ErrAbortHandler)
		}},
		{name: "every stream is dropped", retry: true, get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			dropStream(w)
		}},
		{name: "cut inside an event", retry: true, get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "id: 9\ndata: {\"jsonrpc\":")
		}},
		{name: "served, then refused", retry: true, get: func(n int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			if n == 1 {
				dropStream(w)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}},
		{name: "redirected in a loop", retry: true, get: func(_ int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
			http.Redirect(w, r, r.URL.Path, http.StatusTemporaryRedirect)
		}},
		{name: "redirected elsewhere", retry: true, get: func(_ int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
			http.Redirect(w, r, "http://127.0.0.1:1/", http.StatusTemporaryRedirect)
		}},
		{name: "never answered", retry: true, get: func(_ int32, _ http.ResponseWriter, r *http.Request, _ http.Handler) {
			<-r.Context().Done()
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer requireNoLeak(t)
			started := time.Now()
			f := startStreamFixture(t, tc.get)
			assert.Less(t, time.Since(started), 2*time.Second, "connecting does not wait for the stream")
			require.Eventually(t, f.up.EventStreamLost, 5*time.Second, 10*time.Millisecond)
			if tc.retry {
				// More often than go-sdk would have allowed.
				require.Eventually(t, func() bool { return f.gets.Load() >= 5 }, 20*time.Second, 10*time.Millisecond)
			} else {
				// Longer than go-sdk waits before it reconnects.
				assert.Never(t, func() bool { return f.gets.Load() > 1 || !f.up.Healthy() }, 4*time.Second, 20*time.Millisecond)
			}
			f.requireAlive(t)
			warnings := strings.Count(f.logs.String(), "event stream not received")
			if strings.HasPrefix(tc.name, "405") {
				assert.Zero(t, warnings)
			} else {
				assert.Equal(t, 1, warnings, f.logs.String())
				assert.Contains(t, f.logs.String(), "server=srv")
			}
			require.NoError(t, f.pool.Close(context.Background()))
		})
	}
}

// As after a laptop sleeps: whatever made the stream fail passes.
func TestStandaloneStreamComesBack(t *testing.T) {
	for name, first := range map[string]streamGet{
		"refused at first": answer(http.StatusBadGateway),
		"served, then refused": func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			dropStream(w)
		},
		"never answered": func(_ int32, _ http.ResponseWriter, r *http.Request, _ http.Handler) {
			<-r.Context().Done()
		},
		// What was read of it must not run into the next stream's first event.
		"cut inside an event": func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"jsonrpc\":\n")
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer requireNoLeak(t)
			f := startStreamFixture(t, func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler) {
				switch {
				case n == 1:
					first(n, w, r, serve)
				case n < 5:
					w.WriteHeader(http.StatusBadGateway)
				default:
					serve.ServeHTTP(w, r)
				}
			})
			require.Eventually(t, func() bool { return f.gets.Load() >= 5 && !f.up.EventStreamLost() },
				20*time.Second, 10*time.Millisecond)
			f.requireListChange(t)
			f.requireAlive(t)
			require.NoError(t, f.pool.Close(context.Background()))
		})
	}
}

func TestStandaloneStreamDeliversListChange(t *testing.T) {
	f := startStreamFixture(t, func(_ int32, w http.ResponseWriter, r *http.Request, serve http.Handler) {
		serve.ServeHTTP(w, r)
	})
	assert.False(t, f.up.EventStreamLost(), "a first stream has nothing to prove")
	f.requireListChange(t)
}

// A stream that lived long enough is followed by one that counts at once.
func TestStandaloneStreamReopenedAfterALongOne(t *testing.T) {
	f := startStreamFixture(t, func(n int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
		if n == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			time.Sleep(3 * time.Second / 2)
			return
		}
		held(w, r, ": open\n\n")
	}, func() { streamStableAfter = time.Second })
	require.Eventually(t, func() bool { return f.gets.Load() == 2 }, 10*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return !f.up.EventStreamLost() }, streamStableAfter/2, 5*time.Millisecond)
}

// The session's requests are not sent to another origin to open the stream.
func TestStandaloneStreamStaysOnItsOrigin(t *testing.T) {
	var elsewhere atomic.Int32
	other := newTestHTTPServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	f := startStreamFixture(t, func(_ int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	})
	require.Eventually(t, func() bool { return f.gets.Load() >= 3 }, 10*time.Second, 10*time.Millisecond)
	assert.Zero(t, elsewhere.Load())
	f.requireAlive(t)
}

// A proxy that cuts idle streams is no fault, however often it does so.
func TestStandaloneStreamCutWhenIdle(t *testing.T) {
	defer requireNoLeak(t)
	var ids []string
	var mu sync.Mutex
	f := startStreamFixture(t, func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler) {
		mu.Lock()
		ids = append(ids, r.Header.Get("Last-Event-ID"))
		mu.Unlock()
		if n < 5 {
			ctx, cancel := context.WithTimeout(r.Context(), 2*streamStableAfter)
			defer cancel()
			w.Header().Set("Content-Type", "text/event-stream")
			if n == 2 {
				_, _ = io.WriteString(w, "id: kept\ndata:\n\n")
			}
			w.(http.Flusher).Flush()
			<-ctx.Done()
			return
		}
		r.Header.Del("Last-Event-ID") // the real server keeps no events
		serve.ServeHTTP(w, r)
	})
	require.Eventually(t, func() bool { return f.gets.Load() >= 5 }, 20*time.Second, 10*time.Millisecond)
	mu.Lock()
	// The server's own last ID is what a new stream resumes from.
	assert.Equal(t, []string{"", "", "kept", "kept", "kept"}, ids[:5])
	mu.Unlock()
	assert.NotContains(t, f.logs.String(), "event stream not received")
	f.requireAlive(t)
	require.NoError(t, f.pool.Close(context.Background()))
}

func TestStandaloneStreamWaitsGrow(t *testing.T) {
	times := timings{base: time.Second, max: time.Minute, server: time.Hour}
	for failures, least := range map[int]time.Duration{0: 1, 1: 1, 2: 2, 4: 8, 7: 60, 1000: 60} {
		seen := map[time.Duration]bool{}
		for range 50 {
			got := times.wait(failures, 0)
			assert.GreaterOrEqual(t, got, least*time.Second, "after %d", failures)
			assert.Less(t, got, 2*least*time.Second, "after %d", failures)
			seen[got] = true
		}
		assert.Greater(t, len(seen), 1, "after %d: the waits are spread", failures)
	}
	assert.Equal(t, 5*time.Minute, times.wait(1, 5*time.Minute), "the server's own wait")
	assert.Equal(t, time.Hour, times.wait(1, 2*time.Hour), "up to a limit")
}

// An event with a new ID ends the run of failures, and the growth of the waits.
func TestStandaloneStreamCountStartsAgain(t *testing.T) {
	var fifthEnded, sixthBegan atomic.Int64
	startStreamFixture(t, func(n int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
		switch {
		case n < 5:
			w.WriteHeader(http.StatusBadGateway)
		case n == 5:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "id: 1\ndata:\n\n")
			fifthEnded.Store(time.Now().UnixNano())
		default:
			sixthBegan.CompareAndSwap(0, time.Now().UnixNano())
			held(w, r, "")
		}
	}, func() { streamRetryBase, streamRetryMax = 100*time.Millisecond, time.Minute })
	require.Eventually(t, func() bool { return sixthBegan.Load() != 0 }, 30*time.Second, 10*time.Millisecond)
	// Four failures in a row would have made it 800 ms at least.
	assert.Less(t, time.Duration(sixthBegan.Load()-fifthEnded.Load()), 600*time.Millisecond)
}

// Asked for again, an event over the limit would come again.
func TestStandaloneStreamEventOverTheLimit(t *testing.T) {
	defer requireNoLeak(t)
	f := startStreamFixture(t, func(_ int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
		held(w, r, "data: "+strings.Repeat("a", 2*testLimit)+"\n\n")
	})
	require.Eventually(t, f.up.EventStreamLost, 5*time.Second, 10*time.Millisecond)
	assert.Never(t, func() bool { return f.gets.Load() > 1 || !f.up.Healthy() }, 2*time.Second, 20*time.Millisecond)
	f.requireAlive(t)
	assert.Equal(t, 1, strings.Count(f.logs.String(), "closed a stream that passed the response limit"), f.logs.String())
	assert.Contains(t, f.logs.String(), "level=WARN")
	assert.Contains(t, f.logs.String(), fmt.Sprintf("server=srv limit=%d", testLimit))
	require.NoError(t, f.pool.Close(context.Background()))
}

// go-sdk adds an OAuth token to its own requests only, so a new attempt needs
// one of its own, and failing to get one must not end the session.
func TestStandaloneStreamOAuthToken(t *testing.T) {
	defer requireNoLeak(t)
	fastStream(t)
	server := newTestHTTPMCPServer(nil)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	source := &changingToken{}
	source.set("first", nil)
	var seen atomic.Value
	var gets atomic.Int32
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets.Add(1)
			seen.Store(r.Header.Get("Authorization"))
			dropStream(w)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	p := New(Options{OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler { return source }})
	defer func() { require.NoError(t, p.Close(context.Background())) }()
	u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL, Auth: AuthOAuth})
	require.NoError(t, err)

	source.set("second", nil)
	require.Eventually(t, func() bool { return seen.Load() == "Bearer second" }, 5*time.Second, 10*time.Millisecond)

	source.set("", errors.New("refresh failed"))
	time.Sleep(300 * time.Millisecond)
	assert.True(t, u.Healthy())
	source.set("third", nil)
	require.Eventually(t, func() bool { return seen.Load() == "Bearer third" }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, callAfterAGap(t.Context(), u))
}

type changingToken struct {
	mu    sync.Mutex
	token string
	err   error
}

func (c *changingToken) set(token string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.token, c.err = token, err
}

func (c *changingToken) TokenSource(context.Context) (oauth2.TokenSource, error) { return c, nil }

func (c *changingToken) Token() (*oauth2.Token, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	return &oauth2.Token{AccessToken: c.token}, nil
}

func (c *changingToken) Authorize(context.Context, *http.Request, *http.Response) error {
	return errors.New("sign in")
}

// On 2026-07-28 list changes arrive on a listen stream, which go-sdk does not
// open again.
func TestCutListenStreamIsReported(t *testing.T) {
	server := newTestHTTPMCPServer(nil)
	handler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	cut := make(chan struct{})
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"subscriptions/listen"`)) {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			go func() {
				select {
				case <-cut:
					cancel()
				case <-ctx.Done():
				}
			}()
			r = r.WithContext(ctx)
		}
		handler.ServeHTTP(w, r)
	}))
	var logs lockedBuffer
	p := newTestPool(t, Options{
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		Events: &UpstreamEventCallbacks{OnToolListChanged: func(string, string) {}},
	})
	u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
	require.Equal(t, sep2575ProtocolVersion, u.ProtocolVersion())
	assert.False(t, u.EventStreamLost())

	close(cut)
	require.Eventually(t, u.EventStreamLost, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "event stream not received") },
		5*time.Second, 10*time.Millisecond)
}

// A GET that resumes a request's stream is not the standalone one: silenced, the
// request would wait for ever. The first request is one made by Connect itself.
func TestResumedRequestStreamIsNotSilenced(t *testing.T) {
	for _, method := range []string{"initialize", "tools/call"} {
		for _, refuse := range []bool{false, true} {
			t.Run(fmt.Sprint(method, " refused=", refuse), func(t *testing.T) {
				defer requireNoLeak(t)
				server := newTestHTTPMCPServer(nil)
				handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
				var held atomic.Pointer[httptest.ResponseRecorder]
				var resumed atomic.Int32
				ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodGet && r.Header.Get("Last-Event-ID") == "cut":
						resumed.Add(1)
						if refuse {
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = w.Write(held.Load().Body.Bytes())
						return
					case r.Method == http.MethodGet:
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					var msg struct {
						Method string `json:"method"`
					}
					if json.Unmarshal(body, &msg) == nil && msg.Method == method && held.Load() == nil {
						// Keep the answer, and end the stream before sending it.
						answer := httptest.NewRecorder()
						handler.ServeHTTP(answer, r)
						held.Store(answer)
						maps.Copy(w.Header(), answer.Header())
						_, _ = io.WriteString(w, "id: cut\nretry: 10\ndata:\n\n")
						return
					}
					handler.ServeHTTP(w, r)
				}))

				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				var logs lockedBuffer
				p := New(Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
				defer func() { require.NoError(t, p.Close(context.Background())) }()
				u, err := p.Acquire(ctx, "", "", UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL})
				if err == nil {
					_, err = u.CallTool(ctx, "ping_tool", nil)
				}
				require.NoError(t, ctx.Err(), "the request hung")
				assert.Positive(t, resumed.Load())
				if refuse {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					// Taken for the stream, the resumed request would make the
					// server's 405 look like the loss of a stream it served.
					assert.NotContains(t, logs.String(), "event stream not received")
				}
			})
		}
	}
}

// A 404 for the session's own stream still ends it.
func TestStandaloneStreamSessionGone(t *testing.T) {
	f := startStreamFixture(t, func(n int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
		if n == 1 {
			dropStream(w)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	require.Eventually(t, func() bool { return !f.up.Healthy() }, 10*time.Second, 10*time.Millisecond)
}

func TestFreshListsAfterAGap(t *testing.T) {
	var fail atomic.Bool
	f := startStreamFixture(t, func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler) {
		if n == 1 {
			dropStream(w)
			return
		}
		r.Header.Del("Last-Event-ID")
		serve.ServeHTTP(w, r)
	})
	f.server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" && fail.Load() {
				return nil, errors.New("not now")
			}
			return next(ctx, method, req)
		}
	})
	require.Eventually(t, func() bool { return f.gets.Load() == 2 && !f.up.EventStreamLost() },
		10*time.Second, 10*time.Millisecond)

	fail.Store(true)
	_, err := f.up.FreshLists(t.Context(), 0)
	require.Error(t, err)
	fail.Store(false)
	listed, err := f.up.FreshLists(t.Context(), 0)
	require.NoError(t, err)
	assert.True(t, listed, "after an error the next use tries again")
	listed, err = f.up.FreshLists(t.Context(), 0)
	require.NoError(t, err)
	assert.False(t, listed, "nothing was missed since")
}

func TestNoStreamMissesNothing(t *testing.T) {
	f := startStreamFixture(t, answer(http.StatusMethodNotAllowed))
	listed, err := f.up.FreshLists(t.Context(), 0)
	require.NoError(t, err)
	assert.False(t, listed, "such a server goes by age, not listed again before each use")
}

func TestFreshListsWhileTheStreamStaysLost(t *testing.T) {
	var lists atomic.Int32
	f := startStreamFixture(t, answer(http.StatusBadGateway))
	f.server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" {
				lists.Add(1)
			}
			return next(ctx, method, req)
		}
	})
	every := unheardFresh
	t.Cleanup(func() { unheardFresh = every })
	relist := func() bool {
		listed, err := f.up.FreshLists(t.Context(), 0)
		require.NoError(t, err)
		return listed
	}
	require.Eventually(t, f.up.EventStreamLost, 5*time.Second, 10*time.Millisecond)

	assert.True(t, relist(), "the loss counts at once")
	for range 5 {
		assert.False(t, relist())
	}
	assert.Equal(t, int32(1), lists.Load())

	// The last read lies ahead: the clock was set back.
	f.up.toolsMu.Lock()
	f.up.allRead.at = time.Now().Round(0).Add(time.Hour)
	f.up.toolsRead.at = f.up.allRead.at
	f.up.toolsMu.Unlock()
	assert.True(t, relist(), "a clock set back is not trusted")
	assert.Equal(t, int32(2), lists.Load())

	unheardFresh = 10 * time.Millisecond
	time.Sleep(2 * unheardFresh)
	assert.True(t, relist(), "and again once the time has passed")
}

// TestWhatAServerWritesOnItsStreamKeepsTheKeyOut has a server repeat its own
// address where the hub logs its words.
func TestWhatAServerWritesOnItsStreamKeepsTheKeyOut(t *testing.T) {
	const path, query = "/s/K3y-0123456789/mcp", "?a=1&b=K3y"
	message := func(data any) string {
		raw, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0", "method": "notifications/message",
			"params": map[string]any{"level": path, "logger": "at " + path, "data": data},
		})
		require.NoError(t, err)
		return "data: " + string(raw) + "\n\n"
	}
	cancelled := `data: {"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99,"reason":"no time for ` + path + `"}}` + "\n\n"
	refused := func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = io.WriteString(conn, "HTTP/1.1 500 no page at "+path+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
	}
	events := func(events string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { held(w, r, events) }
	}
	tests := []struct {
		name string
		get  http.HandlerFunc
		want string
	}{
		{"a log message", events(message("POST " + path + " 200")), `data="POST (relative address) 200"`},
		{"a structured one", events(message(map[string]any{"q": "/x" + query})), `data="{\"q\":\"/x\"}"`},
		{"one of more lines", events(message([]string{"no page:\n" + path, "GET\t" + path + "\t200"})), `data="[\"no page:\\n(relative address)\",\"GET\\t(relative address)\\t200\"]"`},
		{"one cut to length within the key", events(message(strings.Repeat("x ", maxSharedLogData/2-3) + path)), "x (relat..."},
		{"the reason of a cancel", events(cancelled), `reason="no time for (relative address)"`},
		{"a status line", refused, `reason="HTTP 500 no page at (relative address)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fastStream(t)
			serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) }, nil)
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					tt.get(w, r)
					return
				}
				serve.ServeHTTP(w, r)
			}))
			var logs lockedBuffer
			p := New(Options{Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))})
			t.Cleanup(func() { _ = p.Close(context.Background()) })
			_, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL + path + query})
			require.NoError(t, err)

			require.Eventually(t, func() bool { return strings.Contains(logs.String(), tt.want) }, 5*time.Second, 10*time.Millisecond, "%s", &logs)
			assert.NotContains(t, logs.String(), "K3y")
		})
	}
}
