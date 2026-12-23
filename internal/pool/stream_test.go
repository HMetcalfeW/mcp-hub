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
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// streamFixture is a stateful server whose standalone GET is answered by get,
// with the count of those requests so far.
type streamFixture struct {
	server *mcp.Server
	up     *Upstream
	pool   *Pool
	gets   atomic.Int32
	logs   lockedBuffer
}

func startStreamFixture(
	t *testing.T,
	get func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler),
	events *UpstreamEventCallbacks,
) *streamFixture {
	t.Helper()
	f := &streamFixture{server: newTestHTTPMCPServer(nil)}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return f.server }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			get(f.gets.Add(1), w, r, handler)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	f.pool = New(Options{Logger: slog.New(slog.NewTextHandler(&f.logs, nil)), Events: events})
	t.Cleanup(func() { _ = f.pool.Close(context.Background()) })
	u, err := f.pool.Acquire(t.Context(), "", "", UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
	f.up = u
	return f
}

func (f *streamFixture) requireAlive(t *testing.T) {
	t.Helper()
	assert.True(t, f.up.Healthy())
	_, err := f.up.CallTool(t.Context(), "ping_tool", nil)
	require.NoError(t, err)
}

// requireNoLeak fails if a goroutine of the client's connection outlives it.
func requireNoLeak(t *testing.T) {
	t.Helper()
	assert.Eventually(t, func() bool {
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)
		return !strings.Contains(stacks.String(), "mcp.(*streamableClientConn)") &&
			!strings.Contains(stacks.String(), "pool.silentStream")
	}, 5*time.Second, 20*time.Millisecond)
}

func dropStream(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, "retry: 10\n\n")
}

func TestStandaloneStreamCannotEndSession(t *testing.T) {
	unavailable := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	tests := []struct {
		name string
		get  func(n int32, w http.ResponseWriter, r *http.Request, serve http.Handler)
		lost bool
	}{
		{
			name: "503",
			get:  func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) { unavailable(w) },
			lost: true,
		},
		{
			name: "plain 403",
			get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
				w.WriteHeader(http.StatusForbidden)
			},
			lost: true,
		},
		{
			name: "405",
			get: func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
				w.WriteHeader(http.StatusMethodNotAllowed)
			},
			lost: true,
		},
		{
			name: "every connection is cut",
			get:  func(int32, http.ResponseWriter, *http.Request, http.Handler) { panic(http.ErrAbortHandler) },
			lost: true,
		},
		{
			name: "every stream is dropped",
			get:  func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) { dropStream(w) },
			lost: true,
		},
		{
			name: "served, then refused",
			get: func(n int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
				if n == 1 {
					dropStream(w)
					return
				}
				w.WriteHeader(http.StatusMethodNotAllowed)
			},
			lost: true,
		},
		{
			name: "served, then cut",
			get: func(n int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
				if n == 1 {
					dropStream(w)
					return
				}
				panic(http.ErrAbortHandler)
			},
			lost: true,
		},
		{
			// Every other stream brings a new event, so go-sdk may go on.
			name: "dropped, with an event now and then",
			get: func(n int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
				w.Header().Set("Content-Type", "text/event-stream")
				if n%2 == 1 {
					_, _ = fmt.Fprintf(w, "id: %d\n", n)
				}
				_, _ = io.WriteString(w, "retry: 10\ndata:\n\n")
				if n == 7 {
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer requireNoLeak(t)
			f := startStreamFixture(t, tc.get, nil)
			// Wait until the stream is given up, or has connected seven times.
			require.Eventually(t, func() bool {
				if tc.lost {
					return f.up.EventStreamLost()
				}
				return f.gets.Load() == 7
			}, 20*time.Second, 10*time.Millisecond)
			// go-sdk asks no more, so it cannot reach its own limit later.
			settled := f.gets.Load()
			assert.Never(t, func() bool { return f.gets.Load() > settled || !f.up.Healthy() }, 1500*time.Millisecond, 20*time.Millisecond)
			f.requireAlive(t)
			assert.Equal(t, tc.lost, f.up.EventStreamLost())
			warnings := strings.Count(f.logs.String(), "event stream not received")
			switch {
			case tc.name == "405" || !tc.lost:
				assert.Zero(t, warnings)
			default:
				assert.Equal(t, 1, warnings, f.logs.String())
				assert.Contains(t, f.logs.String(), "server=srv")
			}
			require.NoError(t, f.pool.Close(context.Background()))
		})
	}
}

func TestStandaloneStreamDeliversListChange(t *testing.T) {
	changed := make(chan struct{}, 8)
	f := startStreamFixture(t,
		func(_ int32, w http.ResponseWriter, r *http.Request, serve http.Handler) { serve.ServeHTTP(w, r) },
		&UpstreamEventCallbacks{OnToolListChanged: func(string, string) { changed <- struct{}{} }})
	require.Eventually(t, func() bool { return f.gets.Load() == 1 }, 5*time.Second, 10*time.Millisecond)

	// The stream may not be attached to the session yet, so change it until seen.
	n := 0
	require.Eventually(t, func() bool {
		n++
		f.server.AddTool(&mcp.Tool{Name: fmt.Sprint("new", n), InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			})
		return len(changed) > 0
	}, 5*time.Second, 100*time.Millisecond)
	assert.False(t, f.up.EventStreamLost())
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
	}, nil)
	require.Eventually(t, func() bool { return !f.up.Healthy() }, 10*time.Second, 10*time.Millisecond)
	assert.False(t, f.up.EventStreamLost())
}

func TestStandaloneStreamGuardCounts(t *testing.T) {
	observer := &httpStatusObserver{server: "srv"}
	down := errors.New("connection refused")
	guard := &standaloneStreamGuard{
		observer: observer,
		logger:   slog.New(slog.DiscardHandler),
		base:     testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, down }),
	}
	connected := context.WithValue(t.Context(), connectionKey{}, true)
	get := func(ctx context.Context) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:1", nil)
		require.NoError(t, err)
		resp, err := guard.RoundTrip(req)
		if err != nil {
			return 0, err
		}
		_ = resp.Body.Close()
		return resp.StatusCode, nil
	}

	// A GET of a request's own, or of no connection, is passed on as it is.
	_, err := markRequests(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		for range 5 {
			_, err := get(ctx)
			require.ErrorIs(t, err, down)
		}
		return nil, nil
	})(connected, "", nil)
	require.NoError(t, err)
	_, err = get(t.Context())
	require.ErrorIs(t, err, down)
	assert.False(t, observer.streamLost.Load())

	// go-sdk's own retries of the first GET are left to it.
	for range streamableMaxRetries {
		_, err = get(connected)
		require.ErrorIs(t, err, down)
	}
	status, err := get(connected)
	require.NoError(t, err)
	assert.Equal(t, http.StatusMethodNotAllowed, status)
	assert.True(t, observer.streamLost.Load())
}
