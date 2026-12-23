package pool

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// slowProgress holds back each progress notification before its handler, so the
// response is always read while notifications are still queued.
func slowProgress(delay time.Duration) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == methodProgress {
				time.Sleep(delay)
			}
			return next(ctx, method, req)
		}
	}
}

func TestProgressSentBeforeResponseReachesSink(t *testing.T) {
	server := func() *mcp.Server { return newProgressHTTPMCPServer(nil, nil) }
	tests := []struct {
		name  string
		setup func(t *testing.T) UpstreamSpec
	}{
		{"stdio", func(t *testing.T) UpstreamSpec {
			t.Helper()
			return mockSpec(t, "order-stdio", ScopeShared, "progress")
		}},
		{"streamable HTTP", func(t *testing.T) UpstreamSpec {
			t.Helper()
			srv := server()
			ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
			return UpstreamSpec{Name: "order-http", Transport: TransportHTTP, URL: ts.URL}
		}},
		{"legacy SSE", func(t *testing.T) UpstreamSpec {
			t.Helper()
			srv := server()
			h := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return srv }, nil)
			ts := newTestHTTPServer(t, testutil.LegacySSEHandler(h, http.StatusMethodNotAllowed))
			return UpstreamSpec{Name: "order-sse", Transport: TransportHTTP, URL: ts.URL}
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := tc.setup(t)
			u, err := newTestPool(t, Options{}).Acquire(context.Background(), "s1", "", spec)
			require.NoError(t, err)
			u.client.AddReceivingMiddleware(slowProgress(30 * time.Millisecond))

			var got atomic.Int32
			start := time.Now()
			_, err = u.CallToolWithProgress(context.Background(), "emit_progress", json.RawMessage(`{"steps":3}`),
				func(context.Context, ProgressUpdate) { got.Add(1) })
			require.NoError(t, err)
			// A missed wake-up still delivers, but only after the whole budget.
			assert.Less(t, time.Since(start), progressArrivalBudget*3/4)
			assert.Equal(t, int32(3), got.Load())
		})
	}
}

func TestProgressArrivalWaitIsBounded(t *testing.T) {
	read := func(tok string) []byte {
		return []byte(`read: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":"` +
			tok + `","progress":1}}` + "\n")
	}
	setup := func(ctx context.Context) (*progressTracker, func()) {
		tracker := newProgressTracker("srv", slog.New(slog.DiscardHandler))
		tok, cleanup := tracker.register(ctx, func(context.Context, ProgressUpdate) {})
		_, err := progressReadTap{tracker}.Write(read(tok))
		require.NoError(t, err)
		return tracker, cleanup
	}

	t.Run("gives up when the handler never runs", func(t *testing.T) {
		tracker, cleanup := setup(context.Background())
		start := time.Now()
		cleanup()
		elapsed := time.Since(start)
		assert.GreaterOrEqual(t, elapsed, progressArrivalBudget)
		// Loose on purpose: it only has to tell a bounded wait from an endless one.
		assert.Less(t, elapsed, 5*progressArrivalBudget)
		assert.Empty(t, tracker.subs)
	})

	t.Run("does not wait for a canceled call", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		tracker, cleanup := setup(ctx)
		cancel()
		start := time.Now()
		cleanup()
		assert.Less(t, time.Since(start), progressArrivalBudget)
		assert.Empty(t, tracker.subs)
	})

	t.Run("does not wait for updates a full queue dropped", func(t *testing.T) {
		tracker := newProgressTracker("srv", slog.New(slog.DiscardHandler))
		tok, cleanup := tracker.register(context.Background(), func(ctx context.Context, _ ProgressUpdate) {
			<-ctx.Done()
		})
		// The sink holds one update, so at least one of these finds no room.
		for range progressQueueSize + 2 {
			_, err := progressReadTap{tracker}.Write(read(tok))
			require.NoError(t, err)
			tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
				Params: &mcp.ProgressNotificationParams{ProgressToken: tok, Progress: 1},
			})
		}
		start := time.Now()
		cleanup()
		assert.Less(t, time.Since(start), progressArrivalBudget*3/4)
	})

	t.Run("ignores what the handler will not be given", func(t *testing.T) {
		tracker := newProgressTracker("srv", slog.New(slog.DiscardHandler))
		tok, cleanup := tracker.register(context.Background(), func(context.Context, ProgressUpdate) {})
		for _, line := range [][]byte{
			[]byte("write: " + string(read(tok)[len("read: "):])),
			[]byte("read: {notifications/progress"),
			[]byte(`read: {"jsonrpc":"2.0","id":1,"result":{"text":"notifications/progress"}}`),
			[]byte(`read: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":"` + tok + `","progress":"x"}}`),
			[]byte(`read: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":7,"progress":1}}`),
			read("unknown"),
			[]byte(`read: {"jsonrpc":"2.0","method":"notifications/progress","params":{"ProgressToken":"` + tok + `","progress":1}}`),
			[]byte(`read: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":"unknown","ProgressToken":"` + tok + `"}}`),
		} {
			_, err := progressReadTap{tracker}.Write(line)
			require.NoError(t, err)
		}
		start := time.Now()
		cleanup()
		assert.Less(t, time.Since(start), progressArrivalBudget)
	})
}
