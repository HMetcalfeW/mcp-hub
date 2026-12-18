package pool

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newProgressHTTPMCPServer(
	startedCh chan<- struct{},
	cancelledCh chan<- struct{},
) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: "test-http-progress", Version: "1.0.0"}, nil)
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{
		Name:        "emit_progress",
		Description: "emits progress notifications over HTTP/SSE",
		InputSchema: objSchema,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Steps   int    `json:"steps"`
			DelayMS int    `json:"delay_ms"`
			Label   string `json:"label"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Steps <= 0 {
			args.Steps = 3
		}
		if args.Label == "" {
			args.Label = "step"
		}

		tok := req.Params.GetProgressToken()
		var payload progressCallPayload
		if tok != nil {
			payload.TokenType = fmt.Sprintf("%T", tok)
			if s, ok := tok.(string); ok {
				payload.Token = s
			}
		}

		for i := 1; i <= args.Steps; i++ {
			if tok != nil {
				_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i),
					Total:         float64(args.Steps),
					Message:       args.Label + "-" + strconv.Itoa(i),
				})
				payload.StepsSent++
			}
			if args.DelayMS > 0 {
				timer := time.NewTimer(time.Duration(args.DelayMS) * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
			}
		}
		if tok != nil {
			time.Sleep(15 * time.Millisecond)
		}

		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "wait_cancel",
		Description: "blocks until notifications/cancelled cancels ctx",
		InputSchema: objSchema,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if startedCh != nil {
			select {
			case startedCh <- struct{}{}:
			default:
			}
		}
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      0,
				Total:         1,
				Message:       "waiting",
			})
		}
		select {
		case <-ctx.Done():
			if cancelledCh != nil {
				select {
				case cancelledCh <- struct{}{}:
				default:
				}
			}
			return nil, ctx.Err()
		case <-time.After(10 * time.Second):
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "timed-out"}},
			}, nil
		}
	})
	return srv
}

func TestCallToolWithProgressForwardingAcrossTransports(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T) UpstreamSpec
	}{
		{
			name: "stdio upstream",
			setup: func(t *testing.T) UpstreamSpec {
				t.Helper()
				return mockSpec(t, "prog-stdio", ScopeShared, "progress")
			},
		},
		{
			name: "streamable HTTP upstream",
			setup: func(t *testing.T) UpstreamSpec {
				t.Helper()
				mcpSrv := newProgressHTTPMCPServer(nil, nil)
				ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
					return mcpSrv
				}, nil))
				return UpstreamSpec{
					Name:      "prog-http",
					Transport: TransportHTTP,
					URL:       ts.URL,
				}
			},
		},
		{
			name: "legacy SSE upstream",
			setup: func(t *testing.T) UpstreamSpec {
				t.Helper()
				mcpSrv := newProgressHTTPMCPServer(nil, nil)
				sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server {
					return mcpSrv
				}, nil)
				ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
						http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
						return
					}
					sseHandler.ServeHTTP(w, r)
				}))
				return UpstreamSpec{
					Name:      "prog-sse",
					Transport: TransportHTTP,
					URL:       ts.URL,
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Create any HTTP test server before newTestPool so LIFO cleanup closes the pool
			// (terminating active SSE streams) before httptest.Server.Close runs.
			spec := tc.setup(t)
			p := newTestPool(t, Options{})

			u, err := p.Acquire(context.Background(), "s1", "", spec)
			require.NoError(t, err)

			// Ordered updates flush before CallToolWithProgress returns.
			var (
				mu      sync.Mutex
				updates []ProgressUpdate
			)
			res, err := u.CallToolWithProgress(
				context.Background(),
				"emit_progress",
				json.RawMessage(`{"steps":4,"delay_ms":5,"label":"job"}`),
				func(_ context.Context, upd ProgressUpdate) {
					mu.Lock()
					updates = append(updates, upd)
					mu.Unlock()
				},
			)
			require.NoError(t, err)
			payload := decodeTextJSON[progressCallPayload](t, res)
			assert.Equal(t, "string", payload.TokenType, "upstream progress token must always be a string")
			assert.True(t, strings.HasPrefix(payload.Token, "hub-prog-"))
			assert.Equal(t, 4, payload.StepsSent)

			mu.Lock()
			got := append([]ProgressUpdate(nil), updates...)
			mu.Unlock()
			require.Len(t, got, 4)
			for i, upd := range got {
				assert.InDelta(t, float64(i+1), upd.Progress, 0.001)
				assert.InDelta(t, 4.0, upd.Total, 0.001)
				assert.Equal(t, "job-"+strconv.Itoa(i+1), upd.Message)
			}

			// Nil sink sends no progress token.
			resNoSink, err := u.CallToolWithProgress(context.Background(), "emit_progress", json.RawMessage(`{"steps":2}`), nil)
			require.NoError(t, err)
			noSinkPayload := decodeTextJSON[progressCallPayload](t, resNoSink)
			assert.Empty(t, noSinkPayload.Token)
			assert.Equal(t, 0, noSinkPayload.StepsSent)

			// Concurrent calls mint distinct tokens and route updates without cross-talk.
			var (
				wg   sync.WaitGroup
				muA  sync.Mutex
				muB  sync.Mutex
				updA []ProgressUpdate
				updB []ProgressUpdate
				tokA string
				tokB string
				errA error
				errB error
				resA *mcp.CallToolResult
				resB *mcp.CallToolResult
			)
			wg.Add(2)
			go func() {
				defer wg.Done()
				resA, errA = u.CallToolWithProgress(
					context.Background(),
					"emit_progress",
					json.RawMessage(`{"steps":3,"delay_ms":10,"label":"alpha"}`),
					func(_ context.Context, upd ProgressUpdate) {
						muA.Lock()
						updA = append(updA, upd)
						muA.Unlock()
					},
				)
			}()
			go func() {
				defer wg.Done()
				resB, errB = u.CallToolWithProgress(
					context.Background(),
					"emit_progress",
					json.RawMessage(`{"steps":3,"delay_ms":10,"label":"beta"}`),
					func(_ context.Context, upd ProgressUpdate) {
						muB.Lock()
						updB = append(updB, upd)
						muB.Unlock()
					},
				)
			}()
			wg.Wait()

			require.NoError(t, errA)
			require.NoError(t, errB)
			tokA = decodeTextJSON[progressCallPayload](t, resA).Token
			tokB = decodeTextJSON[progressCallPayload](t, resB).Token
			assert.NotEqual(t, tokA, tokB)

			require.Len(t, updA, 3)
			require.Len(t, updB, 3)
			for _, upd := range updA {
				assert.True(t, strings.HasPrefix(upd.Message, "alpha-"))
			}
			for _, upd := range updB {
				assert.True(t, strings.HasPrefix(upd.Message, "beta-"))
			}
		})
	}
}

func TestCallToolCancellationPropagation(t *testing.T) {
	t.Run("stdio propagates notifications/cancelled to upstream handler", func(t *testing.T) {
		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "cancel-stdio", ScopeShared, "progress"))
		require.NoError(t, err)

		dir := t.TempDir()
		startedFile := filepath.Join(dir, "started")
		cancelledFile := filepath.Join(dir, "cancelled")
		rawArgs, err := json.Marshal(map[string]string{
			"started_file":   startedFile,
			"cancelled_file": cancelledFile,
		})
		require.NoError(t, err)

		callCtx, cancelCall := context.WithCancel(context.Background())
		defer cancelCall()

		callErrCh := make(chan error, 1)
		go func() {
			_, callErr := u.CallToolWithProgress(callCtx, "wait_cancel", rawArgs, func(context.Context, ProgressUpdate) {})
			callErrCh <- callErr
		}()

		require.Eventually(t, func() bool {
			_, statErr := os.Stat(startedFile)
			return statErr == nil
		}, 3*time.Second, 10*time.Millisecond)

		cancelCall()
		require.ErrorIs(t, <-callErrCh, context.Canceled)

		require.Eventually(t, func() bool {
			_, statErr := os.Stat(cancelledFile)
			return statErr == nil
		}, 3*time.Second, 10*time.Millisecond, "upstream stdio server must observe notifications/cancelled")

		// Upstream stays healthy after a canceled call.
		assert.True(t, u.Healthy())
		res, err := u.CallTool(context.Background(), "emit_progress", json.RawMessage(`{"steps":1}`))
		require.NoError(t, err)
		assert.NotNil(t, res)
	})

	t.Run("streamable HTTP propagates notifications/cancelled to upstream handler", func(t *testing.T) {
		startedCh := make(chan struct{}, 1)
		cancelledCh := make(chan struct{}, 1)
		mcpSrv := newProgressHTTPMCPServer(startedCh, cancelledCh)
		ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil))

		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "cancel-http",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.NoError(t, err)

		callCtx, cancelCall := context.WithCancel(context.Background())
		defer cancelCall()

		callErrCh := make(chan error, 1)
		go func() {
			_, callErr := u.CallToolWithProgress(callCtx, "wait_cancel", nil, func(context.Context, ProgressUpdate) {})
			callErrCh <- callErr
		}()

		select {
		case <-startedCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for HTTP tool handler to start")
		}

		cancelCall()
		require.ErrorIs(t, <-callErrCh, context.Canceled)

		select {
		case <-cancelledCh:
		case <-time.After(3 * time.Second):
			t.Fatal("upstream HTTP tool handler did not observe ctx.Done() from notifications/cancelled")
		}

		assert.True(t, u.Healthy())
		res, err := u.CallTool(context.Background(), "emit_progress", json.RawMessage(`{"steps":1}`))
		require.NoError(t, err)
		assert.NotNil(t, res)
	})
}

func TestProgressTrackerBackpressureAndNegativeCases(t *testing.T) {
	t.Run("blocked sink does not stall concurrent notifications and cancels promptly", func(t *testing.T) {
		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		tracker := newProgressTracker("slow-srv", logger)

		slowCtx, cancelSlow := context.WithCancel(context.Background())
		defer cancelSlow()

		enteredSlow := make(chan struct{})
		var slowStarted sync.Once
		slowTok, cleanupSlow := tracker.register(slowCtx, func(fwdCtx context.Context, _ ProgressUpdate) {
			slowStarted.Do(func() { close(enteredSlow) })
			<-fwdCtx.Done()
		})

		var fastCount atomic.Int32
		fastTok, cleanupFast := tracker.register(context.Background(), func(_ context.Context, _ ProgressUpdate) {
			fastCount.Add(1)
		})
		defer cleanupFast()

		// Flood slow subscriber beyond queue capacity (32); handleNotification must stay non-blocking.
		doneDispatch := make(chan struct{})
		go func() {
			for i := range progressQueueSize + 20 {
				tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
					Params: &mcp.ProgressNotificationParams{
						ProgressToken: slowTok,
						Progress:      float64(i),
						Total:         100,
					},
				})
			}
			close(doneDispatch)
		}()

		select {
		case <-doneDispatch:
		case <-time.After(2 * time.Second):
			t.Fatal("handleNotification blocked on slow sink")
		}

		select {
		case <-enteredSlow:
		case <-time.After(2 * time.Second):
			t.Fatal("slow sink was never invoked")
		}

		// Fast subscriber still receives notifications immediately while slow sink is blocked.
		for i := range 5 {
			tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
				Params: &mcp.ProgressNotificationParams{
					ProgressToken: fastTok,
					Progress:      float64(i + 1),
					Total:         5,
				},
			})
		}
		cleanupFast()
		assert.Equal(t, int32(5), fastCount.Load())

		// Canceling slowCtx unblocks slow sink and cleanup promptly with zero leaks.
		cancelSlow()
		cleanupDone := make(chan struct{})
		go func() {
			cleanupSlow()
			close(cleanupDone)
		}()
		select {
		case <-cleanupDone:
		case <-time.After(2 * time.Second):
			t.Fatal("cleanupSlow hung after context cancellation")
		}

		assert.Contains(t, logBuf.String(), "func=pool.progressTracker.handleNotification")
	})

	t.Run("ignores nil, non-string, empty, and unknown progress tokens", func(_ *testing.T) {
		var nilTracker *progressTracker
		nilTracker.handleNotification(context.Background(), nil)

		tracker := newProgressTracker("srv", slog.New(slog.DiscardHandler))
		tracker.handleNotification(context.Background(), nil)
		tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{})
		tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
			Params: &mcp.ProgressNotificationParams{ProgressToken: 12345},
		})
		tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
			Params: &mcp.ProgressNotificationParams{ProgressToken: ""},
		})
		tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
			Params: &mcp.ProgressNotificationParams{ProgressToken: "unknown-token"},
		})
	})

	t.Run("slow sink over real Streamable HTTP does not deadlock and unblocks on cancel", func(t *testing.T) {
		mcpSrv := newProgressHTTPMCPServer(nil, nil)
		ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil))

		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "slow-sink-http",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sinkBlocked := make(chan struct{})
		var once sync.Once
		errCh := make(chan error, 1)
		go func() {
			_, callErr := u.CallToolWithProgress(
				ctx,
				"emit_progress",
				json.RawMessage(`{"steps":50,"delay_ms":1,"label":"flood"}`),
				func(fwdCtx context.Context, _ ProgressUpdate) {
					once.Do(func() { close(sinkBlocked) })
					<-fwdCtx.Done()
				},
			)
			errCh <- callErr
		}()

		select {
		case <-sinkBlocked:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for slow sink to block")
		}

		cancel()
		select {
		case callErr := <-errCh:
			// Depending on timing, the HTTP call may finish just before cancel or return context.Canceled;
			// either way it must exit promptly without deadlocking or leaking goroutines.
			if callErr != nil {
				require.ErrorIs(t, callErr, context.Canceled)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("CallToolWithProgress deadlocked with blocked sink after cancel")
		}
	})
}

func TestCallToolWithProgressBoundedDrainOnStuckSink(t *testing.T) {
	t.Run("stuck context-respecting sink does not stall CallToolWithProgress after upstream finishes", func(t *testing.T) {
		mcpSrv := newProgressHTTPMCPServer(nil, nil)
		ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return mcpSrv
		}, nil))

		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:        "bounded-drain-http",
			Transport:   TransportHTTP,
			URL:         ts.URL,
			MaxInflight: 1,
		})
		require.NoError(t, err)

		sinkCtxCancelled := make(chan struct{})
		var cancelOnce sync.Once
		var sinkCalls atomic.Int32

		start := time.Now()
		res, err := u.CallToolWithProgress(
			context.Background(),
			"emit_progress",
			json.RawMessage(`{"steps":32,"delay_ms":0,"label":"burst"}`),
			func(fwdCtx context.Context, _ ProgressUpdate) {
				sinkCalls.Add(1)
				<-fwdCtx.Done()
				cancelOnce.Do(func() { close(sinkCtxCancelled) })
			},
		)
		elapsed := time.Since(start)

		require.NoError(t, err)
		require.NotNil(t, res)
		assert.Less(t, elapsed, 300*time.Millisecond, "unregister must bound drain instead of stalling for 32*2s")
		assert.Equal(t, 0, u.Inflight(), "max_inflight semaphore must be released promptly")

		select {
		case <-sinkCtxCancelled:
		case <-time.After(time.Second):
			t.Fatal("expected unregister drain budget to cancel stuck sink context")
		}
		assert.Equal(t, int32(1), sinkCalls.Load(), "remaining buffered updates must not run after drain timeout cancels sink")
	})

	t.Run("stuck context-ignoring sink returns within bounded drain budget", func(t *testing.T) {
		tracker := newProgressTracker("stuck-ignore", slog.New(slog.DiscardHandler))
		releaseSink := make(chan struct{})
		t.Cleanup(func() { close(releaseSink) })

		var sinkCalls atomic.Int32
		entered := make(chan struct{})
		var enterOnce sync.Once
		tok, cleanup := tracker.register(context.Background(), func(_ context.Context, _ ProgressUpdate) {
			sinkCalls.Add(1)
			enterOnce.Do(func() { close(entered) })
			<-releaseSink
		})

		for i := range progressQueueSize {
			tracker.handleNotification(context.Background(), &mcp.ProgressNotificationClientRequest{
				Params: &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i + 1),
					Total:         float64(progressQueueSize),
				},
			})
		}

		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("sink was never entered")
		}

		start := time.Now()
		cleanup()
		elapsed := time.Since(start)

		assert.Less(t, elapsed, 300*time.Millisecond, "cleanup must return promptly even when sink ignores context")
		assert.Equal(t, int32(1), sinkCalls.Load())
	})
}
