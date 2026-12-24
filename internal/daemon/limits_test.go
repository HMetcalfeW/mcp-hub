package daemon

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// longEnough bounds waits for things that must happen, on the slowest machine.
const longEnough = time.Minute

// hangingServer is an HTTP server whose one tool, hang, answers only once its
// call is cancelled. entered and cancelled report each.
func hangingServer(t *testing.T) (cfg config.ServerConfig, entered, cancelled <-chan struct{}) {
	t.Helper()
	in, out, release := make(chan struct{}, 8), make(chan struct{}, 8), make(chan struct{})
	upstream := mcp.NewServer(&mcp.Implementation{Name: "hanging", Version: "1"}, nil)
	upstream.AddTool(&mcp.Tool{Name: "hang", InputSchema: map[string]any{"type": "object"}},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			in <- struct{}{}
			select {
			case <-ctx.Done():
				out <- struct{}{}
			case <-release:
			}
			return &mcp.CallToolResult{}, nil
		})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil))
	t.Cleanup(func() { close(release); ts.CloseClientConnections(); ts.Close() })
	return config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeShared}, in, out
}

func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(longEnough):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// startHangingDaemon runs a daemon over one hanging server and starts a call of
// its tool. result gets the call's error.
func startHangingDaemon(ctx context.Context, t *testing.T) (stop context.CancelFunc, stopped <-chan error, cancelled <-chan struct{}, result <-chan error) {
	t.Helper()
	server, entered, cancelled := hangingServer(t)
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["slow"] = server
	sock, _, stop, stopped := startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
	done := make(chan error, 1)
	go func() {
		_, err := NewClient(sock).CallTool(ctx, ToolCallRequest{ID: "slow__hang"})
		done <- err
	}()
	await(t, entered, "the call to reach the server")
	return stop, stopped, cancelled, done
}

func TestStoppingEndsACallThatHangs(t *testing.T) {
	stop, stopped, cancelled, result := startHangingDaemon(t.Context(), t)
	began := time.Now()
	stop()
	require.NoError(t, await(t, stopped, "the daemon to stop"))
	// Stopping cancels the call, so it does not spend the time the pool gets to close.
	assert.Less(t, time.Since(began), shutdownTimeout)
	require.Error(t, await(t, result, "the call to end"))
	await(t, cancelled, "the server to see the call cancelled")
}

func TestAClientThatGoesAwayEndsItsCall(t *testing.T) {
	ctx, goAway := context.WithCancel(t.Context())
	_, _, cancelled, result := startHangingDaemon(ctx, t)
	goAway()
	require.ErrorIs(t, await(t, result, "the call to end"), context.Canceled)
	await(t, cancelled, "the server to see the call cancelled")
}

// A start that fails closes a pool that no door has used. It may not wait for ever.
func TestAbortedStartupDoesNotWaitForACall(t *testing.T) {
	server, entered, _ := hangingServer(t)
	dir := shortTempDir(t)
	d, err := New(Options{
		Version: "1.0.0", RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, config.Default()),
		CacheDir: dir + "/cache", AuthDir: dir + "/auth",
	})
	require.NoError(t, err)
	u, err := d.pool.Acquire(context.Background(), "", "", serverConfigToSpec("slow", server))
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() {
		_, callErr := u.CallTool(context.Background(), "hang", nil)
		result <- callErr
	}()
	await(t, entered, "the call to reach the server")

	aborted := make(chan struct{})
	go func() { d.abortStartup(); close(aborted) }()
	await(t, aborted, "the aborted start")
	require.Error(t, await(t, result, "the call to end"))
}
