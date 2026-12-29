package daemon

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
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

// An answer over the limit is dropped with a sentence that says so, at every
// door, and the next call on the same connection works.
func TestAnAnswerOverTheLimitSaysSoAndTheNextCallWorks(t *testing.T) {
	upstream := mcp.NewServer(&mcp.Implementation{Name: "big", Version: "1"}, nil)
	for name, size := range map[string]int{"big": pool.DefaultResponseBytes + 1, "small": 1} {
		upstream.AddTool(&mcp.Tool{
			Name: name, InputSchema: map[string]any{"type": "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", size)}}}, nil
		})
	}
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	sock, _, _, _ := startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
	const sentence = `server "srv" sent an answer over the limit of 64 MiB, which was dropped; the tool may have run`
	// Each call has its own time: the race detector takes seconds for 64 MiB.
	inTime := func() context.Context {
		ctx, cancel := context.WithTimeout(t.Context(), longEnough)
		t.Cleanup(cancel)
		return ctx
	}

	_, err := NewClient(sock).CallTool(inTime(), ToolCallRequest{ID: "srv__big"})
	require.ErrorContains(t, err, sentence)
	_, err = NewClient(sock).CallTool(inTime(), ToolCallRequest{ID: "srv__small"})
	require.NoError(t, err)

	for _, door := range []struct {
		mode       string
		big, small mcp.CallToolParams
	}{
		{
			ModeMeta,
			mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "srv__big"}},
			mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "srv__small"}},
		},
		{ModePassthrough, mcp.CallToolParams{Name: "srv__big"}, mcp.CallToolParams{Name: "srv__small"}},
	} {
		_, session := connectUDSMCPClient(t, sock, door.mode, modernProtocolVersion, nil)
		res, err := session.CallTool(inTime(), &door.big)
		require.NoError(t, err, door.mode)
		assert.True(t, res.IsError, door.mode)
		assert.Contains(t, extractResultText(t, res), sentence, door.mode)
		res, err = session.CallTool(inTime(), &door.small)
		require.NoError(t, err, door.mode)
		assert.False(t, res.IsError, door.mode)
	}
}

// The notice that such a call was given up can be answered with a 404, which
// loses the session. The server ran the call all the same, so no door tells its
// caller to retry.
func TestAnAnswerOverTheLimitIsNotCalledALostSession(t *testing.T) {
	err := fmt.Errorf("%w: %w", pool.ErrSessionReset, pool.ErrResponseTooLarge) // as pool.Upstream returns it
	want := `server "srv" sent an answer over the limit of 64 MiB, which was dropped` + toolMayHaveRun

	failed, protoErr := (&daemonHost{}).sendFailure(t.Context(), engine.Target{Server: "srv"}, err)
	require.NoError(t, protoErr)
	assert.Equal(t, want, failed.msg)

	lost := &pool.Upstream{}
	handle := &passthroughServerHandle{serverName: "srv", upstream: lost}
	res, protoErr := (&Daemon{}).handlePassthroughToolError(effectiveView{}, config.ServerConfig{}, handle, lost, true, err)
	require.NoError(t, protoErr)
	assert.Equal(t, want, extractResultText(t, res))
	assert.Nil(t, handle.upstream, "the next call connects again")
}

// A server whose list of tools is over the limit cannot be connected to, and the
// sentence says why. No tool ran.
func TestAToolListOverTheLimitSaysSo(t *testing.T) {
	upstream := mcp.NewServer(&mcp.Implementation{Name: "fat", Version: "1"}, nil)
	upstream.AddTool(&mcp.Tool{
		Name: "read", Description: strings.Repeat("x", pool.DefaultResponseBytes),
		InputSchema: map[string]any{"type": "object"},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["fat"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	sock, _, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg),
		// Reading 64 MiB with the race detector takes seconds.
		PoolOpts: pool.Options{ConnectTimeout: longEnough, ListToolsTimeout: longEnough},
	})
	ctx, cancel := context.WithTimeout(t.Context(), longEnough)
	defer cancel()

	_, err := NewClient(sock).CallTool(ctx, ToolCallRequest{ID: "fat__read"})
	require.ErrorContains(t, err, `server "fat" sent an answer over the limit of 64 MiB, which was dropped`)
	assert.NotContains(t, err.Error(), toolMayHaveRun)
}

// A server that failed to connect is left alone for a while, until a person
// asks for another try.
func TestADownServerIsNotTriedAgainUntilAsked(t *testing.T) {
	for name, ask := range map[string]func(context.Context, *Client) error{
		"reload": func(ctx context.Context, c *Client) error { _, err := c.Reload(ctx); return err },
		"sync": func(ctx context.Context, c *Client) error {
			_, err := c.Sync(ctx, SyncRequest{Server: "srv"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			upstream := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
			upstream.AddTool(&mcp.Tool{Name: "read", InputSchema: map[string]any{"type": "object"}},
				func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				})
			handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil)
			var down atomic.Bool
			var refused atomic.Int32
			down.Store(true)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if down.Load() {
					refused.Add(1)
					http.Error(w, "broken", http.StatusInternalServerError)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
			dir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
			sock, _, _, _ := startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
			client := NewClient(sock)
			ctx, cancel := context.WithTimeout(t.Context(), longEnough)
			defer cancel()
			call := func() error {
				_, err := client.CallTool(ctx, ToolCallRequest{ID: "srv__read"})
				return err
			}

			// The first call reads the server's list, the second connects.
			require.Error(t, call())
			require.ErrorContains(t, call(), `failed to connect to server "srv"`)
			before := refused.Load()
			err := call()
			require.ErrorContains(t, err, "server is down, not tried again for ")
			require.ErrorContains(t, err, "Internal Server Error", "the pause says why")
			assert.Equal(t, before, refused.Load(), "a call in the pause does not reach the server")
			servers, err := client.Servers(ctx, "")
			require.NoError(t, err)
			require.Len(t, servers.Servers, 1)
			assert.NotContains(t, servers.Servers[0].LastError, "not tried again")

			down.Store(false)
			require.NoError(t, ask(ctx, client))
			require.NoError(t, call())
		})
	}
}
