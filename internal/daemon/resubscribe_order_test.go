package daemon

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// A request that restarts a server must not return before the server has the
// subscriptions again, or the caller's next change goes unreported. The server
// is slow to subscribe so that an early return is certain to be seen.
func TestRestartingRequestReturnsAfterResubscribe(t *testing.T) {
	t.Parallel()

	subCounter := filepath.Join(shortTempDir(t), "subs.log")
	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "slow-sub",
		"--sub-counter", subCounter,
		"--sub-delay-ms", "500",
		"--legacy-only",
	)
	d, _ := newDirectBridgeDaemon(t, cfg)
	d.subHub.resubscribeWait = time.Hour // the bound has its own test
	cs := connectInMemoryBridgeSession(t, d, ModeMeta, "slow-sub", passthroughParams{}, "2025-11-25", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/alpha/file:///README.md"
	require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	_, _ = cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__crash_process"},
	})
	require.Eventually(t, func() bool { return len(d.pool.Status()) == 0 }, 5*time.Second, 20*time.Millisecond)

	// Two at once: the one that did not start the server must wait as well.
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
			assert.NoError(t, err)
			assert.Len(t, readCounterLines(subCounter), 2, "returned before the server was subscribed again")
		}()
	}
	wg.Wait()
}

// restartWithMarker subscribes, crashes the server and leaves marker behind, so
// that the next instance meets it when the subscription is restored.
func restartWithMarker(t *testing.T, flag string) (d *Daemon, cs *mcp.ClientSession, srvCfg config.ServerConfig, subCounter string) {
	t.Helper()
	dir := shortTempDir(t)
	subCounter = filepath.Join(dir, "subs.log")
	marker := filepath.Join(dir, "marker")

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "restart", "--sub-counter", subCounter, flag, marker, "--legacy-only")
	d, _ = newDirectBridgeDaemon(t, cfg)
	cs = connectInMemoryBridgeSession(t, d, ModeMeta, "restart", passthroughParams{}, "2025-11-25", nil)

	require.NoError(t, cs.Subscribe(t.Context(), &mcp.SubscribeParams{URI: "mcp-hub://server/alpha/file:///README.md"}))
	_, _ = cs.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__crash_process"},
	})
	require.Eventually(t, func() bool { return len(d.pool.Status()) == 0 }, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, os.WriteFile(marker, []byte("x"), 0o600))
	return d, cs, cfg.Servers["alpha"], subCounter
}

func TestAcquireDoesNotWaitAfterCancel(t *testing.T) {
	t.Parallel()

	d, _, srvCfg, subCounter := restartWithMarker(t, "--hang-sub-file")
	d.subHub.resubscribeWait = time.Hour // only the context can end the wait

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got := make(chan error, 1)
	go func() {
		_, err := d.acquireUpstream(ctx, d.resolveEffectiveView(""), "restart", "", "alpha", srvCfg)
		got <- err
	}()
	waitForCounterLines(t, subCounter, 2) // the restored subscription now hangs
	cancel()

	select {
	case err := <-got:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a cancelled caller was still held for the subscriptions")
	}
}

// A session that is starting must not wait: it has made no request yet.
func TestSessionStartDoesNotWaitForResubscribe(t *testing.T) {
	t.Parallel()

	d, _, _, _ := restartWithMarker(t, "--hang-sub-file")
	d.subHub.resubscribeWait = time.Hour

	started := make(chan int, 1)
	go func() {
		view := d.resolveEffectiveView("")
		started <- len(d.acquireSessionUpstreams(context.Background(), "new-session", view, passthroughParams{}))
	}()
	select {
	case n := <-started:
		assert.Equal(t, 1, n)
	case <-time.After(5 * time.Second):
		t.Fatal("session start was held for another session's subscriptions")
	}
}

func TestAwaitResubscribeIsForStdioOnly(t *testing.T) {
	t.Parallel()

	h := &subscriptionHub{}
	assert.False(t, h.awaitResubscribe(t.Context(), pool.TransportHTTP, make(chan struct{})))
}

func TestLiveUpstreamNilGuards(t *testing.T) {
	t.Parallel()

	spec := pool.UpstreamSpec{Name: "alpha", Command: "echo", Scope: pool.ScopeShared}

	t.Run("nil hub returns nil", func(t *testing.T) {
		var h *subscriptionHub
		assert.Nil(t, h.liveUpstream("alpha", "", spec))
	})

	t.Run("empty pool key returns nil", func(t *testing.T) {
		h := &subscriptionHub{liveUpstreams: make(map[upstreamInstanceKey]liveUpstreamRef)}
		assert.Nil(t, h.liveUpstream("", "", spec))
	})

	t.Run("nil upstream entry is evicted and returns nil", func(t *testing.T) {
		key := upstreamInstanceKey{poolKey: "alpha"}
		h := &subscriptionHub{
			liveUpstreams: map[upstreamInstanceKey]liveUpstreamRef{
				key: {upstream: nil},
			},
		}
		assert.Nil(t, h.liveUpstream("alpha", "", spec))
		assert.NotContains(t, h.liveUpstreams, key)
	})

	t.Run("healthy upstream returns nil on spec mismatch without evicting", func(t *testing.T) {
		cfg := config.Default()
		srvCfg := bridgeMockServerConfig(config.ScopeShared, "--tag", "spec-check", "--legacy-only")
		cfg.Servers["alpha"] = srvCfg
		d, _ := newDirectBridgeDaemon(t, cfg)

		u, err := d.acquireUpstream(t.Context(), d.resolveEffectiveView(""), "spec-sess", "", "alpha", srvCfg)
		require.NoError(t, err)
		require.NotNil(t, u)

		wantSpec := serverConfigToSpec("alpha", srvCfg)
		assert.Same(t, u, d.subHub.liveUpstream("alpha", "", wantSpec))

		otherSpec := pool.UpstreamSpec{Name: "alpha", Command: "other", Scope: pool.ScopeShared}
		assert.Nil(t, d.subHub.liveUpstream("alpha", "", otherSpec))
		assert.Same(t, u, d.subHub.liveUpstream("alpha", "", wantSpec))
	})
}

// The wait counts from the restart: a server that never answers holds its
// callers once, not one after the other.
func TestCallersOfAHangingServerWaitOnce(t *testing.T) {
	t.Parallel()

	d, _, srvCfg, _ := restartWithMarker(t, "--hang-sub-file")
	d.subHub.resubscribeWait = 500 * time.Millisecond

	start := time.Now()
	for range 20 {
		_, err := d.acquireUpstream(t.Context(), d.resolveEffectiveView(""), "restart", "", "alpha", srvCfg)
		require.NoError(t, err)
	}
	took := time.Since(start)
	assert.GreaterOrEqual(t, took, 500*time.Millisecond, "the restarting call must wait")
	assert.Less(t, took, 5*time.Second, "20 waits of 500 ms: each call waited again")
}

// A server that the restored subscription ends must not take the request with it.
func TestReadSurvivesServerThatDiesOnResubscribe(t *testing.T) {
	t.Parallel()

	_, cs, _, _ := restartWithMarker(t, "--die-once-sub-file")
	_, err := cs.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: "mcp-hub://server/alpha/file:///README.md"})
	require.NoError(t, err)
}
