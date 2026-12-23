package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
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
