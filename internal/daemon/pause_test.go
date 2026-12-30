package daemon

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// pausedDaemon runs a daemon over one server, srv, that was down when a
// passthrough session started, so that it is in its longest pause, and is up again.
func pausedDaemon(t *testing.T) (sock string) {
	t.Helper()
	upstream := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
	upstream.AddTool(&mcp.Tool{Name: "read", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil)
	var down atomic.Bool
	down.Store(true)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.Header().Set("Retry-After", "3600")
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	sock, _, _, _ = startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
	_, session := connectUDSMCPClient(t, sock, ModePassthrough, modernProtocolVersion, nil)
	list, err := session.ListTools(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, list.Tools)
	down.Store(false)
	return sock
}

// A session keeps the servers it starts with, so a pause may not cost it one
// that works again.
func TestASessionThatStartsInThePauseGetsTheServer(t *testing.T) {
	_, session := connectUDSMCPClient(t, pausedDaemon(t), ModePassthrough, modernProtocolVersion, nil)
	list, err := session.ListTools(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, list.Tools, 1)
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "srv__read"})
	require.NoError(t, err)
	assert.False(t, res.IsError)
}

// A call lists on the connection it is sent on, so a server that was never
// listed waits out the pause as a listed one does.
func TestAFirstCallInThePauseIsRefused(t *testing.T) {
	_, err := NewClient(pausedDaemon(t)).CallTool(t.Context(), ToolCallRequest{ID: "srv__read"})
	require.ErrorContains(t, err, `failed to connect to server "srv": server is down, not tried again for`)
}

func TestAResourceOverTheLimitSaysSo(t *testing.T) {
	upstream := mcp.NewServer(&mcp.Implementation{Name: "big", Version: "1"}, nil)
	upstream.AddResource(&mcp.Resource{Name: "big", URI: "file:///big"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{
				{URI: "file:///big", Text: strings.Repeat("x", pool.DefaultResponseBytes+1)},
			}}, nil
		})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	sock, _, _, _ := startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		_, session := connectUDSMCPClient(t, sock, mode, modernProtocolVersion, nil)
		_, err := session.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: "mcp-hub://server/srv/file:///big"})
		require.ErrorContains(t, err, `server "srv" sent an answer over the limit of 64 MiB, which was dropped`, mode)
		assert.NotContains(t, err.Error(), "failed to read body", mode)
	}
}
