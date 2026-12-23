package daemon

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

type wireLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *wireLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *wireLog) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	lines := strings.Split(w.buf.String(), "\n")
	w.buf.Reset()
	return lines
}

// The client SDK runs its handlers after the response can already have returned,
// so the order is read off the wire.
func TestProgressPrecedesResponseOnTheWire(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	httpSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{tag: "order-http"})
	cfg := config.Default()
	cfg.Servers["prog"] = mockUpstreamConfig(config.ScopeSession, "progress")
	cfg.Servers["rhttp"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       httpSrv.server.URL,
		Scope:     config.ScopeShared,
	}
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: writeTestConfig(t, runtimeDir, cfg),
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := DialMCP(ctx, DialMCPOptions{SocketPath: sockPath, Mode: ModePassthrough, Version: "1.0.0"})
	require.NoError(t, err)
	wire := &wireLog{}
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	sess, err := client.Connect(ctx, &mcp.LoggingTransport{
		Transport: &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn},
		Writer:    wire,
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sess.Close() })

	for _, tc := range []struct {
		name, tool string
		token      any
	}{
		{"stdio string token", "prog__emit_progress", "str-tok"},
		{"stdio numeric token", "prog__emit_progress", int64(42)},
		{"http string token", "rhttp__emit_progress", "http-tok"},
		{"http numeric token", "rhttp__emit_progress", int64(99)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire.take()
			params := &mcp.CallToolParams{Name: tc.tool, Arguments: map[string]any{"steps": 3}}
			params.SetProgressToken(tc.token)
			_, err := sess.CallTool(ctx, params)
			require.NoError(t, err)

			before, answered := 0, false
			for _, line := range wire.take() {
				if strings.HasPrefix(line, "read: ") && strings.Contains(line, `"result"`) {
					answered = true
					break
				}
				if strings.HasPrefix(line, "read: ") && strings.Contains(line, "notifications/progress") {
					before++
				}
			}
			assert.True(t, answered)
			assert.Equal(t, 3, before)
		})
	}
}
