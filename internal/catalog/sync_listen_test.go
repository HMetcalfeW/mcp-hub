package catalog

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// A cold sync reads a server once, so it asks for no notices: on 2026-07-28
// those come on a stream that go-sdk would keep open beside the read.
func TestColdSyncOpensNoListenStream(t *testing.T) {
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	up.AddTool(&mcp.Tool{Name: "get", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
	serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up },
		&mcp.StreamableHTTPOptions{Stateless: true})
	var listens atomic.Int32
	listened := make(chan struct{})
	once := sync.OnceFunc(func() { close(listened) })
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		switch {
		case bytes.Contains(body, []byte(`"method":"subscriptions/listen"`)):
			listens.Add(1)
			once()
		case bytes.Contains(body, []byte(`"method":"tools/list"`)):
			// go-sdk opens the stream beside the connect: give it time to arrive.
			select {
			case <-listened:
			case <-time.After(time.Second):
			}
		}
		serve.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})

	_, report := SyncServer(t.Context(), "up",
		servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: ts.URL},
		servercfg.PolicyConfig{}, nil, "", pool.Options{})

	require.Equal(t, SyncStatusOK, report.Status)
	assert.Zero(t, listens.Load())
}
