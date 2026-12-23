package pool

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Something between client and server may end an idle stream at once. That
// must not end the session, and by default no such stream is opened.
func TestStandaloneStreamIsOptional(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "cut", Version: "1"}, &mcp.ServerOptions{
		SubscribeHandler:   func(_ context.Context, _ *mcp.SubscribeRequest) error { return nil },
		UnsubscribeHandler: func(_ context.Context, _ *mcp.UnsubscribeRequest) error { return nil },
	})
	server.AddTool(&mcp.Tool{Name: "ping", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
	server.AddResource(&mcp.Resource{URI: "test://a", Name: "a"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	var gets atomic.Int32
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			return
		}
		handler.ServeHTTP(w, r)
	}))

	acquire := func(t *testing.T, eventStream bool) *Upstream {
		t.Helper()
		p := newTestPool(t, Options{})
		u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{
			Name: "cut", Transport: TransportHTTP, URL: ts.URL, EventStream: eventStream,
		})
		require.NoError(t, err)
		return u
	}

	t.Run("off", func(t *testing.T) {
		u := acquire(t, false)
		assert.False(t, u.ServerCapabilities().Resources.Subscribe, "updates could not arrive")
		assert.Never(t, func() bool { return gets.Load() > 0 || !u.Healthy() }, 500*time.Millisecond, 20*time.Millisecond)
		_, err := u.CallTool(t.Context(), "ping", nil)
		require.NoError(t, err)
	})

	t.Run("on", func(t *testing.T) {
		u := acquire(t, true)
		assert.True(t, u.ServerCapabilities().Resources.Subscribe)
		assert.Eventually(t, func() bool { return gets.Load() > 0 }, 5*time.Second, 20*time.Millisecond)
	})
}

func TestEventStreamIsPartOfTheSpec(t *testing.T) {
	spec := UpstreamSpec{Name: "s", Transport: TransportHTTP, URL: "http://127.0.0.1:1"}
	on := spec
	on.EventStream = true
	assert.False(t, spec.Equal(on), "a reload must reconnect")
}
