package pool

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// With another call on the connection, go-sdk reports the end of it only after
// the server has answered the DELETE of the session.
func TestAListReadThatEndsTheConnectionReturnsWithItEnded(t *testing.T) {
	server := newTestHTTPMCPServer(nil)
	entered, release := make(chan struct{}), make(chan struct{})
	server.AddTool(&mcp.Tool{Name: "slow", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(entered)
			<-release
			return &mcp.CallToolResult{}, nil
		})
	sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	var forgotten atomic.Bool
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !forgotten.Load() {
			sessions.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete {
			time.Sleep(400 * time.Millisecond)
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	p := newTestPool(t, Options{})
	answer := sync.OnceFunc(func() { close(release) })
	t.Cleanup(answer)
	u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{Name: "up", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
	called := make(chan error, 1)
	go func() {
		_, err := u.CallTool(context.Background(), "slow", nil)
		called <- err
	}()
	<-entered
	forgotten.Store(true)

	_, err = u.RefreshTools(context.Background())
	require.ErrorContains(t, err, "Bad Request")
	assert.False(t, u.Healthy())
	answer()
	require.Error(t, <-called)
}

// Nothing is waited for where the connection stays.
func TestAwaitEndReturnsAtOnceWhereTheConnectionStays(t *testing.T) {
	u := &Upstream{done: make(chan struct{})} // which never ends
	for name, err := range map[string]error{
		"an answer with an error": &jsonrpc.Error{Code: -32603},
		"a 403 on legacy SSE":     keptError{auth.ErrForbidden},
		"a list that timed out":   fmt.Errorf("calling: %w", context.DeadlineExceeded),
	} {
		start := time.Now()
		u.awaitEnd(t.Context(), err)
		assert.Less(t, time.Since(start), endWait, name)
	}
}
