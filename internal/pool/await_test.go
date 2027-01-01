package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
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

// answering is a server whose tool lists, once broken is set, are result in a body of the type.
func answering(t *testing.T, broken *atomic.Bool, mediaType, result string) string {
	t.Helper()
	server := newTestHTTPMCPServer(nil)
	sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	return newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var msg struct {
			ID     json.RawMessage
			Method string
		}
		if !broken.Load() || json.Unmarshal(body, &msg) != nil || msg.Method != "tools/list" {
			sessions.ServeHTTP(w, r)
			return
		}
		answer := `{"jsonrpc":"2.0","id":` + string(msg.ID) + `,"result":` + result + `}`
		if mediaType == "text/event-stream" {
			answer = "event: message\ndata: " + answer + "\n\n"
		}
		w.Header().Set("Content-Type", mediaType)
		_, _ = io.WriteString(w, answer)
	})).URL
}

func TestAListThatCannotBeUsedIsNotWaitedOnWhereTheConnectionStays(t *testing.T) {
	const limit = 1 << 16
	for name, c := range map[string]struct{ mediaType, result, says string }{
		"a result of another shape": {"application/json", `{"tools":"none"}`, "cannot unmarshal"},
		"an event over the limit": {
			"text/event-stream", `{"tools":[],"pad":"` + strings.Repeat("a", limit) + `"}`, "over the size limit",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var broken atomic.Bool
			url := answering(t, &broken, c.mediaType, c.result) // first, so that it closes last
			p := newTestPool(t, Options{})
			u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{
				Name: "up", Transport: TransportHTTP, URL: url, ResponseBytes: limit,
			})
			require.NoError(t, err)
			broken.Store(true)

			start := time.Now()
			_, err = u.RefreshTools(context.Background())

			require.ErrorContains(t, err, c.says)
			assert.Less(t, time.Since(start), endWait/2)
			assert.True(t, u.Healthy())
		})
	}
}

// The pool asks about a session refused with an error for no request, whatever the request was. A
// server that gave no session has none to forget.
func TestAResourceReadOnAForgottenSessionSaysItWasReset(t *testing.T) {
	for name, stateless := range map[string]bool{"a session": false, "no session": true} {
		t.Run(name, func(t *testing.T) {
			sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) },
				&mcp.StreamableHTTPOptions{Stateless: stateless})
			var forgotten atomic.Bool
			var pings atomic.Int64
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !forgotten.Load() {
					sessions.ServeHTTP(w, r)
					return
				}
				if body, _ := io.ReadAll(r.Body); bytes.Contains(body, []byte(`"method":"ping"`)) {
					pings.Add(1)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":"server-error","error":{"code":-32600,"message":"no session"}}`)
			}))
			p := newTestPool(t, Options{})
			u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{Name: "up", Transport: TransportHTTP, URL: ts.URL})
			require.NoError(t, err)
			forgotten.Store(true)

			_, err = u.ReadResource(context.Background(), "file:///gone", nil)

			require.Error(t, err)
			assert.Equal(t, !stateless, errors.Is(err, ErrSessionReset), err)
			assert.Equal(t, stateless, u.Healthy())
			assert.Equal(t, !stateless, pings.Load() == 1, "asked only where there is a session")
		})
	}
}
