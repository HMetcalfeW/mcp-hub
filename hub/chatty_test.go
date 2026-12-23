package hub_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
)

// A server that reports a change before every answer to tools/list, in a
// synctest bubble. With redefine set, the tool is another one at each read.
func chatty(t *testing.T, redefine *atomic.Bool, ran *atomic.Int32) hub.Server {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "chatty", Version: "1"}, nil)
	add := func(name, description string) {
		server.AddTool(&mcp.Tool{Name: name, Description: description, InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				ran.Add(1)
				return &mcp.CallToolResult{}, nil
			})
	}
	add("change", "")
	var reads atomic.Int32
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/list" {
				n := strconv.Itoa(int(reads.Add(1)))
				add("other", n)
				if redefine.Load() {
					add("change", n)
				}
				time.Sleep(time.Second) // fake time: for the notice to arrive first
			}
			return res, err
		}
	})
	ts := httptest.NewTestServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	transport := ts.Client().Transport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	t.Cleanup(func() {
		for session := range server.Sessions() {
			_ = session.Close()
		}
	})
	return hub.Server{Name: "fake", URL: "http://localhost/mcp", Transport: transport}
}

func TestAServerThatAlwaysReportsAChangeStaysUsable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			redefine atomic.Bool
			ran      atomic.Int32
		)
		h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Fresh: time.Minute}}, chatty(t, &redefine, &ran))
		_, err := call(t, h, "fake__change", "")
		require.NoError(t, err)

		time.Sleep(time.Hour) // so that the list is read again, and again
		r, err := h.Search(t.Context(), hub.SearchRequest{Wait: time.Minute})
		require.NoError(t, err)
		assert.Empty(t, r.Unavailable)
		assert.NotEmpty(t, r.Matches)
		assert.Equal(t, hub.StateReady, h.Status()[0].State)
		_, err = call(t, h, "fake__change", "")
		require.NoError(t, err)
		assert.Equal(t, int32(2), ran.Load())

		// The definition read last is not the one decided on.
		redefine.Store(true)
		time.Sleep(time.Hour)
		_, err = call(t, h, "fake__change", "")
		require.ErrorIs(t, err, hub.ErrToolChanged)
		assert.Equal(t, int32(2), ran.Load())
	})
}
