package hubtest_test

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func TestInterceptAnswersOrLetsThrough(t *testing.T) {
	var calls atomic.Int32
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "a"}}},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, err := io.ReadAll(r.Body) // read, and left to the server all the same
			if err != nil || !strings.Contains(string(body), `"tools/call"`) || calls.Add(1) > 1 {
				return false
			}
			w.WriteHeader(http.StatusTeapot)
			return true
		},
	})
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: server.URL(), HTTPClient: &http.Client{Transport: server.Transport()},
		DisableStandaloneSSE: true,
	}, nil)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	_, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "a"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "teapot")
}

func TestInterceptLeavesTheBody(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "a"}}},
		Intercept: func(_ http.ResponseWriter, r *http.Request) bool {
			_, _ = io.ReadAll(r.Body)
			return false
		},
	})
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: server.URL(), HTTPClient: &http.Client{Transport: server.Transport()},
		DisableStandaloneSSE: true,
	}, nil)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()
	_, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "a"})
	require.NoError(t, err)
}
