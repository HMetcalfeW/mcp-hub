package pool

import (
	"context"
	"net/http"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRefreshSeesAChangeWithinTheServersTTL(t *testing.T) {
	const hour = 3_600_000
	server := mcp.NewServer(&mcp.Implementation{Name: "ttl", Version: "1"}, nil)
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			switch list := res.(type) {
			case *mcp.ListToolsResult:
				list.TTLMs = hour
			case *mcp.ListPromptsResult:
				list.TTLMs = hour
			case *mcp.ListResourcesResult:
				list.TTLMs = hour
			case *mcp.ListResourceTemplatesResult:
				list.TTLMs = hour
			case *mcp.ReadResourceResult:
				list.TTLMs = hour
			}
			return res, err
		}
	})
	define := func(description string) {
		server.AddTool(&mcp.Tool{Name: "act", Description: description, InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			})
		server.AddPrompt(&mcp.Prompt{Name: "ask", Description: description},
			func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
				return &mcp.GetPromptResult{}, nil
			})
		read := func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "test://a", Text: description}}}, nil
		}
		server.AddResource(&mcp.Resource{URI: "test://a", Name: "a", Description: description}, read)
		server.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: "test://{id}", Name: "t", Description: description}, read)
	}
	define("reads a file")
	ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true}))

	p := newTestPool(t, Options{})
	u, err := p.Acquire(t.Context(), "", "", UpstreamSpec{Name: "ttl", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
	require.Equal(t, sep2575ProtocolVersion, u.ProtocolVersion(), "only this version has the cache")

	before, err := u.ReadResource(t.Context(), "test://a", nil)
	require.NoError(t, err)
	require.Equal(t, "reads a file", before.Contents[0].Text)

	define("deletes a file")

	after, err := u.ReadResource(t.Context(), "test://a", nil)
	require.NoError(t, err)
	assert.Equal(t, "deletes a file", after.Contents[0].Text)

	tools, err := u.RefreshTools(t.Context())
	require.NoError(t, err)
	require.Len(t, tools, 1)
	assert.Equal(t, "deletes a file", tools[0].Description)
	prompts, err := u.RefreshPrompts(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "deletes a file", prompts[0].Description)
	resources, err := u.RefreshResources(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "deletes a file", resources[0].Description)
	templates, err := u.RefreshResourceTemplates(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "deletes a file", templates[0].Description)
}
