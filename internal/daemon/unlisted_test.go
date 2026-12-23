package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
)

func TestUnlistedArgumentsReachTheCaller(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	server := mcp.NewServer(&mcp.Implementation{Name: "srv", Version: "1"}, nil)
	schema := map[string]any{"type": "object", "properties": map[string]any{"repo": map[string]any{"type": "string"}}}
	for name, destructive := range map[string]bool{"list_items": false, "drop_items": true} {
		server.AddTool(&mcp.Tool{
			Name: name, InputSchema: schema,
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: !destructive, DestructiveHint: new(destructive)},
		}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: `{"ok":true}`}}}, nil
		})
	}
	long := strings.Repeat("x", 4000)
	server.AddTool(&mcp.Tool{Name: "long_items", InputSchema: schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: long}}}, nil
		})
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	t.Cleanup(upstream.Close)

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultDestructive = config.PolicyAsk
	cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: upstream.URL}
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: writeTestConfig(t, runtimeDir, cfg),
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		Version:    "2.0.0",
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const note = `does not list these arguments: "repo_name". It lists: "repo".`
	var prompt string
	client := NewClient(sockPath)
	_, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	sess := dialMetaMCPClient(t, DialMCPOptions{SocketPath: sockPath, Mode: ModeMeta, Version: "2.0.0"}, &mcp.ClientOptions{
		ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			prompt = req.Params.Message
			return &mcp.ElicitResult{Action: "decline"}, nil
		},
	}, nil)
	call := func(tool, id string, args map[string]any) *mcp.CallToolResult {
		res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: map[string]any{"id": id, "args": args}})
		require.NoError(t, err)
		return res
	}

	res := call(metaToolCallRead, "srv__list_items", map[string]any{"repo_name": "r"})
	assert.False(t, res.IsError)
	require.Len(t, res.Content, 2)
	assert.Equal(t, `{"ok":true}`, res.Content[0].(*mcp.TextContent).Text)
	assert.Contains(t, res.Content[1].(*mcp.TextContent).Text, note)
	assert.Len(t, call(metaToolCallRead, "srv__list_items", map[string]any{"repo": "r"}).Content, 1)

	// The note follows the cut, whole, and is no part of the cached result.
	cut, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{
		"id": "srv__long_items", "args": map[string]any{"repo_name": "r"}, "max_bytes": 100,
	}})
	require.NoError(t, err)
	require.Len(t, cut.Content, 2)
	preview := cut.Content[0].(*mcp.TextContent).Text
	assert.Contains(t, preview, "result_id")
	assert.NotContains(t, preview, "mcp-hub:")
	added := cut.Content[1].(*mcp.TextContent).Text
	assert.Contains(t, added, note)
	assert.True(t, strings.HasSuffix(added, "before calling again."), added)
	rest, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{
		"result_id": extractResultID(t, preview), "offset": 3900, "max_bytes": 1000,
	}})
	require.NoError(t, err)
	assert.NotContains(t, extractResultText(t, rest), "mcp-hub:")

	assert.True(t, call(metaToolCallDestructive, "srv__drop_items", map[string]any{"repo_name": "r"}).IsError)
	assert.Contains(t, prompt, note)
	assert.EqualValues(t, 2, calls.Load(), "the declined call is not sent")

	httpCall := func(id string) (*ToolCallResponse, error) {
		return client.CallTool(ctx, ToolCallRequest{ID: id, Args: json.RawMessage(`{"repo_name":"r"}`)})
	}
	out, err := httpCall("srv__list_items")
	require.NoError(t, err)
	assert.Equal(t, []string{"repo_name"}, out.UnlistedArguments)
	assert.Contains(t, out.ArgumentNote, note)
	assert.Len(t, out.Content, 1, "content is the server's alone")
	_, err = httpCall("srv__drop_items")
	require.ErrorContains(t, err, note)
}

func TestNoteStaysOutWhereItCouldMislead(t *testing.T) {
	t.Parallel()

	reply := engine.Reply{Unlisted: engine.Unlisted{Note: "note"}}
	for name, tc := range map[string]struct {
		res   mcp.CallToolResult
		asks  bool
		added bool
	}{
		"server's question": {asks: true},
		"only structured":   {res: mcp.CallToolResult{StructuredContent: map[string]any{}}},
		"no content":        {added: true},
		"error":             {res: mcp.CallToolResult{IsError: true}, added: true},
	} {
		r := reply
		r.NeedsInput = tc.asks
		noteInResult(&tc.res, r)
		assert.Equal(t, tc.added, len(tc.res.Content) == 1, name)
	}
}
