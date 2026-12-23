package daemon

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// pickyServer has two tools. It answers a call of "refused" with status, and
// every request with 401 while rejectToken is set.
type pickyServer struct {
	url         string
	status      atomic.Int32
	rejectToken atomic.Bool
}

func startPickyServer(t *testing.T, legacySSE bool) *pickyServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "picky", Version: "1"}, nil)
	for _, name := range []string{"ping", "refused"} {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: "answers pong"},
			func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
			})
	}
	getServer := func(*http.Request) *mcp.Server { return server }
	var inner http.Handler = mcp.NewStreamableHTTPHandler(getServer, nil)
	if legacySSE {
		sse := mcp.NewSSEHandler(getServer, nil)
		inner = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// The first POST of the newer transport is refused, so the client falls back.
			if r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			sse.ServeHTTP(w, r)
		})
	}

	p := &pickyServer{}
	p.status.Store(http.StatusForbidden)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.rejectToken.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"name":"refused"`)) {
				w.WriteHeader(int(p.status.Load()))
				return
			}
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})
	p.url = ts.URL
	return p
}

func startPickyDaemon(t *testing.T, srv *pickyServer) *Client {
	t.Helper()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["picky"] = config.ServerConfig{Transport: config.TransportHTTP, URL: srv.url}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		CacheDir:   filepath.Join(dir, "cache"),
	})
	return NewClient(sock)
}

func TestRefusedToolLeavesServerUsable(t *testing.T) {
	for name, legacySSE := range map[string]bool{"streamable": false, "legacy sse": true} {
		t.Run(name, func(t *testing.T) {
			client := startPickyDaemon(t, startPickyServer(t, legacySSE))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
			require.NoError(t, err)

			_, err = client.CallTool(ctx, ToolCallRequest{ID: "picky__refused"})
			require.ErrorContains(t, err, "403")
			assert.NotContains(t, err.Error(), "authentication required")

			resp, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
			require.NoError(t, err)
			assert.False(t, resp.IsError)

			found, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "picky"})
			require.NoError(t, err)
			assert.Len(t, found.Matches, 2)
		})
	}
}

func TestRejectedTokenKeepsToolsSearchable(t *testing.T) {
	srv := startPickyServer(t, false)
	client := startPickyDaemon(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.NoError(t, err)

	requireSearchable := func(wantStatus string) {
		t.Helper()
		found, err := client.DiscoverTools(ctx, DiscoverRequest{Query: "pong"})
		require.NoError(t, err)
		assert.Len(t, found.Matches, 2)
		listed, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
		require.NoError(t, err)
		require.Len(t, listed.Servers, 1)
		assert.Equal(t, wantStatus, listed.Servers[0].Status)
		assert.Equal(t, 2, listed.Servers[0].ToolCount)
	}

	srv.rejectToken.Store(true)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.ErrorContains(t, err, "401")
	requireSearchable(catalog.StatusAuthRequired)
	servers, err := client.Servers(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, StateAuthRequired, servers.Servers[0].State)
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: client.socketPath, Mode: ModeMeta})
	assert.Contains(t, session.InitializeResult().Instructions, "picky[auth_required]")

	// A full sync while the token is rejected keeps the list too.
	report, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	require.Len(t, report.Servers, 1)
	assert.Equal(t, catalog.SyncStatusAuthRequired, report.Servers[0].Status)
	requireSearchable(catalog.StatusAuthRequired)

	srv.rejectToken.Store(false)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.NoError(t, err)
	requireSearchable(catalog.StatusIndexed)
}

func TestRefusedToolIsAToolErrorInPassthrough(t *testing.T) {
	srv := startPickyServer(t, false)
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["picky"] = config.ServerConfig{Transport: config.TransportHTTP, URL: srv.url}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		CacheDir:   filepath.Join(dir, "cache"),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	res := mustCallTool(ctx, t, session, "picky__refused")
	assert.True(t, res.IsError)
	assert.Contains(t, extractResultText(t, res), "403")
	assert.False(t, mustCallTool(ctx, t, session, "picky__ping").IsError)
}

func TestEventStreamSettingReachesTheUpstream(t *testing.T) {
	srv := config.ServerConfig{Transport: config.TransportHTTP, URL: "http://127.0.0.1:1"}
	on := srv
	on.EventStream = true

	assert.False(t, serverConfigToSpec("s", srv).EventStream)
	assert.True(t, serverConfigToSpec("s", on).EventStream)
	assert.NotEqual(t, catalog.StaticConfigHash(srv), catalog.StaticConfigHash(on), "indexed capabilities differ")
}
