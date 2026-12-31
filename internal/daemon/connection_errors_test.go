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
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

// pickyServer has two tools. It answers a call of "refused" with status, and
// every request with 401 while rejectToken is set.
type pickyServer struct {
	url string
	mcp *mcp.Server
	// hangList leaves tools/list unanswered.
	hangList atomic.Bool
	// stop ends the streams that are open.
	stop        func()
	status      atomic.Int32
	rejectToken atomic.Bool
	// offline refuses every request and ends the streams that are open; failList
	// refuses tools/list.
	offline  atomic.Bool
	failList atomic.Bool
	gets     atomic.Int32
}

func startPickyServer(t *testing.T, legacySSE bool) *pickyServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "picky", Version: "1"}, nil)
	for _, name := range []string{"ping", "refused"} {
		addPong(server, name, &mcp.ToolAnnotations{ReadOnlyHint: true})
	}
	server.AddResource(&mcp.Resource{URI: "test://refused", Name: "refused"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{}, nil
		})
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

	p := &pickyServer{mcp: server}
	p.status.Store(http.StatusForbidden)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.offline.Load() {
			if r.Method == http.MethodGet {
				p.gets.Add(1)
			}
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if r.Method == http.MethodGet {
			p.gets.Add(1)
			r.Header.Del("Last-Event-ID") // no events are kept
		}
		if p.hangList.Load() && r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				<-r.Context().Done()
				return
			}
		}
		if p.failList.Load() && r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		if p.rejectToken.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"name":"refused"`)) || bytes.Contains(body, []byte(`"uri":"test://refused"`)) {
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
	p.stop = ts.CloseClientConnections
	return p
}

func addPong(server *mcp.Server, name string, annotations *mcp.ToolAnnotations) {
	mcp.AddTool(server, &mcp.Tool{Name: name, Description: "answers pong", Annotations: annotations},
		func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
		})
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

// A tool approved as read-only may be something else by the time a rejected
// token works again, so its definition is listed before it is used.
func TestDefinitionsAreNotTrustedAfterARejectedToken(t *testing.T) {
	for _, first := range []string{"call", "lookup"} {
		t.Run(first, func(t *testing.T) {
			srv := startPickyServer(t, false)
			client := startPickyDaemon(t, srv)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			call := func() error {
				_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
				return err
			}
			require.NoError(t, call())

			srv.rejectToken.Store(true)
			require.ErrorContains(t, call(), "401")
			// Still found while the token is rejected, also after a failed lookup.
			found, err := client.DiscoverTools(ctx, DiscoverRequest{IDs: []string{"picky__ping"}})
			require.NoError(t, err)
			require.Len(t, found.Tools, 1)
			destructive := true
			addPong(srv.mcp, "ping", &mcp.ToolAnnotations{DestructiveHint: &destructive})
			srv.rejectToken.Store(false)

			if first == "lookup" {
				found, err = client.DiscoverTools(ctx, DiscoverRequest{IDs: []string{"picky__ping"}})
				require.NoError(t, err)
				require.Len(t, found.Tools, 1)
				assert.Equal(t, guard.TierDestructive, found.Tools[0].Tier)
			}
			err = call()
			require.Error(t, err, "the default policy denies a destructive tool")
			assert.Contains(t, err.Error(), "403")
		})
	}
}

// A connection made before the token was rejected proves nothing about it.
func TestOpeningASessionKeepsTheSignInMark(t *testing.T) {
	srv := startPickyServer(t, false)
	client := startPickyDaemon(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.NoError(t, err)
	srv.rejectToken.Store(true)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.ErrorContains(t, err, "401")

	dialTestMCPClient(t, DialMCPOptions{SocketPath: client.socketPath, Mode: ModePassthrough})

	listed, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
	require.NoError(t, err)
	assert.Equal(t, catalog.StatusAuthRequired, listed.Servers[0].Status)
}

// A token rejected from the start leaves nothing to keep.
func TestTokenRejectedWhileConnecting(t *testing.T) {
	srv := startPickyServer(t, false)
	srv.rejectToken.Store(true)
	client := startPickyDaemon(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
	require.ErrorContains(t, err, "401")
	listed, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
	require.NoError(t, err)
	assert.Equal(t, catalog.StatusAuthRequired, listed.Servers[0].Status)
	assert.Zero(t, listed.Servers[0].ToolCount)
}

func TestToolsAreKeptOnlyForTheSameConfig(t *testing.T) {
	old := &catalog.Catalog{Servers: map[string]catalog.ServerEntry{
		"s": {StaticConfigHash: "a", Tools: []catalog.ToolEntry{{Name: "ping"}}},
	}}
	rejected := func(hash string) catalog.ServerEntry {
		return keepToolsWithoutSignIn(old, "s", catalog.ServerEntry{StaticConfigHash: hash, AuthRequired: true})
	}
	assert.Len(t, rejected("a").Tools, 1)
	assert.True(t, rejected("a").ToolsStale)
	assert.False(t, old.Servers["s"].ToolsStale, "the catalog in use is not changed")
	assert.Empty(t, rejected("b").Tools, "another server may be behind the same name")
	assert.True(t, rejected("b").AuthRequired)
}

func TestRejectedTokenOnARepositoryServer(t *testing.T) {
	srv := startPickyServer(t, false)
	dir := shortTempDir(t)
	cfgPath := writeTestConfig(t, dir, config.Default())
	repo := createTestGitRepo(t, "repo")
	repoCfg := writeRepoConfig(t, repo, map[string]config.ServerConfig{
		"picky": {Transport: config.TransportHTTP, URL: srv.url},
	})
	trustRepoConfig(t, config.TrustedPath(dir), repoCfg)
	sock, _, _ := startTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: cfgPath, CacheDir: filepath.Join(dir, "cache")})
	client := NewClient(sock)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping", Cwd: repo})
	require.NoError(t, err)
	srv.rejectToken.Store(true)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "picky__ping", Cwd: repo})
	require.ErrorContains(t, err, "401")

	report, err := client.Sync(ctx, SyncRequest{Cwd: repo})
	require.NoError(t, err)
	require.Len(t, report.Servers, 1)
	require.Equal(t, catalog.SyncStatusAuthRequired, report.Servers[0].Status)

	found, err := client.DiscoverTools(ctx, DiscoverRequest{Query: "pong", Cwd: repo})
	require.NoError(t, err)
	assert.Len(t, found.Matches, 2)
	listed, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*", Cwd: repo})
	require.NoError(t, err)
	require.Len(t, listed.Servers, 1)
	assert.Equal(t, catalog.StatusAuthRequired, listed.Servers[0].Status)
}

func TestRefusedResourceReadInTheBridge(t *testing.T) {
	srv := startPickyServer(t, false)
	client := startPickyDaemon(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: client.socketPath, Mode: ModePassthrough})

	list, err := session.ListResources(ctx, nil)
	require.NoError(t, err)
	require.Len(t, list.Resources, 1)
	_, err = session.ReadResource(ctx, &mcp.ReadResourceParams{URI: list.Resources[0].URI})
	require.ErrorContains(t, err, "403 Forbidden")
	assert.NotContains(t, err.Error(), "authentication required")
	assert.False(t, mustCallTool(ctx, t, session, "picky__ping").IsError)
}

// What a server changed while its event stream was away was never announced, so
// it is listed again before the next use.
func TestListsAreReadAgainAfterAGapInTheStream(t *testing.T) {
	for name, tc := range map[string]struct {
		mode      string
		listFirst bool
	}{
		"call first":             {mode: ModeMeta},
		"listing first":          {mode: ModeMeta, listFirst: true},
		"call first passthrough": {mode: ModePassthrough},
	} {
		mode := tc.mode
		t.Run(name, func(t *testing.T) {
			srv := startPickyServer(t, false)
			client := startPickyDaemon(t, srv)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: client.socketPath, Mode: mode})
			call := func() error {
				_, err := client.CallTool(ctx, ToolCallRequest{ID: "picky__ping"})
				return err
			}
			resources := func() int {
				list, err := session.ListResources(ctx, nil)
				require.NoError(t, err)
				return len(list.Resources)
			}
			require.NoError(t, call())
			require.Equal(t, 1, resources())
			require.Eventually(t, func() bool { return srv.gets.Load() > 0 }, 5*time.Second, 10*time.Millisecond)

			srv.offline.Store(true)
			before := srv.gets.Load()
			srv.stop()
			// Until the stream has been found gone and refused.
			require.Eventually(t, func() bool { return srv.gets.Load() > before }, 10*time.Second, 10*time.Millisecond)
			destructive := true
			addPong(srv.mcp, "ping", &mcp.ToolAnnotations{DestructiveHint: &destructive})
			srv.mcp.AddResource(&mcp.Resource{URI: "test://new", Name: "new"},
				func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
					return &mcp.ReadResourceResult{}, nil
				})
			srv.offline.Store(false)

			if tc.listFirst {
				assert.Equal(t, 2, resources())
			}
			// A call does not run on the old list, also when the new one fails.
			srv.failList.Store(!tc.listFirst)
			if mode == ModePassthrough {
				// The session's own connection, before anything else lists again.
				assert.True(t, mustCallTool(ctx, t, session, "picky__ping").IsError)
			}
			require.Error(t, call())
			srv.failList.Store(false)
			err := call()
			require.Error(t, err, "the default policy denies a destructive tool")
			assert.Contains(t, err.Error(), "denied")
			assert.Equal(t, 2, resources())
		})
	}
}

// Servers that do not answer hold a listing up once, not each in turn.
func TestHungServersDoNotAddUpInAListing(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = time.Second

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			dir := shortTempDir(t)
			cfg := config.Default()
			servers := map[string]*pickyServer{}
			for _, name := range []string{"one", "two", "three", "well"} {
				servers[name] = startPickyServer(t, false)
				cfg.Servers[name] = config.ServerConfig{Transport: config.TransportHTTP, URL: servers[name].url}
			}
			sock, _, _ := startTestDaemon(t, Options{
				RuntimeDir: dir,
				ConfigPath: writeTestConfig(t, dir, cfg),
				CacheDir:   filepath.Join(dir, "cache"),
			})
			client := NewClient(sock)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			for name := range servers {
				_, err := client.CallTool(ctx, ToolCallRequest{ID: name + "__ping"})
				require.NoError(t, err)
			}

			for name, srv := range servers {
				require.Eventually(t, func() bool { return srv.gets.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
				srv.hangList.Store(name != "well")
				before := srv.gets.Load()
				srv.stop()
				require.Eventually(t, func() bool { return srv.gets.Load() > before }, 10*time.Second, 10*time.Millisecond)
			}
			servers["well"].mcp.AddResource(&mcp.Resource{URI: "test://new", Name: "new"},
				func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
					return &mcp.ReadResourceResult{}, nil
				})

			// A session opened now waits no longer than one opened before.
			for _, s := range []*mcp.ClientSession{session, dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})} {
				started := time.Now()
				list, err := s.ListResources(ctx, nil)
				require.NoError(t, err)
				assert.Less(t, time.Since(started), 2500*time.Millisecond)
				// Those that did not answer show what was read before.
				assert.Len(t, list.Resources, 5)
			}
		})
	}
}

// faultyServer is a countedServer that a test turns bad.
type faultyServer struct {
	*countedServer
	status atomic.Int32                  // when set, every request is answered with it
	hold   atomic.Pointer[chan struct{}] // when set, tools/list waits until it is closed
}

func startFaultyServer(t *testing.T) *faultyServer {
	t.Helper()
	f, done := &faultyServer{}, make(chan struct{})
	f.countedServer = startCountedServer(t, func(w http.ResponseWriter, r *http.Request, method string) bool {
		if status := f.status.Load(); status != 0 {
			w.WriteHeader(int(status))
			return true
		}
		if hold := f.hold.Load(); hold != nil && method == "tools/list" {
			select {
			case <-*hold:
			case <-r.Context().Done():
			case <-done:
			}
		}
		return false
	})
	t.Cleanup(func() { close(done) })
	return f
}

func (f *faultyServer) config() config.ServerConfig {
	return config.ServerConfig{Transport: config.TransportHTTP, URL: f.url, Scope: config.ScopeShared}
}

// sameFiles is options for daemons that follow each other over the same files.
func sameFiles(t *testing.T, servers map[string]config.ServerConfig) Options {
	t.Helper()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers = servers
	return Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), TrustPath: config.TrustedPath(dir),
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
	}
}
