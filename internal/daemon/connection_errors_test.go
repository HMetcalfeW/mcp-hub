package daemon

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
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
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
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
	// loseList, once set, is the status the next tools/list gets.
	loseList atomic.Int32
	gets     atomic.Int32
	posts    atomic.Int32
	calls    atomic.Int32 // tools/call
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
		if r.Method == http.MethodPost {
			p.posts.Add(1)
		}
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
		if r.Method == http.MethodPost && (p.failList.Load() || p.loseList.Load() != 0) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				w.WriteHeader(cmp.Or(int(p.loseList.Swap(0)), http.StatusForbidden))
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
			if bytes.Contains(body, []byte(`"method":"tools/call"`)) {
				p.calls.Add(1)
			}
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
		return catalog.KeepLists(old.Servers["s"], catalog.ServerEntry{StaticConfigHash: hash, AuthRequired: true})
	}
	assert.Len(t, rejected("a").Tools, 1)
	assert.True(t, rejected("a").ToolsStale)
	assert.False(t, old.Servers["s"].ToolsStale, "the catalog in use is not changed")
	assert.Empty(t, rejected("b").Tools, "another server may be behind the same name")
	assert.True(t, rejected("b").AuthRequired)
	first := catalog.ServerEntry{StaticConfigHash: "a", LastError: "first"}
	later := catalog.ServerEntry{StaticConfigHash: "a", LastError: "later"}
	assert.Equal(t, "later", catalog.KeepLists(first, later).LastError, "with nothing to keep, the reason is the latest")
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

// oneServer is sameFiles with the server "s" alone, in the settings of a trusted
// repository where repo is set; cwd is then inside it.
func oneServer(t *testing.T, srv config.ServerConfig, repo bool) (opts Options, cwd string) {
	t.Helper()
	if !repo {
		return sameFiles(t, map[string]config.ServerConfig{"s": srv}), ""
	}
	opts, cwd = sameFiles(t, map[string]config.ServerConfig{}), createTestGitRepo(t, "repo")
	trustRepoConfig(t, opts.TrustPath, writeRepoConfig(t, cwd, map[string]config.ServerConfig{"s": srv}))
	return opts, cwd
}

// restarted is opts for the next daemon, which has a socket and a lock of its own.
func restarted(t *testing.T, opts Options) Options {
	t.Helper()
	opts.RuntimeDir = shortTempDir(t)
	return opts
}

// age makes every failure recorded so far this much older.
func age(d *Daemon, by time.Duration) {
	d.errMu.Lock()
	defer d.errMu.Unlock()
	for key, at := range d.serverErrorAt {
		d.serverErrorAt[key] = at.Add(-by)
	}
}

// A server that could not be listed is listed again: by a search once the failure
// is listAgainAfter old, and by the next daemon at its first search.
func TestAServerThatCouldNotBeListedIsListedAgain(t *testing.T) {
	const variable = "HUB_TEST_LATER_TOKEN"
	signIn := func(t *testing.T, up *faultyServer, opts Options) {
		t.Helper()
		require.NoError(t, auth.NewFileStore(filepath.Join(opts.AuthDir, "tokens.json")).Put(auth.TokenRecord{
			Server: "s", Endpoint: up.url, ClientID: "c",
			Token: &oauth2.Token{AccessToken: "fresh", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))
	}
	for name, tc := range map[string]struct {
		auth    string
		down    int32 // the status the server answers with at first
		repo    bool  // the server is a repository's
		restart bool  // the next search is another daemon's
		want    string
	}{
		"down, up later":                  {down: http.StatusServiceUnavailable, want: catalog.StatusError},
		"down, up for the next daemon":    {down: http.StatusServiceUnavailable, restart: true, want: catalog.StatusError},
		"a repository's, down, up later":  {down: http.StatusServiceUnavailable, repo: true, want: catalog.StatusError},
		"the variable of the token unset": {auth: config.AuthBearer, restart: true, want: catalog.StatusAuthRequired},
		"signed in while no daemon ran":   {auth: config.AuthOAuth, restart: true, want: catalog.StatusAuthRequired},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(variable, "")
			up := startFaultyServer(t)
			up.status.Store(tc.down)
			srv := up.config()
			srv.Auth = tc.auth
			if tc.auth == config.AuthBearer {
				srv.AuthEnv = variable
			}
			opts, cwd := oneServer(t, srv, tc.repo)
			d := newTestDaemonDirect(t, opts)
			search := func() []catalog.ToolMatch {
				return d.discoverTools(t.Context(), DiscoverRequest{Query: "read", Cwd: cwd}).Matches
			}
			status := func() string {
				return d.discoverTools(t.Context(), DiscoverRequest{Server: "*", Cwd: cwd}).Servers[0].Status
			}
			require.Empty(t, search())
			require.Equal(t, tc.want, status())

			up.status.Store(0)
			t.Setenv(variable, "token")
			if tc.auth == config.AuthOAuth {
				signIn(t, up, opts)
			}
			if tc.restart {
				d = newTestDaemonDirect(t, restarted(t, opts))
			} else {
				age(d, listAgainAfter)
			}

			assert.NotEmpty(t, search())
			assert.Equal(t, catalog.StatusIndexed, status())
		})
	}
}

// A listing that fails keeps the tools read before: search still finds them, a
// call gives the reason, and the listings say that the server cannot be used.
func TestAFailedSyncKeepsTheToolsKnown(t *testing.T) {
	up := startFaultyServer(t)
	opts := sameFiles(t, map[string]config.ServerConfig{"s": up.config()})
	sock, _ := startTestDaemonWithInstance(t, opts)
	client := NewClient(sock)
	_, err := client.Sync(t.Context(), SyncRequest{})
	require.NoError(t, err)

	up.status.Store(http.StatusServiceUnavailable)
	report, err := client.Sync(t.Context(), SyncRequest{})
	require.NoError(t, err)
	require.Equal(t, 1, report.Failed)

	found, err := client.DiscoverTools(t.Context(), DiscoverRequest{Query: "read"})
	require.NoError(t, err)
	require.NotEmpty(t, found.Matches)
	_, err = client.CallTool(t.Context(), ToolCallRequest{ID: "s__read"})
	require.ErrorContains(t, err, "Service Unavailable")
	servers, err := client.Servers(t.Context(), "")
	require.NoError(t, err)
	assert.Equal(t, pool.StateError, servers.Servers[0].State)
	listed, err := client.ListTools(t.Context(), ToolsListRequest{})
	require.NoError(t, err)
	assert.Equal(t, catalog.StatusError, listed.Servers[0].Status)
	assert.Len(t, listed.Servers[0].Tools, 2)

	next := newTestDaemonDirect(t, restarted(t, opts))
	assert.NotEmpty(t, next.discoverTools(t.Context(), DiscoverRequest{Query: "read"}).Matches, "after a restart")
}

// A sync reads for a while. A list stored in that time is newer than the one the
// sync kept for a server it could not read.
func TestAFailedSyncDoesNotTakeBackANewerList(t *testing.T) {
	for name, repo := range map[string]bool{"global": false, "a repository's": true} {
		t.Run(name, func(t *testing.T) {
			up := startFaultyServer(t)
			opts, cwd := oneServer(t, up.config(), repo)
			d := newTestDaemonDirect(t, opts)
			require.NotEmpty(t, d.discoverTools(t.Context(), DiscoverRequest{Query: "read", Cwd: cwd}).Matches)
			view := d.resolveEffectiveView(cwd)

			up.status.Store(http.StatusServiceUnavailable)
			synced, report, err := catalog.SyncAll(t.Context(), view.cfg, d.catalogForView(view), "", cwd, d.poolOptsForView(view))
			require.NoError(t, err)
			d.updateServerCatalogTools(view, "s", view.cfg.Servers["s"], []*mcp.Tool{{Name: "newer"}})
			require.NoError(t, d.applySyncResult(t.Context(), view, "", synced, report))

			entry := d.catalogForView(view).Servers["s"]
			require.Len(t, entry.Tools, 1)
			assert.Equal(t, "newer", entry.Tools[0].Name)
		})
	}
}

// A new session that lists a server that had failed puts it right for every listing.
func TestAPassthroughSessionThatListsAFailedServerPutsItRight(t *testing.T) {
	t.Setenv("HUB_TEST_TOKEN", "token")
	for name, down := range map[string]int32{"down": http.StatusServiceUnavailable, "token refused": http.StatusUnauthorized} {
		t.Run(name, func(t *testing.T) {
			up := startFaultyServer(t)
			up.status.Store(down)
			srv := up.config()
			srv.Auth, srv.AuthEnv = config.AuthBearer, "HUB_TEST_TOKEN"
			sock, d := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{"s": srv}))
			client := NewClient(sock)
			found, err := client.DiscoverTools(t.Context(), DiscoverRequest{Query: "read"})
			require.NoError(t, err)
			require.Empty(t, found.Matches)

			up.status.Store(0)
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
			require.Equal(t, []string{"s__erase", "s__read"}, listedNames(t.Context(), t, session))

			servers, err := client.Servers(t.Context(), "")
			require.NoError(t, err)
			assert.Equal(t, pool.StateRunning, servers.Servers[0].State)
			listed, err := client.ListTools(t.Context(), ToolsListRequest{})
			require.NoError(t, err)
			assert.Equal(t, catalog.StatusIndexed, listed.Servers[0].Status)
			found, err = client.DiscoverTools(t.Context(), DiscoverRequest{Query: "read"})
			require.NoError(t, err)
			assert.NotEmpty(t, found.Matches)

			stored := d.catalogSnapshot().Servers["s"].SyncedAt
			again := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
			require.Len(t, listedNames(t.Context(), t, again), 2)
			assert.Equal(t, stored, d.catalogSnapshot().Servers["s"].SyncedAt, "not stored again by each session")
		})
	}
}

// What an earlier daemon found is in the catalog alone, and `hub ls` says it too,
// before anything has tried the server again.
func TestListingsAgreeAfterARestart(t *testing.T) {
	up := startFaultyServer(t)
	up.status.Store(http.StatusServiceUnavailable)
	opts := sameFiles(t, map[string]config.ServerConfig{"s": up.config()})
	first := newTestDaemonDirect(t, opts)
	require.Empty(t, first.discoverTools(t.Context(), DiscoverRequest{Query: "read"}).Matches)

	sock, _ := startTestDaemonWithInstance(t, restarted(t, opts))
	servers, err := NewClient(sock).Servers(t.Context(), "")
	require.NoError(t, err)
	assert.Equal(t, pool.StateError, servers.Servers[0].State)
	assert.Contains(t, servers.Servers[0].LastError, "Service Unavailable")
	listed, err := NewClient(sock).ListTools(t.Context(), ToolsListRequest{})
	require.NoError(t, err)
	assert.Equal(t, catalog.StatusError, listed.Servers[0].Status)
}

// A server that keeps failing is tried once in listAgainAfter, not once in each
// search or listing.
func TestAServerThatKeepsFailingIsNotTriedByEachSearch(t *testing.T) {
	type door func(t *testing.T, client *Client, meta *mcp.ClientSession)
	discover := func(req DiscoverRequest) door {
		return func(t *testing.T, client *Client, _ *mcp.ClientSession) {
			t.Helper()
			_, err := client.DiscoverTools(t.Context(), req)
			require.NoError(t, err)
		}
	}
	search := discover(DiscoverRequest{Query: "read"})
	lookup := discover(DiscoverRequest{IDs: []string{"s__read"}})
	for name, tc := range map[string]struct {
		kept    bool  // the tools were listed before the server failed
		command bool  // a command that does not start, in place of a server over HTTP
		down    int32 // the status of the server over HTTP
		each    bool  // it is tried each time
		ask     door
	}{
		"search": {ask: search},
		"hub tools": {ask: func(t *testing.T, client *Client, _ *mcp.ClientSession) {
			t.Helper()
			_, err := client.ListTools(t.Context(), ToolsListRequest{})
			require.NoError(t, err)
		}},
		"a command":          {command: true, ask: search},
		"lookup, tools kept": {kept: true, ask: lookup},
		"resources, tools kept": {kept: true, ask: func(t *testing.T, _ *Client, meta *mcp.ClientSession) {
			t.Helper()
			_, err := meta.ListResources(t.Context(), nil)
			require.NoError(t, err)
		}},
		// As before: a sign-in counts at once.
		"lookup, token refused": {kept: true, down: http.StatusUnauthorized, each: true, ask: lookup},
	} {
		t.Run(name, func(t *testing.T) {
			up := startFaultyServer(t)
			srv, tries := up.config(), func() int { return int(up.connects.Load()) }
			if tc.command {
				counter := filepath.Join(shortTempDir(t), "starts")
				srv = mockUpstreamConfig(config.ScopeSession, "fail", counter)
				tries = func() int { return countLines(t, counter) }
			}
			sock, d := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{"s": srv}))
			client := NewClient(sock)
			meta := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
			if tc.kept {
				search(t, client, meta)
			}
			up.status.Store(cmp.Or(tc.down, int32(http.StatusServiceUnavailable)))
			mark := tries()
			_, err := client.Sync(t.Context(), SyncRequest{})
			require.NoError(t, err)
			one := tries() - mark // a command is started once for each protocol tried

			want := tries()
			asked := func(times int) {
				t.Helper()
				tc.ask(t, client, meta)
				tc.ask(t, client, meta)
				if tc.each {
					times = 2
				}
				want += times * one
				assert.Equal(t, want, tries())
			}
			asked(0)
			age(d, listAgainAfter-5*time.Second)
			asked(0)
			age(d, 5*time.Second)
			asked(1)
		})
	}
}

// Servers that failed before hold up a search or a listing once and together,
// however many they are. Their lists are read on behind it.
func TestServersThatFailedDoNotAddUpInASearch(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 1500 * time.Millisecond
	const servers = lazySyncConcurrency + 2

	discover := func(t *testing.T, client *Client, req DiscoverRequest) {
		t.Helper()
		_, err := client.DiscoverTools(t.Context(), req)
		require.NoError(t, err)
	}
	resources := func(t *testing.T, _ *Client, meta *mcp.ClientSession, _ []string) {
		t.Helper()
		_, err := meta.ListResources(t.Context(), nil)
		require.NoError(t, err)
	}
	for name, tc := range map[string]struct {
		kept      int  // servers whose tools were listed before they failed
		connected bool // and one that has a connection, with an old list
		ask       func(t *testing.T, client *Client, meta *mcp.ClientSession, ids []string)
	}{
		"search": {ask: func(t *testing.T, client *Client, _ *mcp.ClientSession, _ []string) {
			t.Helper()
			discover(t, client, DiscoverRequest{Query: "read"})
		}},
		"hub tools": {ask: func(t *testing.T, client *Client, _ *mcp.ClientSession, _ []string) {
			t.Helper()
			_, err := client.ListTools(t.Context(), ToolsListRequest{})
			require.NoError(t, err)
		}},
		"lookup by id": {kept: servers, ask: func(t *testing.T, client *Client, _ *mcp.ClientSession, ids []string) {
			t.Helper()
			discover(t, client, DiscoverRequest{IDs: ids})
		}},
		"search and lookup at once": {kept: servers / 2, ask: func(t *testing.T, client *Client, _ *mcp.ClientSession, ids []string) {
			t.Helper()
			discover(t, client, DiscoverRequest{Query: "read", IDs: ids})
		}},
		"resources":                       {kept: servers, ask: resources},
		"resources, with a connected one": {connected: true, ask: resources},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clock := &testClock{}
			ups, cfgs, ids := map[string]*faultyServer{}, map[string]config.ServerConfig{}, []string{}
			for i := range servers {
				id := fmt.Sprintf("s%d", i)
				ups[id] = startFaultyServer(t)
				cfgs[id] = ups[id].config()
				if i < tc.kept {
					ids = append(ids, id+"__read")
				}
			}
			opts := sameFiles(t, cfgs)
			opts.PoolOpts = pool.Options{Now: clock.now}
			sock, d := startTestDaemonWithInstance(t, opts)
			client := NewClient(sock)
			meta := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
			if tc.connected {
				_, err := client.CallTool(t.Context(), ToolCallRequest{ID: "s0__read"})
				require.NoError(t, err)
			}
			// The ones whose tools are kept answer the first search, the others never do.
			fail := func(from, to int) {
				for i := from; i < to; i++ {
					if !tc.connected || i > 0 {
						ups[fmt.Sprintf("s%d", i)].status.Store(http.StatusServiceUnavailable)
					}
				}
			}
			fail(tc.kept, servers)
			discover(t, client, DiscoverRequest{Query: "read"})
			fail(0, tc.kept)
			_, err := client.Sync(t.Context(), SyncRequest{})
			require.NoError(t, err)

			hold := make(chan struct{})
			for _, up := range ups {
				up.status.Store(0)
				up.hold.Store(&hold)
			}
			age(d, listAgainAfter)
			clock.pass(pool.DefaultFresh)
			connects := func() (n int32) {
				for _, up := range ups {
					n += up.connects.Load()
				}
				return n
			}
			before := connects()

			started := time.Now()
			tc.ask(t, client, meta, ids)
			assert.Less(t, time.Since(started), 2*relistWait-100*time.Millisecond, "one wait in all")
			want := before + servers
			if tc.connected {
				want-- // it is read on its connection
			}
			assert.Equal(t, want, connects(), "each was tried")
			if !tc.connected {
				started = time.Now()
				tc.ask(t, client, meta, ids)
				assert.Less(t, time.Since(started), relistWait/2, "the reads have been waited for")
				assert.Equal(t, want, connects())
			}

			close(hold)
			assert.Eventually(t, func() bool {
				for name := range ups {
					entry := d.catalogSnapshot().Servers[name]
					if len(entry.Tools) != 2 || entry.ToolsStale || entry.LastError != "" {
						return false
					}
				}
				return true
			}, 10*time.Second, 20*time.Millisecond, "the reads went on")
		})
	}
}

// A server that was never listed is waited for as long as it takes.
func TestAServerNeverListedIsWaitedFor(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 50 * time.Millisecond
	up := startFaultyServer(t)
	hold := make(chan struct{})
	up.hold.Store(&hold)
	d := newTestDaemonDirect(t, sameFiles(t, map[string]config.ServerConfig{"s": up.config()}))
	time.AfterFunc(10*relistWait, func() { close(hold) })

	assert.NotEmpty(t, d.discoverTools(t.Context(), DiscoverRequest{Query: "read"}).Matches)
}

// A session that is given a connection made before a server failed learns nothing
// new of it: the lists in the catalog stay, and stay stale.
func TestAnOlderConnectionDoesNotPutAFailedServerRight(t *testing.T) {
	up := startFaultyServer(t)
	sock, d := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{"s": up.config()}))
	open := func() {
		t.Helper()
		session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
		require.Len(t, listedNames(t.Context(), t, session), 2)
	}
	open()
	view := d.resolveEffectiveView("")
	d.updateServerCatalogTools(view, "s", view.cfg.Servers["s"], []*mcp.Tool{{Name: "newer"}})
	up.status.Store(http.StatusServiceUnavailable)
	_, err := NewClient(sock).Sync(t.Context(), SyncRequest{})
	require.NoError(t, err)

	open()

	entry := d.catalogSnapshot().Servers["s"]
	require.Len(t, entry.Tools, 1)
	assert.Equal(t, "newer", entry.Tools[0].Name)
	assert.True(t, entry.ToolsStale)
}

// Prompts and resources from before a failure are read again by the next listing
// of them, also when a call has listed the tools meanwhile.
func TestACallAfterAFailureDoesNotPassOldPromptsForNew(t *testing.T) {
	up := startSilentServer(t)
	sock, _ := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{
		"s": {Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeSession},
	}))
	client := NewClient(sock)
	prompts := func() int {
		t.Helper()
		listed, err := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta}).ListPrompts(t.Context(), nil)
		require.NoError(t, err)
		return len(listed.Prompts)
	}
	require.Equal(t, 1, prompts())
	up.refuseList.Store(http.StatusServiceUnavailable)
	report, err := client.Sync(t.Context(), SyncRequest{})
	require.NoError(t, err)
	require.Equal(t, 1, report.Failed)

	addPrompt(up.mcp, "second")
	up.refuseList.Store(0)
	_, err = client.CallTool(t.Context(), ToolCallRequest{ID: "s__get"})
	require.NoError(t, err)

	assert.Equal(t, 2, prompts())
}

// What a server could do before it failed does not refuse a request of it.
func TestCapabilitiesFromBeforeAFailureAreNotGoneBy(t *testing.T) {
	d := newTestDaemonDirect(t, sameFiles(t, map[string]config.ServerConfig{"s": {Transport: config.TransportHTTP, URL: "http://127.0.0.1:1"}}))
	view := d.resolveEffectiveView("")
	srv := view.cfg.Servers["s"]
	known := func() bool {
		_, known := d.coldCatalogCapabilities(&mcpSessionHandle{mode: ModeMeta}, authorizedBridgeServer{
			view: view, srvName: "s", srvCfg: srv, poolKey: "s",
		})
		return known
	}
	d.commitServerCatalogEntry(view, "s", catalog.BuildServerEntryFromSnapshot("s", srv, catalog.ServerSnapshot{}, time.Now(), nil), "", false)
	require.True(t, known())
	d.commitServerCatalogEntry(view, "s", catalog.ServerEntry{Name: "s", StaticConfigHash: catalog.StaticConfigHash(srv), LastError: "down"}, "down", false)
	assert.False(t, known())
}

// A read that hangs under settings changed since does not hold up the read of the
// new ones.
func TestAHungReadOfOlderSettingsIsGivenUp(t *testing.T) {
	bad, good := startFaultyServer(t), startFaultyServer(t)
	bad.status.Store(http.StatusServiceUnavailable)
	opts := sameFiles(t, map[string]config.ServerConfig{"s": bad.config()})
	sock, d := startTestDaemonWithInstance(t, opts)
	search := func(ctx context.Context) []catalog.ToolMatch {
		return d.discoverTools(ctx, DiscoverRequest{Query: "read"}).Matches
	}
	require.Empty(t, search(t.Context()))
	hold := make(chan struct{})
	bad.hold.Store(&hold)
	bad.status.Store(0)
	age(d, listAgainAfter)
	brief, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.Empty(t, search(brief)) // its read goes on

	cfg := config.Default()
	cfg.Servers["s"] = good.config()
	require.NoError(t, config.Save(opts.ConfigPath, cfg))
	_, err := NewClient(sock).Reload(t.Context())
	require.NoError(t, err)

	started := time.Now()
	assert.NotEmpty(t, search(t.Context()))
	assert.Less(t, time.Since(started), 4*time.Second)
}

// A clock set back leaves a failure in the future. It does not keep a server from
// being listed again until the clock has caught up.
func TestAClockSetBackDoesNotPutOffTheNextTry(t *testing.T) {
	up := startFaultyServer(t)
	up.status.Store(http.StatusServiceUnavailable)
	d := newTestDaemonDirect(t, sameFiles(t, map[string]config.ServerConfig{"s": up.config()}))
	require.Empty(t, d.discoverTools(t.Context(), DiscoverRequest{Query: "read"}).Matches)
	up.status.Store(0)
	age(d, -time.Hour)

	assert.NotEmpty(t, d.discoverTools(t.Context(), DiscoverRequest{Query: "read"}).Matches)
}
