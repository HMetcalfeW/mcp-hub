package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// The rich mock upstream lists these.
var richTools = []string{"error_tool", "missing_type_tool", "nil_schema_tool", "valid_tool"}

func visibilityDaemon(t *testing.T, srv config.ServerConfig) (*Daemon, func(change func(*config.ServerConfig))) {
	t.Helper()
	cfg := config.Default()
	cfg.Servers["rich"] = srv
	d, _ := newDirectBridgeDaemon(t, cfg)
	return d, func(change func(*config.ServerConfig)) {
		_, err := config.Update(d.configPath, func(c *config.Config) error {
			s := c.Servers["rich"]
			change(&s)
			c.Servers["rich"] = s
			return nil
		})
		require.NoError(t, err)
		rec := httptest.NewRecorder()
		d.handleReload(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reload", nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
}

func offered(ctx context.Context, t *testing.T, cs *mcp.ClientSession) []string {
	t.Helper()
	res, err := cs.ListTools(ctx, nil)
	require.NoError(t, err)
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	return names
}

func resultText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	raw, err := json.Marshal(res.Content)
	require.NoError(t, err)
	return string(raw)
}

func TestPassthroughOffersOnlyVisibleToolsAndFollowsAReload(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"2025-11-25", "2026-07-28"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			srv := mockUpstreamConfig(config.ScopeShared, "rich")
			srv.HideTools = []string{"error_*"}
			d, change := visibilityDaemon(t, srv)
			changed := make(chan struct{}, 8)
			cs, acked := connectInMemoryBridgeSessionWithAck(t, d, ModePassthrough, "pt-"+version, passthroughParams{}, version,
				&mcp.ClientOptions{ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) {
					changed <- struct{}{}
				}})
			if version == "2026-07-28" {
				waitForSubscriptionAck(t, acked)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			waitChanged := func() {
				t.Helper()
				select {
				case <-changed:
				case <-time.After(5 * time.Second):
					t.Fatal("no notifications/tools/list_changed")
				}
			}
			call := func(name string) *mcp.CallToolResult {
				t.Helper()
				res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name})
				require.NoError(t, err)
				return res
			}

			assert.Equal(t, []string{"rich__missing_type_tool", "rich__nil_schema_tool", "rich__valid_tool"}, offered(ctx, t, cs))
			unknown := func(name string) {
				t.Helper()
				_, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name})
				require.ErrorContains(t, err, "unknown tool")
			}
			unknown("rich__error_tool")
			// Another spelling is another name, which no session offers.
			unknown("rich__Error_Tool")

			change(func(s *config.ServerConfig) { s.HideTools, s.OnlyTools = nil, []string{"valid_tool", "error_tool"} })
			waitChanged()
			assert.Equal(t, []string{"rich__error_tool", "rich__valid_tool"}, offered(ctx, t, cs))
			assert.Contains(t, resultText(t, call("rich__error_tool")), "tool failed cleanly")
			unknown("rich__nil_schema_tool")

			change(func(s *config.ServerConfig) { s.OnlyTools = nil })
			waitChanged()
			assert.Len(t, offered(ctx, t, cs), len(richTools))
			assert.Contains(t, resultText(t, call("rich__nil_schema_tool")), "nil-schema-ok")

			change(func(s *config.ServerConfig) { s.HideTools = []string{"*"} })
			waitChanged()
			assert.Empty(t, offered(ctx, t, cs))
		})
	}
}

func TestMetaModeAndHTTPRefuseHiddenTools(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	srv := mockUpstreamConfig(config.ScopeShared, "rich")
	srv.HideTools = []string{"error_*", "gone_*"}
	cfg.Servers["rich"] = srv
	sock, _ := startTestDaemonWithInstance(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg),
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
		Version: "1.0.0",
	})
	client := NewClient(sock)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	listed, err := client.ListTools(ctx, ToolsListRequest{})
	require.NoError(t, err)
	require.Len(t, listed.Servers, 1)
	st := listed.Servers[0]
	require.Len(t, st.Tools, len(richTools))
	assert.Equal(t, []string{"gone_*"}, st.Unmatched)
	assert.Nil(t, st.Reason)
	for _, tool := range st.Tools {
		assert.NotEmpty(t, tool.Tier)
		if tool.Name == "error_tool" {
			assert.Equal(t, &Reason{Code: ReasonHidden, Detail: `hide_tools = "error_*"`}, tool.Reason)
			continue
		}
		assert.Nil(t, tool.Reason)
	}

	_, err = client.ListTools(ctx, ToolsListRequest{Server: "nope"})
	require.ErrorContains(t, err, `server "nope" is not available`)

	for _, id := range []string{"rich__error_tool", "rich.error_tool", " rich__error_tool "} {
		for _, tier := range []string{"", "read", "destructive"} {
			_, err = client.CallTool(ctx, ToolCallRequest{ID: id, Tier: tier})
			var apiErr *APIError
			require.ErrorAs(t, err, &apiErr, id)
			assert.Equal(t, http.StatusForbidden, apiErr.StatusCode, id)
			assert.Equal(t, CodeToolHidden, apiErr.Code, id)
			assert.Contains(t, apiErr.Message, `hide_tools = "error_*"`, id)
		}
	}
	// Another spelling is another name: the server has no such tool.
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "rich__ERROR_TOOL"})
	require.ErrorContains(t, err, "status 404")
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "rich__valid_tool"})
	require.NoError(t, err)

	cs := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta, Version: "1.0.0"})
	const manifest = "Servers: rich[3]: missing_type_tool, nil_schema_tool, valid_tool"
	assert.Equal(t, namesNote+manifest, cs.InitializeResult().Instructions)
	tools, err := cs.ListTools(ctx, nil)
	require.NoError(t, err)
	i := slices.IndexFunc(tools.Tools, func(tool *mcp.Tool) bool { return tool.Name == metaToolDiscover })
	assert.True(t, strings.HasSuffix(tools.Tools[i].Description, "\nServers: rich[3]"), tools.Tools[i].Description)
	assert.NotContains(t, tools.Tools[i].Description, "valid_tool", "names are sent once")

	call := func(name string, args map[string]any) *mcp.CallToolResult {
		t.Helper()
		res, callErr := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		require.NoError(t, callErr)
		return res
	}
	found := call(metaToolDiscover, map[string]any{"query": "error", "ids": []string{"rich__error_tool"}})
	assert.Contains(t, resultText(t, found), `not_found\":[\"rich__error_tool`)
	assert.NotContains(t, resultText(t, found), "returns a tool error")
	for _, name := range []string{metaToolCallRead, metaToolCallWrite, metaToolCallDestructive} {
		res := call(name, map[string]any{"id": "rich__error_tool"})
		assert.True(t, res.IsError)
		assert.Contains(t, resultText(t, res), `hide_tools = \"error_*\"`, name)
	}
}

func TestContinuationOfAHiddenToolIsNotSent(t *testing.T) {
	t.Parallel()
	srv := mockUpstreamConfig(config.ScopeShared, "rich")
	srv.HideTools = []string{"error_tool"}
	d, _ := visibilityDaemon(t, srv)
	cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "cont", passthroughParams{}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	b := d.bridges.ensure("cont")
	meta := mrtrCallMeta{method: mcpMethodCallTool, serverName: "rich", targetKey: "rich__error_tool"}
	state, err := b.mrtr.storeNativeEntry(meta, false, nativePhaseForwardUpstream, "up", nil, nil, nil)
	require.NoError(t, err)
	_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "rich__error_tool", RequestState: state})
	require.ErrorContains(t, err, "unknown tool")
}

func TestHiddenToolsLeaveResourcesAndPromptsAlone(t *testing.T) {
	t.Parallel()
	cfg := config.Default()
	srv := bridgeMockServerConfig(config.ScopeShared, "--tag", "alpha")
	srv.HideTools = []string{"*"}
	cfg.Servers["alpha"] = srv
	d, _ := newDirectBridgeDaemon(t, cfg)
	cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "res", passthroughParams{}, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	assert.Empty(t, offered(ctx, t, cs))
	resources, err := cs.ListResources(ctx, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, resources.Resources)
	prompts, err := cs.ListPrompts(ctx, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, prompts.Prompts)
	_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
	require.ErrorContains(t, err, "unknown tool")
}

func TestARepositoryHidesItsOwnToolsOnly(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	global := config.Default()
	mine := mockUpstreamConfig(config.ScopeShared, "rich")
	mine.HideTools = []string{"error_tool"}
	global.Servers["rich"] = mine
	cfgPath := writeTestConfig(t, dir, global)
	repo := createTestGitRepo(t, "hidden")
	theirs := mockUpstreamConfig(config.ScopeShared, "rich")
	theirs.HideTools = []string{"valid_tool"}
	bringBack := mockUpstreamConfig(config.ScopeShared, "rich")
	bringBack.OnlyTools = []string{"error_tool"}
	repoCfg := writeRepoConfig(t, repo, map[string]config.ServerConfig{"repo_srv": theirs, "rich": bringBack})
	trustRepoConfig(t, config.TrustedPath(filepath.Dir(cfgPath)), repoCfg)
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: cfgPath, Version: "1.0.0",
		TrustPath: config.TrustedPath(filepath.Dir(cfgPath)),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for id, setting := range map[string]string{"rich__error_tool": "error_tool", "repo_srv__valid_tool": "valid_tool"} {
		_, status, msg := d.execHTTPToolCall(ctx, ToolCallRequest{ID: id, Cwd: repo})
		assert.Equal(t, http.StatusForbidden, status, id)
		assert.Contains(t, msg, setting, id)
	}
	cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "repo", passthroughParams{cwd: repo}, "", nil)
	names := offered(ctx, t, cs)
	assert.NotContains(t, names, "rich__error_tool")
	assert.NotContains(t, names, "repo_srv__valid_tool")
	assert.Contains(t, names, "rich__valid_tool")
	assert.Contains(t, names, "repo_srv__error_tool")
	d.offerChangedTools()
	assert.Equal(t, names, offered(ctx, t, cs))
}

func TestAPatternThatMatchesNothingIsLogged(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["rich"] = mockUpstreamConfig(config.ScopeShared, "rich")
	var log lockedBuffer
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		Logger: slog.New(slog.NewTextHandler(&log, nil)),
	})
	reload := func() {
		rec := httptest.NewRecorder()
		d.handleReload(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reload", nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	d.discoverTools(t.Context(), DiscoverRequest{Query: "tool"})
	_, err := config.Update(d.configPath, func(c *config.Config) error {
		s := c.Servers["rich"]
		s.HideTools = []string{"error_tools"}
		c.Servers["rich"] = s
		return nil
	})
	require.NoError(t, err)
	reload()
	assert.Equal(t, 1, strings.Count(log.String(), catalog.UnmatchedWarning), log.String())
	assert.Contains(t, log.String(), `error_tools`)
}

func TestPassthroughFollowsAServersNewList(t *testing.T) {
	t.Parallel()
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	add := func(name, description string) {
		up.AddTool(&mcp.Tool{Name: name, Description: description, InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "from " + name}}}, nil
			})
	}
	add("get", "one")
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil))
	t.Cleanup(ts.Close) // after the daemon, which was started later
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, HideTools: []string{"delete"}}
	sock, _ := startTestDaemonWithInstance(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg),
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
		Version: "1.0.0",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	open := func() *mcp.ClientSession {
		return dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough, Version: "1.0.0"})
	}
	cs := open()
	assert.Equal(t, []string{"up__get"}, offered(ctx, t, cs))
	offers := func(cs *mcp.ClientSession, want ...string) {
		t.Helper()
		require.Eventually(t, func() bool { return slices.Equal(offered(ctx, t, cs), want) },
			5*time.Second, 20*time.Millisecond, "want %v", want)
	}

	add("new", "two")
	add("delete", "hidden")
	offers(cs, "up__get", "up__new")
	offers(open(), "up__get", "up__new")
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "up__new"})
	require.NoError(t, err)
	assert.Contains(t, resultText(t, res), "from new")

	// A changed definition replaces the old one, and a dropped tool goes.
	add("new", "three")
	require.Eventually(t, func() bool {
		tools, listErr := cs.ListTools(ctx, nil)
		require.NoError(t, listErr)
		return slices.ContainsFunc(tools.Tools, func(tool *mcp.Tool) bool { return tool.Description == "three" })
	}, 5*time.Second, 20*time.Millisecond)
	up.RemoveTools("get")
	offers(cs, "up__new")

	// The catalog follows too.
	found, err := NewClient(sock).DiscoverTools(ctx, DiscoverRequest{Query: "new"})
	require.NoError(t, err)
	require.Len(t, found.Matches, 1)
	assert.Equal(t, "three", found.Matches[0].Summary)
}

func TestAQueuedCallOfAToolHiddenMeanwhileIsNotSent(t *testing.T) {
	t.Parallel()
	release, started := make(chan struct{}), make(chan struct{}, 1)
	var ran atomic.Int32
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	up.AddTool(&mcp.Tool{Name: "slow", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			started <- struct{}{}
			<-release
			return &mcp.CallToolResult{}, nil
		})
	up.AddTool(&mcp.Tool{
		Name: "get", InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ran.Add(1)
		return &mcp.CallToolResult{}, nil
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil))
	t.Cleanup(ts.Close)

	for _, mode := range []string{"http", ModeMeta, ModePassthrough} {
		cfg := config.Default()
		cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, MaxInflight: 1}
		d, _ := newDirectBridgeDaemon(t, cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "slow-"+mode, passthroughParams{}, "", nil)
		go func() { _, _ = cs.CallTool(ctx, &mcp.CallToolParams{Name: "up__slow"}) }()
		<-started

		answer := make(chan string, 1)
		var queued *mcp.ClientSession
		if mode != "http" {
			queued = connectInMemoryBridgeSession(t, d, mode, "queued-"+mode, passthroughParams{}, "", nil)
		}
		go func() {
			if mode == "http" {
				_, status, msg := d.execHTTPToolCall(ctx, ToolCallRequest{ID: "up__get"})
				answer <- fmt.Sprint(status, " ", msg)
				return
			}
			params := &mcp.CallToolParams{Name: "up__get"}
			if mode == ModeMeta {
				params = &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "up__get"}}
			}
			res, err := queued.CallTool(ctx, params)
			if err != nil {
				answer <- err.Error()
				return
			}
			raw, err := json.Marshal(res.Content)
			answer <- fmt.Sprint(string(raw), err)
		}()
		select {
		case got := <-answer:
			t.Fatalf("%s: the call did not wait for the slot: %s", mode, got)
		case <-time.After(300 * time.Millisecond):
		}

		_, err := config.Update(d.configPath, func(c *config.Config) error {
			s := c.Servers["up"]
			s.HideTools = []string{"get"}
			c.Servers["up"] = s
			return nil
		})
		require.NoError(t, err)
		rec := httptest.NewRecorder()
		d.handleReload(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reload", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		release <- struct{}{}

		got := <-answer
		assert.Contains(t, got, "hide_tools", mode)
		if mode == "http" {
			assert.Contains(t, got, "403 ")
		}
		assert.Zero(t, ran.Load(), mode)
	}
}

// A daemon with one HTTP server, whose connection a call has opened.
func announcedDaemon(t *testing.T, up *mcp.Server, hide []string) (*Daemon, *lockedBuffer) {
	t.Helper()
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil))
	t.Cleanup(ts.Close)
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, HideTools: hide}
	log := &lockedBuffer{}
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		Logger: slog.New(slog.NewTextHandler(log, nil)),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, status, msg := d.execHTTPToolCall(ctx, ToolCallRequest{ID: "up__get"})
	require.Equal(t, http.StatusOK, status, msg)
	return d, log
}

func addTool(up *mcp.Server, name string) {
	up.AddTool(&mcp.Tool{
		Name: name, InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
}

func catalogHas(d *Daemon, name string) bool {
	return slices.ContainsFunc(d.catalogSnapshot().Servers["up"].Tools, func(te catalog.ToolEntry) bool {
		return te.Name == name
	})
}

func TestAnAnnouncedListReachesTheCatalog(t *testing.T) {
	t.Parallel()
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	addTool(up, "get")
	d, _ := announcedDaemon(t, up, nil)
	addTool(up, "later")
	require.Eventually(t, func() bool { return catalogHas(d, "later") }, 5*time.Second, 20*time.Millisecond)
}

func TestAServerThatAnnouncesAfterEveryReadIsReadOncePerSecond(t *testing.T) {
	t.Parallel()
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	addTool(up, "get")
	var (
		lists atomic.Int32
		noisy atomic.Bool
	)
	noisy.Store(true)
	up.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/list" {
				lists.Add(1)
				if noisy.Load() {
					addTool(up, "get")
				}
			}
			return res, err
		}
	})
	d, _ := announcedDaemon(t, up, nil)
	time.Sleep(3 * time.Second)
	got := lists.Load()
	assert.GreaterOrEqual(t, got, int32(2))
	assert.LessOrEqual(t, got, int32(7), "one read a second, and the first ones")

	noisy.Store(false)
	addTool(up, "last")
	require.Eventually(t, func() bool { return catalogHas(d, "last") }, 5*time.Second, 20*time.Millisecond)
}

func TestARenameThatHidingMissesIsLogged(t *testing.T) {
	t.Parallel()
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	addTool(up, "get")
	addTool(up, "delete_repo")
	d, log := announcedDaemon(t, up, []string{"delete_repo"})
	assert.NotContains(t, log.String(), catalog.UnmatchedWarning)

	up.RemoveTools("delete_repo")
	addTool(up, "drop_repo")
	require.Eventually(t, func() bool { return strings.Contains(log.String(), catalog.UnmatchedWarning) },
		5*time.Second, 20*time.Millisecond, log.String())
	assert.Contains(t, log.String(), "patterns=[delete_repo]")

	// Said once, not at each further notice.
	addTool(up, "another")
	require.Eventually(t, func() bool { return catalogHas(d, "another") }, 5*time.Second, 20*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, 1, strings.Count(log.String(), catalog.UnmatchedWarning), log.String())
}

// The new tool is only in the answer, so nothing announces it.
func TestANewSessionReadsTheListOfAServerThatNeverAnnounces(t *testing.T) {
	t.Parallel()
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	addTool(up, "get")
	var grown atomic.Bool
	up.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if list, ok := res.(*mcp.ListToolsResult); ok && grown.Load() {
				list.Tools = append(list.Tools, &mcp.Tool{Name: "later", InputSchema: map[string]any{"type": "object"}})
			}
			return res, err
		}
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil))
	t.Cleanup(ts.Close)
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeShared}
	clock := &testClock{}
	d := newTestDaemonDirect(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		PoolOpts: pool.Options{Now: clock.now}})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	names := func(session string) []string {
		view := d.resolveEffectiveView("")
		var out []string
		for _, h := range d.acquireSessionUpstreams(ctx, session, view, passthroughParams{}) {
			h.readTools(h.upstream)
			for _, tool := range h.listed {
				out = append(out, tool.Name)
			}
		}
		slices.Sort(out)
		return out
	}
	require.Equal(t, []string{"get"}, names("one"))

	grown.Store(true)
	clock.pass(pool.SessionListAge)
	assert.Equal(t, []string{"get", "later"}, names("two"))
	assert.True(t, catalogHas(d, "later"))
}

func TestToolsListSaysWhyAServerHasNoTools(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["gone"] = config.ServerConfig{Transport: config.TransportStdio, Command: filepath.Join(dir, "no-such-program")}
	cfgPath := writeTestConfig(t, dir, cfg)
	repo := createTestGitRepo(t, "untrusted")
	writeRepoConfig(t, repo, map[string]config.ServerConfig{"theirs": mockUpstreamConfig(config.ScopeShared, "rich")})
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: cfgPath, Version: "1.0.0",
		TrustPath: config.TrustedPath(filepath.Dir(cfgPath)),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	got := d.listTools(ctx, ToolsListRequest{Cwd: repo}).Servers
	require.Len(t, got, 2)
	assert.Equal(t, "gone", got[0].Name)
	require.NotNil(t, got[0].Reason)
	assert.Equal(t, catalog.StatusError, got[0].Reason.Code)
	assert.Contains(t, got[0].Reason.Detail, "no-such-program")
	assert.Equal(t, "theirs", got[1].Name)
	require.NotNil(t, got[1].Reason)
	assert.Equal(t, catalog.StatusUntrusted, got[1].Reason.Code)
	assert.Contains(t, got[1].Reason.Detail, "trust")

	// Trusted once and changed since: the reason `hub ls` gives.
	trustRepoConfig(t, config.TrustedPath(filepath.Dir(cfgPath)), filepath.Join(repo, ".mcp-hub.toml"))
	writeRepoConfig(t, repo, map[string]config.ServerConfig{"theirs": mockUpstreamConfig(config.ScopeShared, "meta")})
	got = d.listTools(ctx, ToolsListRequest{Cwd: repo}).Servers
	require.Len(t, got, 2)
	require.NotNil(t, got[1].Reason)
	assert.Equal(t, UntrustedServerMessage("theirs", config.TrustStatusChanged), got[1].Reason.Detail)
}

func TestToolsListMarksANameListedTwice(t *testing.T) {
	t.Parallel()
	cfg := config.Default()
	srv := config.ServerConfig{Transport: config.TransportStdio, Command: "twice"}
	cfg.Servers["twice"] = srv
	def := &mcp.Tool{Name: "get", InputSchema: map[string]any{"type": "object"}}
	cat := catalog.NewCatalog()
	cat.Servers["twice"] = catalog.BuildServerEntry("twice", srv, []*mcp.Tool{def, def}, time.Now(), nil)

	got := listServerTools(cfg, cat, "twice").Tools
	require.Len(t, got, 2)
	assert.Nil(t, got[0].Reason)
	require.NotNil(t, got[1].Reason)
	assert.Equal(t, ReasonUnusable, got[1].Reason.Code)
}

func TestToolsListSaysWhenAnIndexedServerStoppedWorking(t *testing.T) {
	t.Parallel()
	for state, broken := range map[string]int{catalog.StatusError: http.StatusInternalServerError, catalog.StatusAuthRequired: http.StatusUnauthorized} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
			addTool(up, "get")
			var answer atomic.Int32
			mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if status := answer.Load(); status != 0 {
					w.WriteHeader(int(status))
					return
				}
				mcpHandler.ServeHTTP(w, r)
			}))
			t.Cleanup(ts.Close)
			dir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeShared}
			d := newTestDaemonDirect(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			got := d.listTools(ctx, ToolsListRequest{}).Servers[0]
			require.Equal(t, catalog.StatusIndexed, got.Status)
			require.Nil(t, got.Reason)

			// A session that starts now is offered none of its tools.
			answer.Store(int32(broken))
			require.NoError(t, d.pool.EvictShared(ctx, "up"))
			require.Empty(t, d.acquireSessionUpstreams(ctx, "s", d.resolveEffectiveView(""), passthroughParams{}))

			got = d.listTools(ctx, ToolsListRequest{}).Servers[0]
			assert.Equal(t, state, got.Status)
			require.NotNil(t, got.Reason)
			assert.Equal(t, state, got.Reason.Code)
			assert.NotEmpty(t, got.Reason.Detail)
			assert.Len(t, got.Tools, 1, "what it had is still shown")
		})
	}
}
