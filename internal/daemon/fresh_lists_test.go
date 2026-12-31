package daemon

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// testClock is the pool's clock, moved on by a test.
type testClock struct{ ahead atomic.Int64 }

func (c *testClock) now() time.Time       { return time.Now().Add(time.Duration(c.ahead.Load())) }
func (c *testClock) pass(d time.Duration) { c.ahead.Add(int64(d)) }

// silentServer changes its tools and sends no notice.
type silentServer struct {
	mcp        *mcp.Server
	url        string
	lists      atomic.Int32
	refuseList atomic.Int64 // answer tools/list with this status
	hangList   atomic.Bool
	refuseAll  atomic.Bool // answer every request with 401
	// otherLists counts resources/list, resources/templates/list and
	// prompts/list; refusePrompts fails the last of them, and holdPrompts keeps
	// it waiting until it is closed.
	otherLists    atomic.Int32
	refusePrompts atomic.Bool
	holdPrompts   atomic.Pointer[chan struct{}]
}

func startSilentServer(t *testing.T) *silentServer {
	t.Helper()
	s := &silentServer{mcp: mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"},
		&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{
			Tools: &mcp.ToolCapabilities{}, Prompts: &mcp.PromptCapabilities{}, Resources: &mcp.ResourceCapabilities{},
		}})}
	addTool(s.mcp, "get")
	addPrompt(s.mcp, "first")
	serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp }, nil)
	done := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.refuseAll.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			for _, list := range []string{"resources/list", "resources/templates/list", "prompts/list"} {
				if bytes.Contains(body, []byte(`"method":"`+list+`"`)) {
					s.otherLists.Add(1)
				}
			}
			if bytes.Contains(body, []byte(`"method":"prompts/list"`)) {
				if s.refusePrompts.Load() {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if hold := s.holdPrompts.Load(); hold != nil {
					select {
					case <-*hold:
					case <-r.Context().Done():
						return
					case <-done:
						return
					}
				}
			}
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				s.lists.Add(1)
				if status := s.refuseList.Load(); status != 0 {
					w.WriteHeader(int(status))
					return
				}
				if s.hangList.Load() {
					select {
					case <-r.Context().Done():
					case <-done:
					}
					return
				}
			}
		}
		serve.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		close(done)
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}

func silentDaemon(t *testing.T) (*silentServer, *testClock, string, *Daemon) {
	t.Helper()
	up, clock := startSilentServer(t), &testClock{}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}
	sock, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		PoolOpts:   pool.Options{Now: clock.now},
	})
	return up, clock, sock, d
}

func listedNames(ctx context.Context, t *testing.T, session *mcp.ClientSession) []string {
	t.Helper()
	listed, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	var out []string
	for _, tool := range listed.Tools {
		out = append(out, tool.Name)
	}
	return out
}

func TestAnOpenSessionListsWhatAnOldListMissed(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	addTool(up.mcp, "later")
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session), "the list is not old yet")

	clock.pass(pool.DefaultFresh)

	assert.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))
	assert.True(t, catalogHas(d, "later"))
}

func TestACallOnAnOldListOffersWhatItReadAgain(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	changed := make(chan struct{}, 8)
	session := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)
	addTool(up.mcp, "later")
	clock.pass(pool.DefaultFresh)

	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)

	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("the session was not told of the tool")
	}
	assert.True(t, catalogHas(d, "later"))
}

func TestAnOldListThatIsRefusedRecordsTheSignIn(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get"})
	require.NoError(t, err)
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)
	up.refuseList.Store(http.StatusUnauthorized)
	clock.pass(pool.DefaultFresh)

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__get"})

	require.Error(t, err)
	_, authErrs := d.serverErrorsSnapshot()
	assert.True(t, authErrs["up"])

	res := mustCallTool(ctx, t, session, "up__get")
	require.True(t, res.IsError)
	text := res.Content[0].(*mcp.TextContent).Text
	assert.Contains(t, text, `authentication required for server "up"`)
	assert.NotContains(t, text, "tools/list")
}

// It could be called before its list was old, and nothing says that the list
// changed.
func TestAServerThatRefusesToListIsStillCalled(t *testing.T) {
	t.Parallel()
	up, clock, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	meta := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	passthrough := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	doors := map[string]func() (bool, error){
		"http": func() (bool, error) {
			res, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get"})
			return err == nil && !res.IsError, err
		},
		"meta": func() (bool, error) {
			res, err := meta.CallTool(ctx, &mcp.CallToolParams{Name: "call_read", Arguments: map[string]any{"id": "up__get"}})
			return err == nil && !res.IsError, err
		},
		"passthrough": func() (bool, error) {
			res, err := passthrough.CallTool(ctx, &mcp.CallToolParams{Name: "up__get"})
			return err == nil && !res.IsError, err
		},
	}
	for door, call := range doors {
		ok, err := call()
		require.NoError(t, err, door)
		require.True(t, ok, door)
	}
	up.refuseList.Store(http.StatusTooManyRequests)
	for door, call := range doors {
		clock.pass(pool.DefaultFresh)
		before := up.lists.Load()
		for range 2 {
			ok, err := call()
			require.NoError(t, err, door)
			assert.True(t, ok, door)
		}
		assert.Equal(t, before+1, up.lists.Load(), "%s: asked once", door)
	}
}

func TestAServerThatHangsOnAnOldListDoesNotHoldUpAListing(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 500 * time.Millisecond
	up, clock, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	up.hangList.Store(true)
	before := up.lists.Load()
	clock.pass(pool.DefaultFresh)

	started := time.Now()
	assert.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))

	assert.Less(t, time.Since(started), 3*time.Second)
	assert.Greater(t, up.lists.Load(), before, "the list was asked for")

	// The listing gave up, not the server: the next call asks for the list again.
	up.hangList.Store(false)
	addTool(up.mcp, "later")
	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)
	assert.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))
}

// Only a listing reads prompts, so what it began must not end with its wait.
func TestAPromptListSlowerThanAListingWaitsIsShownOnceRead(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 200 * time.Millisecond
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			up, clock, sock, d := silentDaemon(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := NewClient(sock).CallTool(ctx, ToolCallRequest{ID: "up__get"}) // connects the server
			require.NoError(t, err)
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			prompts := func() int {
				listed, err := session.ListPrompts(ctx, nil)
				if err != nil {
					t.Error(err)
					return 0
				}
				return len(listed.Prompts)
			}
			require.Equal(t, 1, prompts())
			addPrompt(up.mcp, "later")
			hold := make(chan struct{})
			up.holdPrompts.Store(&hold)
			clock.pass(pool.DefaultFresh)
			before := up.otherLists.Load()

			// It lasts longer than several listings wait, together and in turn.
			for range 2 {
				var listings sync.WaitGroup
				for range 3 {
					listings.Add(1)
					go func() {
						defer listings.Done()
						started := time.Now()
						assert.Equal(t, 1, prompts(), "the list held")
						assert.Less(t, time.Since(started), 3*time.Second)
					}()
				}
				listings.Wait()
			}
			close(hold)

			require.Eventually(t, func() bool { return prompts() == 2 }, 10*time.Second, 10*time.Millisecond)
			assert.Equal(t, before+3, up.otherLists.Load(), "each list was asked for once")
			assert.Eventually(t, func() bool { return len(d.catalogSnapshot().Servers["up"].Prompts) == 2 },
				10*time.Second, 10*time.Millisecond)
		})
	}
}

// The read outlasts the listing that began it, but not the daemon.
func TestAStopEndsAReadOfListsAndWaitsForIt(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 100 * time.Millisecond
	up, clock := startSilentServer(t), &testClock{}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}
	start := func(t *testing.T) (d *Daemon, list func(), stop context.CancelFunc, stopped <-chan error) {
		t.Helper()
		sock, d, stop, stopped := startTestDaemonFull(t, Options{
			RuntimeDir: dir,
			ConfigPath: writeTestConfig(t, dir, cfg),
			// Longer than the test waits for the daemon to stop.
			PoolOpts: pool.Options{Now: clock.now, ListToolsTimeout: time.Minute},
		})
		_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "up__get"}) // connects the server
		require.NoError(t, err)
		session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
		return d, func() {
			_, err := session.ListPrompts(t.Context(), nil)
			require.NoError(t, err)
		}, stop, stopped
	}
	hasStopped := func(t *testing.T, stopped <-chan error) {
		t.Helper()
		select {
		case err := <-stopped:
			require.NoError(t, err)
		case <-time.After(8 * time.Second):
			t.Fatal("the daemon did not stop")
		}
	}

	t.Run("ends it", func(t *testing.T) {
		_, list, stop, stopped := start(t)
		hold := make(chan struct{})
		defer close(hold)
		up.holdPrompts.Store(&hold)
		defer up.holdPrompts.Store(nil)
		clock.pass(pool.DefaultFresh)
		list()

		stop()

		hasStopped(t, stopped)
	})

	t.Run("waits for it", func(t *testing.T) {
		d, list, stop, stopped := start(t)
		live, ok := d.subHub.liveUpstreamByOwner("up", "")
		require.True(t, ok)
		addTool(up.mcp, "later")
		clock.pass(pool.DefaultFresh)
		d.catUpdateMu.Lock() // holds up the step after the first list, which stores it
		list()
		if !assert.Eventually(t, func() bool { return len(live.upstream.Tools()) == 2 }, 5*time.Second, time.Millisecond) {
			d.catUpdateMu.Unlock()
			return
		}

		stop()

		select {
		case err := <-stopped:
			t.Errorf("the daemon stopped with the read still under way: %v", err)
		case <-time.After(500 * time.Millisecond):
		}
		d.catUpdateMu.Unlock()
		if !t.Failed() {
			hasStopped(t, stopped)
		}
	})
}

// A server drops an idle session and cannot be listed on a new one either. The
// caller is told that another try will do, once the pause after it is over.
func TestAForgottenSessionThatCannotBeListedAgainSaysToTryAgain(t *testing.T) {
	t.Parallel()
	uses := map[string]func(context.Context, *mcp.ClientSession) (string, error){
		"a tool": func(ctx context.Context, session *mcp.ClientSession) (string, error) {
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "up__get"})
			if err != nil || !res.IsError {
				return "", err
			}
			return res.Content[0].(*mcp.TextContent).Text, nil
		},
		"a prompt": func(ctx context.Context, session *mcp.ClientSession) (string, error) {
			_, err := session.GetPrompt(ctx, &mcp.GetPromptParams{Name: "up__first"})
			if err != nil {
				return err.Error(), nil
			}
			return "", nil
		},
	}
	for name, use := range uses {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			up, clock, sock, _ := silentDaemon(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
			up.refuseList.Store(http.StatusNotFound)
			clock.pass(pool.DefaultFresh)

			said, err := use(ctx, session)

			require.NoError(t, err)
			assert.Contains(t, said, `session for server "up" expired and was reset`)
			assert.Contains(t, said, "retry the call to reconnect")
			up.refuseList.Store(0)
			clock.pass(time.Minute) // past the pause after the failed connect
			said, err = use(ctx, session)
			require.NoError(t, err)
			assert.Empty(t, said)
		})
	}
}

// Prompts and resources go to the server by name.
func TestAUseOfAPromptOrResourceReadsTheToolListAlone(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			up, clock, sock, d := silentDaemon(t)
			up.mcp.AddResource(&mcp.Resource{URI: "test://first", Name: "first"},
				func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
					return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "test://first", Text: "read"}}}, nil
				})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := NewClient(sock).CallTool(ctx, ToolCallRequest{ID: "up__get"}) // connects the server
			require.NoError(t, err)
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			resources, err := session.ListResources(ctx, nil)
			require.NoError(t, err)
			require.Len(t, resources.Resources, 1)
			uses := map[string]func() error{
				"a prompt": func() error {
					_, err := session.GetPrompt(ctx, &mcp.GetPromptParams{Name: "up__first"})
					return err
				},
				"a resource": func() error {
					_, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: resources.Resources[0].URI})
					return err
				},
			}
			for name, use := range uses {
				clock.pass(pool.DefaultFresh)
				lists, others := up.lists.Load(), up.otherLists.Load()
				require.NoError(t, use(), name)
				assert.Equal(t, lists+1, up.lists.Load(), name)
				assert.Equal(t, others, up.otherLists.Load(), name)
			}

			// A listing reads them all, once, and the catalog gets them.
			addPrompt(up.mcp, "later")
			clock.pass(pool.DefaultFresh)
			lists := up.lists.Load()
			for range 2 {
				prompts, err := session.ListPrompts(ctx, nil)
				require.NoError(t, err)
				assert.Len(t, prompts.Prompts, 2)
				clock.pass(pool.SessionListAge)
			}
			assert.Equal(t, lists+1, up.lists.Load(), "a listing")
			assert.Len(t, d.catalogSnapshot().Servers["up"].Prompts, 2)
		})
	}
}

// Its list is read for the settings it was connected with, which the catalog no
// longer goes by.
func TestAListingDoesNotReadAServerWhoseSettingsChanged(t *testing.T) {
	t.Parallel()
	up, clock := startSilentServer(t), &testClock{}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeSession}
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		PoolOpts: pool.Options{Now: clock.now},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	handles := d.acquireSessionUpstreams(ctx, "one", d.resolveEffectiveView(""), passthroughParams{})
	require.Len(t, handles, 1)
	sess := newMCPSessionHandle("one", ModePassthrough, passthroughParams{}, handles)
	clock.pass(pool.DefaultFresh)
	before := up.lists.Load()
	d.relistPassthrough(ctx, sess)
	require.Greater(t, up.lists.Load(), before)

	changed := d.configSnapshot()
	srv := changed.Servers["up"]
	srv.URL += "/moved"
	changed.Servers["up"] = srv
	d.cfgMu.Lock()
	d.cfg = changed
	d.cfgMu.Unlock()
	clock.pass(pool.DefaultFresh)
	before = up.lists.Load()
	d.relistPassthrough(ctx, sess)

	assert.Equal(t, before, up.lists.Load())
}

func addPrompt(server *mcp.Server, name string) {
	server.AddPrompt(&mcp.Prompt{Name: name}, func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{}, nil
	})
}

func TestAPromptListThatFailsDoesNotFailAToolCall(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			up, clock, sock, _ := silentDaemon(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			call := func() *mcp.CallToolResult {
				if mode == ModeMeta {
					res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "call_read",
						Arguments: map[string]any{"id": "up__get"}})
					require.NoError(t, err)
					return res
				}
				return mustCallTool(ctx, t, session, "up__get")
			}
			require.False(t, call().IsError)
			up.refusePrompts.Store(true)
			clock.pass(pool.DefaultFresh)

			res := call()

			assert.False(t, res.IsError, "%v", res.Content)
		})
	}
}

// Only its age says that the list is old: it is shown and used as it was.
func TestAPromptListThatFailsIsShownAndUsedAsItWas(t *testing.T) {
	t.Parallel()
	up, clock, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	listed, err := session.ListPrompts(ctx, nil)
	require.NoError(t, err)
	require.Len(t, listed.Prompts, 1)
	up.refusePrompts.Store(true)
	clock.pass(pool.DefaultFresh)

	listed, err = session.ListPrompts(ctx, nil)
	require.NoError(t, err)
	assert.Len(t, listed.Prompts, 1)
	_, err = session.GetPrompt(ctx, &mcp.GetPromptParams{Name: "up__first"})
	assert.NoError(t, err)
}

// The tool list was read and is not old any more, so nothing else would tell the
// session of the new tool for another DefaultFresh.
func TestAPromptListThatFailsDoesNotHideANewTool(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	addTool(up.mcp, "later")
	up.refusePrompts.Store(true)
	clock.pass(pool.DefaultFresh)

	_, err := session.ListPrompts(ctx, nil)
	require.NoError(t, err)

	assert.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))
	assert.True(t, catalogHas(d, "later"))
}

func TestToolsAreListedWithoutTheOtherLists(t *testing.T) {
	t.Parallel()
	up, clock, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get"}) // connects the server
	require.NoError(t, err)
	connected := up.otherLists.Load()

	clock.pass(pool.SessionListAge)
	before := up.lists.Load()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Eventually(t, func() bool { return up.lists.Load() > before }, 10*time.Second, 5*time.Millisecond)
	listedNames(ctx, t, session)
	assert.Equal(t, connected, up.otherLists.Load(), "a session start")

	clock.pass(pool.DefaultFresh)
	before = up.lists.Load()
	listedNames(ctx, t, session)
	require.Greater(t, up.lists.Load(), before)
	assert.Equal(t, connected, up.otherLists.Load(), "tools/list")
}

// A sync reads the other lists afresh; a later read of the tool list alone
// must not put back what the connection held.
func TestAReadOfToolsKeepsTheCatalogsOtherLists(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get"})
	require.NoError(t, err)
	addPrompt(up.mcp, "later")
	_, err = client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	require.Len(t, d.catalogSnapshot().Servers["up"].Prompts, 2)
	clock.pass(pool.DefaultFresh)
	before := up.lists.Load()

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__get"})

	require.NoError(t, err)
	require.Greater(t, up.lists.Load(), before)
	assert.Len(t, d.catalogSnapshot().Servers["up"].Prompts, 2)

	// A definition that changed goes to the catalog once more, from the core.
	up.mcp.AddTool(&mcp.Tool{
		Name: "get", Description: "says something else", InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	clock.pass(pool.DefaultFresh)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__get"})
	require.NoError(t, err)
	assert.Len(t, d.catalogSnapshot().Servers["up"].Prompts, 2)
}

// A sync lists on a connection of its own, and the live one holds the older list.
func TestAToolASyncFindsCanBeCalledAtOnce(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"http", "repository", config.ScopeShared, config.ScopeSession} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			up := startSilentServer(t)
			srv := config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}
			known, grow := "up__get", func() { addTool(up.mcp, "newly_added_tool") }
			if kind == config.ScopeShared || kind == config.ScopeSession {
				state := filepath.Join(t.TempDir(), "state")
				srv = mockUpstreamConfig(kind, "meta", "--state-file", state)
				known, grow = "up__get_items", func() { require.NoError(t, os.WriteFile(state, []byte("enable_dynamic"), 0o600)) }
			}
			cfg, dir := config.Default(), shortTempDir(t)
			repo := ""
			if kind != "repository" {
				cfg.Servers["up"] = srv
			}
			cfgPath := writeTestConfig(t, dir, cfg)
			if kind == "repository" {
				repo = createTestGitRepo(t, "repo")
				repoCfg := writeRepoConfig(t, repo, map[string]config.ServerConfig{"up": srv})
				trustRepoConfig(t, config.TrustedPath(filepath.Dir(cfgPath)), repoCfg)
			}
			sock, _, _ := startTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: cfgPath})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta, Cwd: repo})
			require.False(t, callRead(ctx, t, session, known).IsError)
			grow()
			client := NewClient(sock)
			_, err := client.Sync(ctx, SyncRequest{Cwd: repo})
			require.NoError(t, err)

			res := callRead(ctx, t, session, "up__newly_added_tool")

			assert.False(t, res.IsError, "%v", res.Content)
			found, err := client.DiscoverTools(ctx, DiscoverRequest{IDs: []string{"up__newly_added_tool"}, Cwd: repo})
			require.NoError(t, err)
			assert.Len(t, found.Tools, 1)
		})
	}
}

func TestAToolASyncFindsDestructiveStaysSo(t *testing.T) {
	t.Parallel()
	for _, listedBy := range []string{"sync", "lookup after a rejected token"} {
		t.Run(listedBy, func(t *testing.T) {
			t.Parallel()
			up, _, sock, _ := silentDaemon(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := NewClient(sock)
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
			require.False(t, callRead(ctx, t, session, "up__get").IsError)
			if listedBy != "sync" { // what makes a lookup list the server
				up.refuseAll.Store(true)
				require.True(t, callRead(ctx, t, session, "up__get").IsError)
				up.refuseAll.Store(false)
			}
			var ran atomic.Bool
			up.mcp.AddTool(&mcp.Tool{
				Name: "get", InputSchema: map[string]any{"type": "object"},
				Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
			}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				ran.Store(true)
				return &mcp.CallToolResult{}, nil
			})
			addTool(up.mcp, "later")
			var err error
			if listedBy == "sync" {
				_, err = client.Sync(ctx, SyncRequest{})
			} else {
				_, err = client.DiscoverTools(ctx, DiscoverRequest{IDs: []string{"up__get"}})
			}
			require.NoError(t, err)

			assert.True(t, callRead(ctx, t, session, "up__get").IsError)
			assert.False(t, callRead(ctx, t, session, "up__later").IsError)
			assert.True(t, callRead(ctx, t, session, "up__get").IsError, "after the connection was used")
			assert.False(t, ran.Load(), "a destructive tool ran as a read")
		})
	}
}

// A server program that was rebuilt gives a session that is open the old tools
// and a new one the new tools, here by HTTP.
func TestAnOlderProcessLeavesWhatASyncFoundInTheSearch(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			t.Parallel()
			olderProcessLeavesTheSearch(t, scope)
		})
	}
}

func olderProcessLeavesTheSearch(t *testing.T, scope string) {
	t.Helper()
	build := func(tools ...string) *mcp.Server {
		s := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
		for _, name := range tools {
			addTool(s, name)
		}
		return s
	}
	var built atomic.Pointer[mcp.Server]
	built.Store(build("get"))
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return built.Load() }, nil))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})
	clock := &testClock{}
	dir, cfg := shortTempDir(t), config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: scope}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), PoolOpts: pool.Options{Now: clock.now},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	open := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	require.False(t, callRead(ctx, t, open, "up__get").IsError)
	built.Store(build("get", "later"))
	_, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	require.False(t, callRead(ctx, t, open, "up__get").IsError)
	_, err = open.ListPrompts(ctx, nil)
	require.NoError(t, err)
	clock.pass(pool.DefaultFresh)
	require.False(t, callRead(ctx, t, open, "up__get").IsError)

	found, err := client.DiscoverTools(ctx, DiscoverRequest{Query: "later"})
	require.NoError(t, err)
	assert.Len(t, found.Matches, 1)
	if scope == config.ScopeShared {
		return // a new session has the older process too
	}
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	assert.False(t, callRead(ctx, t, session, "up__later").IsError)
}

// A server can add tools once it runs. The one a sync starts for itself has not yet
// done so, which does not make the live one older.
func TestAToolAddedAfterTheStartComesBackAfterASync(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			t.Parallel()
			var newest atomic.Pointer[mcp.Server] // of the connection made last
			ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
				s := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
				addTool(s, "get")
				newest.Store(s)
				return s
			}, nil))
			t.Cleanup(func() {
				ts.CloseClientConnections()
				ts.Close()
			})
			dir, cfg := shortTempDir(t), config.Default()
			cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: scope}
			sock, d, _, _ := startTestDaemonFull(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg)})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := NewClient(sock)
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
			require.False(t, callRead(ctx, t, session, "up__get").IsError)
			addTool(newest.Load(), "later")
			require.Eventually(t, func() bool {
				live := d.pool.Status()
				return len(live) == 1 && live[0].ToolCount == 2
			}, 10*time.Second, 10*time.Millisecond)
			_, err := client.Sync(ctx, SyncRequest{})
			require.NoError(t, err)
			require.False(t, catalogHas(d, "later"))

			require.False(t, callRead(ctx, t, session, "up__get").IsError)

			assert.True(t, catalogHas(d, "later"))
		})
	}
}

// A sync can find fewer tools than a server has: while that is still starting, or where
// it offers some only to a client that can do more than a sync.
func TestAToolASyncMissesComesBackToTheSearch(t *testing.T) {
	t.Parallel()
	up, _, sock, d := silentDaemon(t)
	addTool(up.mcp, "later")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	require.False(t, callRead(ctx, t, session, "up__get").IsError)
	up.mcp.RemoveTools("later")
	_, err := NewClient(sock).Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	require.False(t, catalogHas(d, "later"))
	addTool(up.mcp, "later")

	require.False(t, callRead(ctx, t, session, "up__get").IsError)

	assert.True(t, catalogHas(d, "later"))
}

// A server can be too busy to list. That stops a call only where the sync found
// that the live connection's list is not the server's.
func TestACallAfterASyncNeedsTheListOnlyIfItChanged(t *testing.T) {
	t.Parallel()
	up, _, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	syncThenRefuse := func() {
		up.refuseList.Store(0)
		_, err := client.Sync(ctx, SyncRequest{})
		require.NoError(t, err)
		up.refuseList.Store(http.StatusTooManyRequests)
	}
	require.False(t, callRead(ctx, t, session, "up__get").IsError)

	syncThenRefuse()
	assert.False(t, callRead(ctx, t, session, "up__get").IsError, "nothing changed")
	others := up.otherLists.Load()
	_, err := session.ListPrompts(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, others, up.otherLists.Load(), "nothing changed")

	addPrompt(up.mcp, "second")
	syncThenRefuse()
	assert.False(t, callRead(ctx, t, session, "up__get").IsError, "a call does not need the prompts")
	listed, err := session.ListPrompts(ctx, nil)
	require.NoError(t, err)
	assert.Len(t, listed.Prompts, 2)

	addTool(up.mcp, "later")
	syncThenRefuse()
	assert.True(t, callRead(ctx, t, session, "up__get").IsError)

	up.refuseList.Store(0)
	require.False(t, callRead(ctx, t, session, "up__get").IsError)
	_, err = session.ListPrompts(ctx, nil) // reads the other lists again too
	require.NoError(t, err)
	syncThenRefuse()
	assert.False(t, callRead(ctx, t, session, "up__get").IsError, "read again since")
}

// The catalog can be older than the connection, as after a start of the daemon.
func TestAToolListedBeforeItsServerConnectedIsFoundLater(t *testing.T) {
	t.Parallel()
	up, clock, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	_, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	addTool(up.mcp, "later")
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	require.False(t, callRead(ctx, t, session, "up__get").IsError) // connects the server

	clock.pass(pool.DefaultFresh)
	require.False(t, callRead(ctx, t, session, "up__get").IsError)

	found, err := client.DiscoverTools(ctx, DiscoverRequest{Query: "later"})
	require.NoError(t, err)
	assert.Len(t, found.Matches, 1)
}

// The notice of a server for one session is read for that session alone. The catalog
// gets the tool at the next read by age, also when it was written since the server
// connected.
func TestAToolASessionServerAnnouncesIsFoundLater(t *testing.T) {
	t.Parallel()
	for _, written := range []string{"by a sync", "by a read"} {
		t.Run(written, func(t *testing.T) {
			t.Parallel()
			up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
			addTool(up, "get")
			ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil))
			t.Cleanup(func() {
				ts.CloseClientConnections()
				ts.Close()
			})
			clock := &testClock{}
			dir, cfg := shortTempDir(t), config.Default()
			cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeSession}
			sock, d, _, _ := startTestDaemonFull(t, Options{
				RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), PoolOpts: pool.Options{Now: clock.now},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			told := make(chan struct{}, 8)
			session := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, &mcp.ClientOptions{
				ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { told <- struct{}{} },
			})
			require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
			if written == "by a sync" {
				_, err := NewClient(sock).Sync(ctx, SyncRequest{})
				require.NoError(t, err)
			} else {
				clock.pass(pool.DefaultFresh)
				require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
			}
			require.True(t, catalogHas(d, "get"))

			addTool(up, "later")
			select {
			case <-told:
			case <-ctx.Done():
				t.Fatal("the session was not told of the tool")
			}
			clock.pass(pool.DefaultFresh)
			require.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))

			assert.True(t, catalogHas(d, "later"))
		})
	}
}

// Two sessions can have a server with other tools each. What one reads replaces
// what the other did, until a sync says that one is behind: then a call of its own
// tool brings that back.
func TestAToolOfOneSessionComesBackToTheSearch(t *testing.T) {
	t.Parallel()
	build := func(tools ...string) *mcp.Server {
		s := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
		for _, name := range tools {
			addTool(s, name)
		}
		return s
	}
	var built atomic.Pointer[mcp.Server]
	built.Store(build("get", "own"))
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return built.Load() }, nil))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})
	clock := &testClock{}
	dir, cfg := shortTempDir(t), config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeSession}
	sock, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), PoolOpts: pool.Options{Now: clock.now},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	first := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	require.False(t, callRead(ctx, t, first, "up__get").IsError)
	built.Store(build("get", "other"))
	second := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	require.False(t, callRead(ctx, t, second, "up__get").IsError)

	clock.pass(pool.DefaultFresh)
	require.False(t, callRead(ctx, t, second, "up__get").IsError)
	require.False(t, catalogHas(d, "own"))
	require.False(t, callRead(ctx, t, first, "up__get").IsError)
	require.True(t, catalogHas(d, "own"))

	_, err := NewClient(sock).Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	clock.pass(pool.DefaultFresh)
	require.False(t, callRead(ctx, t, first, "up__get").IsError)
	require.False(t, catalogHas(d, "own"), "the search shows what the sync found")
	require.False(t, callRead(ctx, t, first, "up__own").IsError)
	assert.True(t, catalogHas(d, "own"))
}

// A sync of all servers ends with the slowest. What it found of another can be old by then.
func TestAToolListedWhileASyncRunsIsFoundAfterIt(t *testing.T) {
	t.Parallel()
	for _, connected := range []string{"before it", "while it runs"} {
		t.Run("connected "+connected, func(t *testing.T) {
			t.Parallel()
			toolListedWhileASyncRuns(t, connected == "before it")
		})
	}
}

func toolListedWhileASyncRuns(t *testing.T, connectedBefore bool) {
	t.Helper()
	up, slow, clock := startSilentServer(t), startSilentServer(t), &testClock{}
	addTool(up.mcp, "gone")
	dir, cfg := shortTempDir(t), config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}
	cfg.Servers["slow"] = config.ServerConfig{Transport: config.TransportHTTP, URL: slow.url}
	sock, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), PoolOpts: pool.Options{Now: clock.now},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta})
	if connectedBefore {
		require.False(t, callRead(ctx, t, session, "up__get").IsError)
	}
	hold, listed, synced := make(chan struct{}), up.otherLists.Load(), make(chan error, 1)
	slow.holdPrompts.Store(&hold)
	go func() {
		_, err := client.Sync(ctx, SyncRequest{})
		synced <- err
	}()
	require.Eventually(t, func() bool { // the sync has all lists of up, and waits for slow
		return up.otherLists.Load() == listed+3 && slow.otherLists.Load() == 3
	}, 10*time.Second, 10*time.Millisecond)
	addTool(up.mcp, "later")
	up.mcp.RemoveTools("gone")
	require.False(t, callRead(ctx, t, session, "up__get").IsError)
	clock.pass(pool.DefaultFresh)
	require.False(t, callRead(ctx, t, session, "up__get").IsError)
	require.True(t, catalogHas(d, "later"))
	close(hold)
	require.NoError(t, <-synced)

	require.False(t, callRead(ctx, t, session, "up__get").IsError)

	assert.True(t, catalogHas(d, "later"))
	assert.False(t, catalogHas(d, "gone"))
}

// After a rejected token the catalog's tools are not trusted until they are read again.
func TestAnUnchangedListIsTrustedAgainAfterARejectedToken(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	addTool(up.mcp, "later")
	_, err := NewClient(sock).Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	up.mcp.RemoveTools("later") // so the connection has other tools than the sync found, and keeps them
	up.refuseAll.Store(true)
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: "up__get"})
	require.True(t, d.catalogSnapshot().Servers["up"].ToolsStale)
	up.refuseAll.Store(false)

	clock.pass(pool.DefaultFresh)
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))

	assert.False(t, d.catalogSnapshot().Servers["up"].ToolsStale)
}

func TestASyncDuringACallLeavesItToFinish(t *testing.T) {
	t.Parallel()
	up, _, sock, _ := silentDaemon(t)
	started, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	up.mcp.AddTool(&mcp.Tool{
		Name: "slow", InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		close(started)
		<-release
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	slow := make(chan *ToolCallResponse, 1)
	go func() {
		res, err := client.CallTool(ctx, ToolCallRequest{ID: "up__slow"})
		assert.NoError(t, err)
		slow <- res
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("the call did not reach the server")
	}
	addTool(up.mcp, "later")
	_, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	// This reads the list again on the connection the slow call is on.
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__later"})

	require.NoError(t, err)
	finish()
	res := <-slow
	require.NotNil(t, res)
	assert.False(t, res.IsError)
	assert.Contains(t, res.Content, map[string]any{"type": "text", "text": "done"})
}

// A notice from the server tells an open session at once, a sync at the next use.
func TestAnOpenSessionIsToldWhatASyncFoundAtTheNextCall(t *testing.T) {
	t.Parallel()
	up, _, sock, _ := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	changed := make(chan struct{}, 8)
	session := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)
	addTool(up.mcp, "later")
	_, err := NewClient(sock).Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)

	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("the session was not told of the tool")
	}
	assert.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))
}

func callRead(ctx context.Context, t *testing.T, session *mcp.ClientSession, id string) *mcp.CallToolResult {
	t.Helper()
	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "call_read", Arguments: map[string]any{"id": id}})
	require.NoError(t, err)
	return res
}
