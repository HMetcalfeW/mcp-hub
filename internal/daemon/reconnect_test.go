package daemon

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// loseSession makes up forget the session of every client: the next request
// finds that out, and the one after it connects again.
func loseSession(ctx context.Context, sess *mcp.ClientSession, up *faultyServer, tool string) {
	up.status.Store(http.StatusNotFound)
	_, _ = sess.CallTool(ctx, &mcp.CallToolParams{Name: tool})
	up.status.Store(0)
}

// slowConnects is for a test that holds a server's connect: nothing gives up on
// it while the test looks.
var slowConnects = pool.Options{ConnectTimeout: 30 * time.Second, ListToolsTimeout: 30 * time.Second}

// A passthrough session lists the resources and prompts of the servers that work,
// also while another of its servers cannot be connected to again.
func TestPassthroughListsWithoutTheServerThatIsDown(t *testing.T) {
	t.Parallel()
	for name, status := range map[string]int32{"broken": http.StatusServiceUnavailable, "signed out": http.StatusUnauthorized} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			down, well := startFaultyServer(t), startFaultyServer(t)
			opts, log := sameFiles(t, map[string]config.ServerConfig{
				"down": down.config(), "well": well.config(),
			}), &callLines{}
			opts.Logger = slog.New(slog.NewJSONHandler(log, nil))
			sock, _ := startTestDaemonWithInstance(t, opts)
			sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
			before, err := sess.ListResources(ctx, nil)
			require.NoError(t, err)
			require.Len(t, before.Resources, 2)

			loseSession(ctx, sess, down, "down__read")
			down.status.Store(status)

			resources, err := sess.ListResources(ctx, nil)
			if assert.NoError(t, err) && assert.Len(t, resources.Resources, 1) {
				assert.Contains(t, resources.Resources[0].URI, "/well/")
			}
			prompts, err := sess.ListPrompts(ctx, nil)
			if assert.NoError(t, err) && assert.Len(t, prompts.Prompts, 1) {
				assert.Equal(t, "well__greet", prompts.Prompts[0].Name)
			}
			_, err = sess.ListResourceTemplates(ctx, nil)
			require.NoError(t, err)
			assert.Contains(t, log.text(), "listing without a server that cannot be connected to")
		})
	}
}

// Servers that are slow to connect to are all asked at once, so that a list waits
// for them once and not one after the other.
func TestPassthroughListsConnectToAllAtOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ups := map[string]*faultyServer{}
	servers := map[string]config.ServerConfig{}
	for _, name := range []string{"one", "two", "three"} {
		ups[name] = startFaultyServer(t)
		servers[name] = ups[name].config()
	}
	opts := sameFiles(t, servers)
	opts.PoolOpts = slowConnects
	sock, _ := startTestDaemonWithInstance(t, opts)
	sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})

	release := make(chan struct{})
	connects := map[string]int32{}
	for name, up := range ups {
		loseSession(ctx, sess, up, name+"__read")
		connects[name] = up.connects.Load()
		up.hold.Store(&release)
	}
	var (
		resources *mcp.ListResourcesResult
		err       error
		listed    = make(chan struct{})
	)
	go func() {
		defer close(listed)
		resources, err = sess.ListResources(ctx, nil)
	}()

	// None is let go before each has been asked.
	assert.Eventually(t, func() bool {
		for name, up := range ups {
			if up.connects.Load() == connects[name] {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)
	close(release)
	<-listed
	require.NoError(t, err)
	assert.Len(t, resources.Resources, 3)
}

// restartingServer is an HTTP server that restart replaces by one with the tools
// given, which forgets every session. Without a stream of its own nobody hears
// of that before the next request.
func restartingServer(t *testing.T, stream bool) (up *countedServer, restart func(tools ...*mcp.Tool)) {
	t.Helper()
	var handler atomic.Pointer[http.Handler]
	restart = func(tools ...*mcp.Tool) {
		srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
		for _, tool := range tools {
			srv.AddTool(tool, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
			})
		}
		var h http.Handler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
		handler.Store(&h)
	}
	up = startCountedServer(t, func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodGet && !stream {
			w.WriteHeader(http.StatusMethodNotAllowed)
		} else {
			(*handler.Load()).ServeHTTP(w, r)
		}
		return true
	})
	return up, restart
}

// toldOfTools is options for a client that notes each tools/list_changed.
func toldOfTools() (*mcp.ClientOptions, chan struct{}) {
	told := make(chan struct{}, 8)
	return &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { told <- struct{}{} },
	}, told
}

// callUntilItWorks calls a tool until the session has connected to its server again.
func callUntilItWorks(t *testing.T, sess *mcp.ClientSession, tool string) {
	t.Helper()
	require.Eventually(t, func() bool {
		res, err := sess.CallTool(t.Context(), &mcp.CallToolParams{Name: tool})
		return err == nil && !res.IsError
	}, 30*time.Second, 50*time.Millisecond)
}

// A session whose server was started again with other tools is told, and offers
// those, once a request of it has connected to the server again. With the same
// tools it is told nothing.
func TestPassthroughOffersTheToolsOfAServerStartedAgain(t *testing.T) {
	t.Parallel()
	for name, stream := range map[string]bool{"with a stream": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tool := func(name string, readOnly bool) *mcp.Tool {
				return &mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"},
					Annotations: &mcp.ToolAnnotations{ReadOnlyHint: readOnly}}
			}
			up, restart := restartingServer(t, stream)
			restart(tool("keep", true), tool("old", true))
			sock, _ := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{
				"s": {Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeShared},
			}))
			clientOpts, told := toldOfTools()
			sess := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, clientOpts)
			require.Equal(t, []string{"s__keep", "s__old"}, offered(t.Context(), t, sess))

			connects := up.connects.Load()
			restart(tool("keep", true), tool("old", true))
			callUntilItWorks(t, sess, "s__keep")
			require.Greater(t, up.connects.Load(), connects, "not connected to again")
			select {
			case <-told:
				t.Error("told of a change where the tools are the same")
			case <-time.After(time.Second):
			}

			restart(tool("keep", false), tool("new", true))
			callUntilItWorks(t, sess, "s__keep")
			select {
			case <-told:
			case <-time.After(10 * time.Second):
				t.Error("not told that the tools changed")
			}
			assert.Equal(t, []string{"s__keep", "s__new"}, offered(t.Context(), t, sess))
			res, err := sess.ListTools(t.Context(), nil)
			require.NoError(t, err)
			for _, tool := range res.Tools {
				if tool.Name == "s__keep" {
					assert.False(t, tool.Annotations.ReadOnlyHint, "still offered as a tool that only reads")
				}
			}
		})
	}
}

// The same for a server that is a program the daemon runs.
func TestPassthroughOffersTheToolsOfAProgramStartedAgain(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	state, pidFile := filepath.Join(dir, "state"), filepath.Join(dir, "pid")
	sock, _ := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{
		"s": mockUpstreamConfig(config.ScopeSession, "meta", "--state-file", state, "--pid-file", pidFile),
	}))
	clientOpts, told := toldOfTools()
	sess := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, clientOpts)
	require.NotContains(t, offered(t.Context(), t, sess), "s__newly_added_tool")

	require.NoError(t, os.WriteFile(state, []byte("enable_dynamic"), 0o600))
	written, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(written)))
	require.NoError(t, err)
	process, err := os.FindProcess(pid)
	require.NoError(t, err)
	require.NoError(t, process.Kill())
	callUntilItWorks(t, sess, "s__get_items")

	select {
	case <-told:
	case <-time.After(10 * time.Second):
		t.Error("not told that the tools changed")
	}
	assert.Contains(t, offered(t.Context(), t, sess), "s__newly_added_tool")
}

// A server that cannot be connected to is the same error in both modes: it names
// the server, is not the client's mistake, and does not show what its URL has of
// secrets.
func TestAServerThatIsDownIsNotInvalidParams(t *testing.T) {
	t.Parallel()
	const hangsUp = -1
	for name, tc := range map[string]struct {
		status int32 // the status every request is answered with, or hangsUp
		code   int64
	}{
		"broken":     {http.StatusServiceUnavailable, jsonrpc.CodeInternalError},
		"signed out": {http.StatusUnauthorized, jsonrpc.CodeInvalidRequest},
		"hangs up":   {hangsUp, jsonrpc.CodeInternalError},
	} {
		for _, mode := range []string{ModeMeta, ModePassthrough} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var status atomic.Int32
				up := startCountedServer(t, func(w http.ResponseWriter, _ *http.Request, _ string) bool {
					switch s := status.Load(); {
					case s == hangsUp:
						panic(http.ErrAbortHandler)
					case s != 0:
						w.WriteHeader(int(s))
						return true
					}
					return false
				})
				opts, log := sameFiles(t, map[string]config.ServerConfig{
					"s": {Transport: config.TransportHTTP, URL: up.url + "?key=not-to-be-shown", Scope: config.ScopeShared},
				}), &callLines{}
				opts.Logger = slog.New(slog.NewJSONHandler(log, nil))
				sock, _ := startTestDaemonWithInstance(t, opts)
				sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
				list, err := sess.ListPrompts(ctx, nil)
				require.NoError(t, err)
				require.Len(t, list.Prompts, 1)
				prompt := &mcp.GetPromptParams{Name: list.Prompts[0].Name}
				_, err = sess.GetPrompt(ctx, prompt)
				require.NoError(t, err)

				for _, lost := range []bool{false, true} { // the session, by the time the server is down
					if lost {
						status.Store(http.StatusNotFound)
						_, _ = sess.GetPrompt(ctx, prompt)
					}
					status.Store(tc.status)
					_, err = sess.GetPrompt(ctx, prompt)
					var rpc *jsonrpc.Error
					require.ErrorAs(t, err, &rpc)
					assert.Equal(t, tc.code, rpc.Code)
					assert.Contains(t, rpc.Message, `server "s"`)
					assert.NotContains(t, rpc.Message, "not-to-be-shown")
				}
				assert.Equal(t, 1, strings.Count(log.text(), "resource or prompt request could not use the server"))
				assert.NotContains(t, log.text(), "not-to-be-shown")
			})
		}
	}
}

// A server that answers a connect with a page to open has that passed on.
func TestASignInPageAskedForOnConnectIsPassedOn(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var lost, asks atomic.Bool
			up := startCountedServer(t, func(w http.ResponseWriter, r *http.Request, _ string) bool {
				switch {
				case lost.Load():
					w.WriteHeader(http.StatusNotFound)
					return true
				case asks.Load() && r.Method == http.MethodPost:
					body, _ := io.ReadAll(r.Body)
					_, id, _ := strings.Cut(string(body), `"id":`)
					id, _, _ = strings.Cut(id, ",")
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32042,"message":"sign in","data":{"elicitations":[`+
						`{"mode":"url","message":"sign in","url":"https://example.com/sign-in","elicitationId":"1"}]}}}`, id)
					return true
				}
				return false
			})
			sock, _ := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{
				"s": {Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeShared},
			}))
			sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			list, err := sess.ListPrompts(ctx, nil)
			require.NoError(t, err)
			require.Len(t, list.Prompts, 1)
			prompt := &mcp.GetPromptParams{Name: list.Prompts[0].Name}
			_, err = sess.GetPrompt(ctx, prompt)
			require.NoError(t, err)

			lost.Store(true)
			_, _ = sess.GetPrompt(ctx, prompt)
			asks.Store(true)
			lost.Store(false)
			_, err = sess.GetPrompt(ctx, prompt)
			var rpc *jsonrpc.Error
			require.ErrorAs(t, err, &rpc)
			assert.Equal(t, int64(mcp.CodeURLElicitationRequired), rpc.Code)
			assert.Contains(t, string(rpc.Data), "https://example.com/sign-in")
		})
	}
}

// A list that cannot be read again, on a connection that is there, is not said to
// be a connect that failed.
func TestAListThatCannotBeReadAgainIsNotAFailedConnect(t *testing.T) {
	t.Parallel()
	for mode, words := range map[string]string{
		ModeMeta:        `failed to refresh tools for server "s": `,
		ModePassthrough: `server "s": list again: `,
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			up := startPickyServer(t, false)
			up.mcp.AddResource(&mcp.Resource{URI: "test://note", Name: "note"},
				func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
					return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "test://note", Text: "note"}}}, nil
				})
			sock, _ := startTestDaemonWithInstance(t, sameFiles(t, map[string]config.ServerConfig{
				"s": {Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeShared},
			}))
			sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: mode})
			list, err := sess.ListResources(ctx, nil)
			require.NoError(t, err)
			var note *mcp.ReadResourceParams
			for _, r := range list.Resources {
				if r.Name == "note" {
					note = &mcp.ReadResourceParams{URI: r.URI}
				}
			}
			require.NotNil(t, note)
			_, err = sess.ReadResource(ctx, note)
			require.NoError(t, err)
			require.Eventually(t, func() bool { return up.gets.Load() > 0 }, 10*time.Second, 10*time.Millisecond)

			up.failList.Store(true)
			addPong(up.mcp, "new", nil) // the server says that its tools changed
			require.Eventually(t, func() bool {
				_, err = sess.ReadResource(ctx, note)
				return err != nil
			}, 30*time.Second, 20*time.Millisecond)
			var rpc *jsonrpc.Error
			require.ErrorAs(t, err, &rpc)
			assert.Equal(t, int64(jsonrpc.CodeInternalError), rpc.Code)
			assert.Contains(t, rpc.Message, words)
			assert.NotContains(t, rpc.Message, "connect to server")
		})
	}
}

// A repository's server whose trust ends while a session connects to it again is
// refused as any server that is not trusted is, and is left out of a list.
func TestTrustThatEndsWhileAServerIsConnectedToAgain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		mode string
		list bool
	}{
		"meta, a prompt":        {mode: ModeMeta},
		"passthrough, a prompt": {mode: ModePassthrough},
		"passthrough, a list":   {mode: ModePassthrough, list: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			up := startFaultyServer(t)
			opts, cwd := sameFiles(t, map[string]config.ServerConfig{}), createTestGitRepo(t, "repo")
			opts.PoolOpts = slowConnects
			repoConfig := writeRepoConfig(t, cwd, map[string]config.ServerConfig{"s": up.config()})
			trustRepoConfig(t, opts.TrustPath, repoConfig)
			sock, _ := startTestDaemonWithInstance(t, opts)
			sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: tc.mode, Cwd: cwd})
			list, err := sess.ListPrompts(ctx, nil)
			require.NoError(t, err)
			require.Len(t, list.Prompts, 1)
			prompt := &mcp.GetPromptParams{Name: list.Prompts[0].Name}
			_, err = sess.GetPrompt(ctx, prompt)
			require.NoError(t, err)

			up.status.Store(http.StatusNotFound) // the session is lost
			_, _ = sess.GetPrompt(ctx, prompt)
			release := make(chan struct{})
			openOnce := sync.OnceFunc(func() { close(release) })
			defer openOnce()
			up.hold.Store(&release)
			up.status.Store(0)
			connects := up.connects.Load()
			answered := make(chan struct{})
			go func() {
				defer close(answered)
				if tc.list {
					list, err = sess.ListPrompts(ctx, nil)
				} else {
					_, err = sess.GetPrompt(ctx, prompt)
				}
			}()
			require.Eventually(t, func() bool { return up.connects.Load() > connects }, 10*time.Second, 10*time.Millisecond)
			_, untrustErr := config.NewTrustStore(opts.TrustPath).Untrust(repoConfig)
			require.NoError(t, untrustErr)
			openOnce()
			<-answered

			if tc.list {
				require.NoError(t, err)
				assert.Empty(t, list.Prompts)
				return
			}
			var rpc *jsonrpc.Error
			require.ErrorAs(t, err, &rpc)
			assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpc.Code)
			assert.Equal(t, "repo server is no longer trusted: "+
				UntrustedServerMessage("s", config.TrustStatusUntrusted), rpc.Message)
		})
	}
}

// The log says once why a server cannot be used, not at every request in the pause
// before the next try, and nothing for a caller who gave up.
func TestWhyAServerCannotBeUsedIsLoggedOnce(t *testing.T) {
	t.Parallel()
	log := &callLines{}
	d := &Daemon{logger: slog.New(slog.NewTextHandler(log, nil))}
	gone, cancel := context.WithCancel(t.Context())
	cancel()

	d.warnUnusable(gone, "listing", "s", io.EOF, "it broke")
	d.warnUnusable(t.Context(), "listing", "s", fmt.Errorf("%w: it broke", pool.ErrBackingOff), "it broke")
	assert.Empty(t, log.text())

	d.warnUnusable(t.Context(), "listing", "s", io.EOF, "it broke")
	assert.Contains(t, log.text(), `msg=listing func=daemon.warnUnusable server=s error="it broke"`)
}
