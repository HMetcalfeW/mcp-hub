package daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

// lostAnswer is what a request of a forgotten session gets.
type lostAnswer struct {
	status int
	body   string
}

// forgetfulServer is a countedServer whose sessions forget drops, as a server
// that closes idle ones does. It has no event stream, so the next request is
// the first to hear of it.
type forgetfulServer struct {
	*countedServer
	server *mcp.Server
	forget func()
	lost   atomic.Pointer[lostAnswer] // if set, in place of go-sdk's 404
	// lists counts tools/list, and gets prompts/get and resources/read.
	lists, gets atomic.Int32
	listStatus  atomic.Int32 // answer tools/list with this status
	listDelay   atomic.Int64 // and after this long
	listsOnce   atomic.Bool  // forget a session at its second tools/list
	// held, if set, holds the answer to a call of a forgotten session until closed.
	held atomic.Pointer[chan struct{}]
}

// holdLostCalls holds back what such a call is answered until release.
func (s *forgetfulServer) holdLostCalls(t *testing.T) (release func()) {
	t.Helper()
	held := make(chan struct{})
	release = sync.OnceFunc(func() { close(held) })
	s.held.Store(&held)
	t.Cleanup(release) // or the server does not close
	return release
}

func startForgetfulServer(t *testing.T) *forgetfulServer {
	t.Helper()
	var forgotten atomic.Int32 // and so what the id of a session kept begins with
	server := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, &mcp.ServerOptions{
		GetSessionID: func() string { return fmt.Sprintf("%d.%s", forgotten.Load(), rand.Text()) },
	})
	addTool(server, "read")
	addPrompt(server, "greet")
	server.AddResource(&mcp.Resource{Name: "note", URI: "file:///note"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "file:///note", Text: "note"}}}, nil
		})
	var (
		sessions atomic.Pointer[mcp.StreamableHTTPHandler]
		listed   sync.Map // session ids that have listed
	)
	up := &forgetfulServer{server: server, forget: func() {
		forgotten.Add(1)
		sessions.Store(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	}}
	up.forget()
	up.countedServer = startCountedServer(t, func(w http.ResponseWriter, r *http.Request, method string) bool {
		switch method {
		case "prompts/get", "resources/read":
			up.gets.Add(1)
		case "tools/list":
			up.lists.Add(1)
			time.Sleep(time.Duration(up.listDelay.Load()))
			if status := up.listStatus.Load(); status != 0 {
				w.WriteHeader(int(status))
				return true
			}
			if _, again := listed.LoadOrStore(r.Header.Get("Mcp-Session-Id"), true); again && up.listsOnce.Load() {
				w.WriteHeader(http.StatusNotFound)
				return true
			}
		}
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return true
		}
		id, lost := r.Header.Get("Mcp-Session-Id"), up.lost.Load()
		stale := id != "" && !strings.HasPrefix(id, fmt.Sprintf("%d.", forgotten.Load()))
		if held := up.held.Load(); held != nil && stale && method == "tools/call" {
			<-*held
		}
		if stale && lost != nil {
			w.WriteHeader(lost.status)
			_, _ = io.WriteString(w, lost.body)
			return true
		}
		sessions.Load().ServeHTTP(w, r)
		return true
	})
	return up
}

// forgetfulDaemon runs a daemon over up alone, on a clock the test moves.
func forgetfulDaemon(t *testing.T, up config.ServerConfig, now func() time.Time) (string, *Daemon) {
	t.Helper()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = up
	sock, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir, CacheDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), PoolOpts: pool.Options{Now: now},
	})
	return sock, d
}

// upRequest is one way to ask the server "up" for something.
type upRequest struct {
	mode string // of the MCP session; empty for the HTTP API
	tool bool   // a tool call, else a prompt or a resource
	send func(ctx context.Context, sock string, session *mcp.ClientSession, tool string) error
}

// dial opens what the request is asked on, and returns the request.
func (r upRequest) dial(t *testing.T, sock, tool string) func(context.Context) error {
	t.Helper()
	var session *mcp.ClientSession
	if r.mode != "" {
		session = dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: r.mode})
	}
	return func(ctx context.Context) error { return r.send(ctx, sock, session, tool) }
}

func toolError(res *mcp.CallToolResult, err error) error {
	if err == nil && res.IsError {
		return errors.New(res.Content[0].(*mcp.TextContent).Text)
	}
	return err
}

func upRequests() map[string]upRequest {
	out := map[string]upRequest{
		"http, a tool": {tool: true, send: func(ctx context.Context, sock string, _ *mcp.ClientSession, tool string) error {
			res, err := NewClient(sock).CallTool(ctx, ToolCallRequest{ID: "up__" + tool})
			if err == nil && res.IsError {
				return fmt.Errorf("the tool answered an error: %v", res.Content)
			}
			return err
		}},
		"meta, a tool": {mode: ModeMeta, tool: true, send: func(ctx context.Context, _ string, s *mcp.ClientSession, tool string) error {
			return toolError(s.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "up__" + tool}}))
		}},
		"passthrough, a tool": {mode: ModePassthrough, tool: true, send: func(ctx context.Context, _ string, s *mcp.ClientSession, tool string) error {
			return toolError(s.CallTool(ctx, &mcp.CallToolParams{Name: "up__" + tool}))
		}},
	}
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		out[mode+", a prompt"] = upRequest{mode: mode, send: func(ctx context.Context, _ string, s *mcp.ClientSession, _ string) error {
			_, err := s.GetPrompt(ctx, &mcp.GetPromptParams{Name: "up__greet"})
			return err
		}}
		out[mode+", a resource"] = upRequest{mode: mode, send: func(ctx context.Context, _ string, s *mcp.ClientSession, _ string) error {
			uri, err := catalog.EncodeResourceURI("up", "file:///note")
			if err != nil {
				return err
			}
			_, err = s.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
			return err
		}}
	}
	return out
}

// sent counts the requests of r's kind that up got.
func (r upRequest) sent(up *forgetfulServer) int32 {
	if r.tool {
		return up.calls.Load()
	}
	return up.gets.Load()
}

// forEachRequest runs test for every way to ask an HTTP server of either scope.
func forEachRequest(t *testing.T, test func(t *testing.T, ctx context.Context, scope string, r upRequest)) {
	t.Helper()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		for name, request := range upRequests() {
			if scope == config.ScopeSession && request.mode == "" {
				continue // every HTTP API request is a session of its own
			}
			t.Run(scope+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				test(t, ctx, scope, request)
			})
		}
	}
}

// A server drops an idle session. The list read again before the next request is
// the first to hear of it, so the request is sent on a new connection. The
// protocol has the server answer 404; some answer 400 or 410.
func TestARequestAfterAServerForgotTheSessionWorks(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]lostAnswer{
		"404": {http.StatusNotFound, "session not found"},
		"400": {http.StatusBadRequest, "no valid session ID"},
		"410": {http.StatusGone, "session gone"},
		// An error that names no request is an answer to none.
		"400 with an error for no request": {
			http.StatusBadRequest,
			`{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: No valid session ID provided"},"id":null}`,
		},
		// Nor one that names another request, where a ping on the session is answered the same.
		"400 with an error for another request": {
			http.StatusBadRequest,
			`{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: No valid session ID provided"},"id":"server-error"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			forEachRequest(t, func(t *testing.T, ctx context.Context, scope string, r upRequest) {
				t.Helper()
				up, clock := startForgetfulServer(t), &testClock{}
				up.lost.Store(&answer)
				sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, clock.now)
				send := r.dial(t, sock, "read")
				require.NoError(t, send(ctx))

				up.forget()
				clock.pass(pool.DefaultFresh)
				connects, sent := up.connects.Load(), r.sent(up)

				require.NoError(t, send(ctx))
				assert.Equal(t, connects+1, up.connects.Load(), "connects")
				assert.Equal(t, sent+1, r.sent(up), "requests sent")
			})
		})
	}
}

// On the legacy SSE transport an error status to a POST ends the connection, also
// one that passes, such as 503.
func TestAListRefusedOnLegacySSEIsReadOnANewConnection(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		for name, request := range upRequests() {
			if !request.tool || scope == config.ScopeSession && request.mode == "" {
				continue
			}
			t.Run(scope+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				up, clock := startPickyServer(t, true), &testClock{}
				sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, clock.now)
				send := request.dial(t, sock, "ping")
				require.NoError(t, send(ctx))

				up.loseList.Store(http.StatusServiceUnavailable)
				clock.pass(pool.DefaultFresh)
				connects, calls := up.gets.Load(), up.calls.Load() // one GET is one connect

				require.NoError(t, send(ctx))
				assert.Equal(t, connects+1, up.gets.Load(), "connects")
				assert.Equal(t, calls+1, up.calls.Load(), "calls sent")
			})
		}
	}
}

// A request that was sent is not sent again, whatever its answer: the server may
// have run it.
func TestARequestThatWasSentIsNotSentAgain(t *testing.T) {
	t.Parallel()
	forEachRequest(t, func(t *testing.T, ctx context.Context, scope string, r upRequest) {
		t.Helper()
		up, clock := startForgetfulServer(t), &testClock{}
		sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, clock.now)
		send := r.dial(t, sock, "read")
		require.NoError(t, send(ctx))

		up.forget() // the list is not old, so the request itself finds out
		connects, sent := up.connects.Load(), r.sent(up)

		require.ErrorContains(t, send(ctx), "session")
		assert.Equal(t, sent+1, r.sent(up), "requests sent")
		assert.Equal(t, connects, up.connects.Load(), "connects")
		require.NoError(t, send(ctx))
	})
}

// A connection that is lost again at once is not made a third time.
func TestALostSessionIsMadeAgainOnce(t *testing.T) {
	t.Parallel()
	forEachRequest(t, func(t *testing.T, ctx context.Context, scope string, r upRequest) {
		t.Helper()
		up := startForgetfulServer(t)
		up.listsOnce.Store(true)
		// Every list is old when it is next looked at.
		var hours atomic.Int64
		now := func() time.Time { return time.Now().Add(time.Duration(hours.Add(1)) * time.Hour) }
		sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, now)
		send := r.dial(t, sock, "read")
		if r.mode == ModePassthrough { // its start has connected and lost that session
			require.Eventually(t, func() bool { return up.lists.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
		}
		connects := up.connects.Load()

		require.ErrorContains(t, send(ctx), "session")
		assert.Equal(t, connects+2, up.connects.Load(), "connects")
		assert.Zero(t, r.sent(up), "requests sent")
	})
}

// Requests that find one session gone at the same time share one new connection.
func TestRequestsOnOneLostSessionShareTheNewConnection(t *testing.T) {
	t.Parallel()
	forEachRequest(t, func(t *testing.T, ctx context.Context, scope string, r upRequest) {
		t.Helper()
		up, clock := startForgetfulServer(t), &testClock{}
		sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, clock.now)
		send := r.dial(t, sock, "read")
		require.NoError(t, send(ctx))

		up.forget()
		up.listDelay.Store(int64(200 * time.Millisecond)) // so that all of them wait for one read
		clock.pass(pool.DefaultFresh)
		connects, sent := up.connects.Load(), r.sent(up)

		const together = 8
		var wg sync.WaitGroup
		for range together {
			wg.Go(func() { assert.NoError(t, send(ctx)) })
		}
		wg.Wait()
		assert.Equal(t, connects+1, up.connects.Load(), "connects")
		assert.Equal(t, sent+together, r.sent(up), "requests sent")
	})
}

// A list that fails on a connection that is still there says nothing that a new
// connection would change.
func TestAListThatFailsOnALiveConnectionIsNotReadOnANewOne(t *testing.T) {
	t.Parallel()
	for name, status := range map[string]int{
		"needs a sign-in": http.StatusUnauthorized,
		"refuses":         http.StatusForbidden,
		"answers 500":     http.StatusInternalServerError,
		"is busy":         http.StatusTooManyRequests,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			forEachRequest(t, func(t *testing.T, ctx context.Context, scope string, r upRequest) {
				t.Helper()
				up, clock := startForgetfulServer(t), &testClock{}
				sock, d := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, clock.now)
				send := r.dial(t, sock, "read")
				require.NoError(t, send(ctx))

				up.listStatus.Store(int32(status))
				// The list held is not used once a change of it is known.
				d.pool.ListAgain("up", &pool.Lists{})
				connects, lists, sent := up.connects.Load(), up.lists.Load(), r.sent(up)

				require.Error(t, send(ctx))
				assert.Equal(t, connects, up.connects.Load(), "connects")
				assert.Equal(t, lists+1, up.lists.Load(), "lists")
				assert.Equal(t, sent, r.sent(up), "requests sent")
			})
		})
	}
}

// On the legacy SSE transport a rejected token ends the connection. A new one
// would be rejected too, so it is not made.
func TestARejectedTokenThatEndsTheConnectionIsNotTriedAgain(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	up, clock := startPickyServer(t, true), &testClock{}
	sock, _ := forgetfulDaemon(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}, clock.now)
	client := NewClient(sock)
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__ping"})
	require.NoError(t, err)

	up.rejectToken.Store(true)
	clock.pass(pool.DefaultFresh)
	posts := up.posts.Load()

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__ping"})
	require.ErrorContains(t, err, "401")
	assert.Equal(t, posts+1, up.posts.Load(), "requests: the list read, and no new connection")
}

// A caller that has gone is not connected for a second time.
func TestACallerThatHasGoneIsNotConnectedAgain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		gone     bool
		connects int
	}{"the caller waits": {false, 2}, "the caller has gone": {true, 1}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, clock, _, d := silentDaemon(t)
			view := d.resolveEffectiveView("")
			srvCfg := view.cfg.Servers["up"]
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			connects := 0
			_, err := d.connectAndRelist(ctx, "up", func() (effectiveView, config.ServerConfig, *pool.Upstream, error) {
				connects++
				u, err := d.connectUpstream(t.Context(), view, "caller", "", "up", srvCfg)
				if connects == 1 && err == nil {
					// The connection is lost before the list, which is old, is read.
					require.NoError(t, u.Close())
					clock.pass(pool.DefaultFresh)
					if tc.gone {
						cancel()
					}
				}
				return view, srvCfg, u, err
			})
			assert.Equal(t, tc.gone, err != nil, "error: %v", err)
			assert.Equal(t, tc.connects, connects, "connects")
		})
	}
}

// A command that ends when it is asked for its list is started again.
func TestACommandServerThatEndsAtTheListIsStartedAgain(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		for name, request := range upRequests() {
			if !request.tool || scope == config.ScopeSession && request.mode == "" {
				continue
			}
			t.Run(scope+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				dir, clock := shortTempDir(t), &testClock{}
				starts, exit := filepath.Join(dir, "starts"), filepath.Join(dir, "exit")
				sock, _ := forgetfulDaemon(t, mockUpstreamConfig(scope, "meta", "--start-counter", starts, "--exit-on-list", exit), clock.now)
				send := request.dial(t, sock, "get_items")
				require.NoError(t, send(ctx))
				before := countLines(t, starts)

				require.NoError(t, os.WriteFile(exit, nil, 0o600))
				clock.pass(pool.DefaultFresh)

				require.NoError(t, send(ctx))
				assert.NoFileExists(t, exit, "the server was not asked for its list")
				assert.Equal(t, before+1, countLines(t, starts), "starts")
			})
		}
	}
}
