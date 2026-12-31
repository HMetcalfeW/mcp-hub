package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

// countedServer is an HTTP server with a read and a destructive tool, a resource
// and a prompt, that counts the connects to it and the tool calls it gets.
type countedServer struct {
	url             string
	connects, calls atomic.Int32
}

// startCountedServer starts one. answer, where not nil, may answer a request in
// the server's place, and says whether it did.
func startCountedServer(t *testing.T, answer func(w http.ResponseWriter, r *http.Request, method string) bool) *countedServer {
	t.Helper()
	upstream := mcp.NewServer(&mcp.Implementation{Name: "counted", Version: "1"}, nil)
	done := func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	object := map[string]any{"type": "object"}
	upstream.AddTool(&mcp.Tool{Name: "read", InputSchema: object,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, done)
	upstream.AddTool(&mcp.Tool{Name: "erase", InputSchema: object,
		Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)}}, done)
	upstream.AddResource(&mcp.Resource{Name: "note", URI: "file:///note"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{}, nil
		})
	upstream.AddPrompt(&mcp.Prompt{Name: "greet"},
		func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			return &mcp.GetPromptResult{}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil)

	s := &countedServer{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg struct {
			Method string `json:"method"`
		}
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			_ = json.Unmarshal(body, &msg)
		}
		switch msg.Method {
		case "server/discover": // the first request of a connect
			s.connects.Add(1)
		case "tools/call":
			s.calls.Add(1)
		}
		if answer != nil && answer(w, r, msg.Method) {
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	s.url = ts.URL
	return s
}

// upstreamToCount is a server of one transport, the name of a read tool it has,
// and how often it has been started or connected to.
type upstreamToCount struct {
	cfg    config.ServerConfig
	tool   string
	starts func() int
}

func countedUpstream(t *testing.T, transport, scope string) upstreamToCount {
	t.Helper()
	if transport == config.TransportStdio {
		counter := filepath.Join(shortTempDir(t), "starts")
		return upstreamToCount{
			cfg: mockUpstreamConfig(scope, "meta", "--start-counter", counter), tool: "get_items",
			starts: func() int { return countLines(t, counter) },
		}
	}
	up := startCountedServer(t, nil)
	return upstreamToCount{
		cfg: config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, tool: "read",
		starts: func() int { return int(up.connects.Load()) },
	}
}

// neverListed runs a daemon over one server, srv, that nothing has listed.
func neverListed(t *testing.T, srv config.ServerConfig, opts Options) (sock string, log *callLines) {
	t.Helper()
	log = &callLines{}
	opts.RuntimeDir = shortTempDir(t)
	opts.Logger = slog.New(slog.NewJSONHandler(log, nil))
	cfg := config.Default()
	cfg.Servers["srv"] = srv
	opts.ConfigPath = writeTestConfig(t, opts.RuntimeDir, cfg)
	sock, _, _, _ = startTestDaemonFull(t, opts)
	return sock, log
}

func TestAFirstCallStartsTheServerOnce(t *testing.T) {
	t.Parallel()
	for _, transport := range []string{config.TransportHTTP, config.TransportStdio} {
		for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
			for _, mode := range []string{"http api", ModeMeta} {
				t.Run(transport+" "+scope+" "+mode, func(t *testing.T) {
					t.Parallel()
					up := countedUpstream(t, transport, scope)
					sock, _ := neverListed(t, up.cfg, Options{})
					client, id := NewClient(sock), "srv__"+up.tool

					if mode == ModeMeta {
						_, session := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, nil)
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{
							Name: metaToolCallRead, Arguments: map[string]any{"id": id}})
						require.NoError(t, err)
						require.False(t, res.IsError, "%+v", res.Content)
					} else {
						res, err := client.CallTool(t.Context(), ToolCallRequest{ID: id})
						require.NoError(t, err)
						require.False(t, res.IsError, "%+v", res.Content)
					}
					assert.Equal(t, 1, up.starts())

					// The list the call read is in the catalog: a search has it and lists no other.
					found, err := client.DiscoverTools(t.Context(), DiscoverRequest{Query: up.tool})
					require.NoError(t, err)
					require.NotEmpty(t, found.Matches)
					assert.Equal(t, id, found.Matches[0].ID)
					assert.Equal(t, 1, up.starts())
				})
			}
		}
	}
}

// The call reads the tool list alone. The other lists are there when asked for.
func TestResourcesAndPromptsAreThereAfterAFirstCall(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			t.Parallel()
			up := startCountedServer(t, nil)
			sock, _ := neverListed(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}, Options{})
			_, caller := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, nil)
			res, err := caller.CallTool(t.Context(), &mcp.CallToolParams{
				Name: metaToolCallRead, Arguments: map[string]any{"id": "srv__read"}})
			require.NoError(t, err)
			require.False(t, res.IsError, "%+v", res.Content)

			_, other := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, nil)
			for _, session := range []*mcp.ClientSession{caller, other} {
				resources, err := session.ListResources(t.Context(), nil)
				require.NoError(t, err)
				assert.Len(t, resources.Resources, 1)
				prompts, err := session.ListPrompts(t.Context(), nil)
				require.NoError(t, err)
				assert.Len(t, prompts.Prompts, 1)
			}
		})
	}
}

func TestADeniedFirstCallIsNotSentAndSaysWhy(t *testing.T) {
	t.Parallel()
	up := startCountedServer(t, nil)
	sock, _ := neverListed(t, config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}, Options{})
	_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "srv__erase"})
	require.ErrorContains(t, err, `(status 403): tool "srv__erase" (destructive) is denied by policy`)
	assert.Zero(t, up.calls.Load())
	assert.EqualValues(t, 1, up.connects.Load())
}

// A pattern that matches no tool hides nothing, so the log names it, once, when
// the server is first listed.
func TestAFirstCallNamesAPatternThatMatchesNoTool(t *testing.T) {
	t.Parallel()
	up := startCountedServer(t, nil)
	srv := config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, HideTools: []string{"zzz_*"}}
	sock, log := neverListed(t, srv, Options{})
	client := NewClient(sock)
	for _, tool := range []string{"read", "read", "gone"} {
		_, err := client.CallTool(t.Context(), ToolCallRequest{ID: "srv__" + tool})
		assert.Equal(t, tool == "gone", err != nil, "%s: %v", tool, err)
	}
	assert.Equal(t, 1, strings.Count(log.text(), catalog.UnmatchedWarning), log.text())
	assert.Contains(t, log.text(), `"patterns":["zzz_*"]`)
}

// The caller and the call line are told what the server said, after one try.
func TestWhatAFirstCallSaysOfAServerThatFails(t *testing.T) {
	t.Parallel()
	const signIn = `authentication required for server "srv": upstream server returned HTTP 401 Unauthorized; ` +
		`configure auth = "bearer" or "oauth" for server "srv" in config.toml`
	const connect = `failed to connect to server "srv": `
	refuse := func(status int) func(http.ResponseWriter, *http.Request, string) bool {
		return func(w http.ResponseWriter, _ *http.Request, _ string) bool {
			w.WriteHeader(status)
			return true
		}
	}
	atList := func(do func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request, string) bool {
		return func(w http.ResponseWriter, r *http.Request, method string) bool {
			if method != "tools/list" {
				return false
			}
			do(w, r)
			return true
		}
	}
	never := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	for _, tc := range []struct {
		name   string
		answer func(http.ResponseWriter, *http.Request, string) bool
		status int
		says   string
		line   map[string]any // what the call line has besides the ids
		state  string         // of the server, as hub list shows it
	}{
		{"asks to sign in", refuse(http.StatusUnauthorized), http.StatusUnauthorized, signIn,
			map[string]any{"outcome": "sign_in_required", "cause": "sign_in", "http_status": 401.0}, "auth_required"},
		{"forbids", refuse(http.StatusForbidden), http.StatusForbidden,
			connect + `access forbidden: server "srv" returned HTTP 403 Forbidden`,
			map[string]any{"outcome": "unavailable", "cause": "forbidden", "http_status": 403.0}, "error"},
		{"errs", refuse(http.StatusInternalServerError), http.StatusBadGateway,
			connect + "connect HTTP upstream srv: ",
			map[string]any{"outcome": "unavailable", "cause": "http", "http_status": 500.0}, "error"},
		{"never answers", func(_ http.ResponseWriter, r *http.Request, _ string) bool {
			<-r.Context().Done()
			return true
		}, http.StatusBadGateway, connect + "connect HTTP upstream srv: context deadline exceeded",
			map[string]any{"outcome": "unavailable", "cause": "timeout"}, "error"},
		{"never lists", atList(never), http.StatusBadGateway,
			connect + "list tools for upstream srv: context deadline exceeded",
			map[string]any{"outcome": "unavailable", "cause": "timeout"}, "error"},
		{"asks to sign in at the list", atList(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}), http.StatusUnauthorized, signIn,
			map[string]any{"outcome": "sign_in_required", "cause": "sign_in", "http_status": 401.0}, "auth_required"},
	} {
		for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
			t.Run(tc.name+" "+scope, func(t *testing.T) {
				t.Parallel()
				up := startCountedServer(t, tc.answer)
				srv := config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope}
				// Long enough for a loaded machine to get an answer that does come.
				sock, log := neverListed(t, srv, Options{PoolOpts: pool.Options{ConnectTimeout: 5 * time.Second, ListToolsTimeout: time.Second}})
				client := NewClient(sock)

				_, err := client.CallTool(t.Context(), ToolCallRequest{ID: "srv__read"})
				require.ErrorContains(t, err, fmt.Sprintf("(status %d): %s", tc.status, tc.says))
				assert.EqualValues(t, 1, up.connects.Load())
				want := map[string]any{"door": "http", "server": "srv", "tool": "read", "sent": false,
					"args_bytes": 0.0, "result_bytes": 0.0}
				for k, v := range tc.line {
					want[k] = v
				}
				assert.Equal(t, []map[string]any{want}, log.calls(t))
				servers, err := client.Servers(t.Context(), "")
				require.NoError(t, err)
				require.Len(t, servers.Servers, 1)
				assert.Equal(t, tc.state, servers.Servers[0].State)
			})
		}
	}
}

// A mistake in a server's settings shows at its first call. The log has what the
// caller is told, and a call in the pause after it adds nothing.
func TestTheLogSaysWhyAFirstCallFailed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		scope string
		lines int // of two calls
	}{{config.ScopeShared, 1}, {config.ScopeSession, 2}} {
		t.Run(tc.scope, func(t *testing.T) {
			t.Parallel()
			now := time.Now() // it stands still, so the pause does not end
			missing := filepath.Join(shortTempDir(t), "no-such-program")
			sock, log := neverListed(t, config.ServerConfig{Transport: config.TransportStdio, Command: missing, Scope: tc.scope},
				Options{PoolOpts: pool.Options{Now: func() time.Time { return now }}})
			for range 2 {
				_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "srv__read"})
				require.ErrorContains(t, err, "start upstream srv: ")
			}
			assert.Equal(t, tc.lines, strings.Count(log.text(),
				`"error":"failed to connect to server \"srv\": start upstream srv: `), log.text())
		})
	}
}

func TestAFirstCallStartsAStdioServerThatNeverAnswersOnce(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			t.Parallel()
			counter := filepath.Join(shortTempDir(t), "starts")
			// The process has to have counted its start before it is given up on.
			sock, _ := neverListed(t, mockUpstreamConfig(scope, "silent", counter), Options{PoolOpts: pool.Options{ConnectTimeout: 5 * time.Second}})
			_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "srv__read"})
			require.ErrorContains(t, err,
				`(status 502): failed to connect to server "srv": connect upstream srv: context deadline exceeded`)
			assert.Equal(t, 1, countLines(t, counter))
		})
	}
}

// Calls that arrive together share the start of a shared server. A session server
// is started no more than once for each call.
func TestTenFirstCallsAtOnce(t *testing.T) {
	t.Parallel()
	const calls = 10
	for _, transport := range []string{config.TransportHTTP, config.TransportStdio} {
		for _, tc := range []struct {
			name, scope   string
			oneSession    bool
			least, atMost int
		}{
			{"shared, a session each", config.ScopeShared, false, 1, 1},
			{"shared, one session", config.ScopeShared, true, 1, 1},
			{"session, a session each", config.ScopeSession, false, calls, calls},
			{"session, one session", config.ScopeSession, true, 1, calls},
		} {
			t.Run(transport+", "+tc.name, func(t *testing.T) {
				t.Parallel()
				up := countedUpstream(t, transport, tc.scope)
				sock, _ := neverListed(t, up.cfg, Options{})
				// Each call of the HTTP API is a session of its own.
				call := func() error {
					_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "srv__" + up.tool})
					return err
				}
				if tc.oneSession {
					_, session := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, nil)
					call = func() error {
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{
							Name: metaToolCallRead, Arguments: map[string]any{"id": "srv__" + up.tool}})
						if err == nil && res.IsError {
							err = fmt.Errorf("%v", res.Content[0].(*mcp.TextContent).Text)
						}
						return err
					}
				}
				var wg sync.WaitGroup
				for range calls {
					wg.Go(func() { assert.NoError(t, call()) })
				}
				wg.Wait()
				assert.GreaterOrEqual(t, up.starts(), tc.least)
				assert.LessOrEqual(t, up.starts(), tc.atMost)
			})
		}
	}
}

func TestAFirstCallToARepositoryServer(t *testing.T) {
	t.Parallel()
	for _, trusted := range []bool{true, false} {
		t.Run(fmt.Sprintf("trusted %v", trusted), func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			trustPath := config.TrustedPath(runtimeDir)
			repoDir := createTestGitRepo(t, "first-call")
			up := countedUpstream(t, config.TransportStdio, config.ScopeShared)
			repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"srv": up.cfg})
			if trusted {
				trustRepoConfig(t, trustPath, repoCfgPath)
			}
			sock, _, _, _ := startTestDaemonFull(t, Options{
				RuntimeDir: runtimeDir, TrustPath: trustPath,
				ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
			})
			client := NewClient(sock)

			_, err := client.CallTool(t.Context(), ToolCallRequest{ID: "srv__" + up.tool, Cwd: repoDir})
			if !trusted {
				require.ErrorContains(t, err, `(status 403): server "srv" is defined in an untrusted repo config`)
				assert.Zero(t, up.starts())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 1, up.starts())
			found, err := client.DiscoverTools(t.Context(), DiscoverRequest{Query: up.tool, Cwd: repoDir})
			require.NoError(t, err)
			require.NotEmpty(t, found.Matches)
			assert.Equal(t, 1, up.starts())
		})
	}
}
