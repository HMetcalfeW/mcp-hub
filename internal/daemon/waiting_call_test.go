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
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// waitingServer has tools to change while a call of one waits: slow holds a
// slot until the test frees it, and get, write, plain and ask are the others.
type waitingServer struct {
	mcp           *mcp.Server
	url           string
	ran           atomic.Int32 // calls of get, write, plain and ask that ran
	holding, free chan struct{}
	release       func()                        // closes free, once
	hold          atomic.Pointer[chan struct{}] // tools/list waits until it is closed
	listAsked     chan struct{}
	refuseList    atomic.Bool
}

func (s *waitingServer) add(name, description string, annotations *mcp.ToolAnnotations) {
	s.mcp.AddTool(&mcp.Tool{
		Name: name, Description: description, Annotations: annotations,
		InputSchema: map[string]any{"type": "object"},
	}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		s.ran.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
	})
}

// addAsk adds a tool that puts a question to the person, and runs when the call
// comes back with the reply.
func (s *waitingServer) addAsk(annotations *mcp.ToolAnnotations) {
	s.mcp.AddTool(&mcp.Tool{Name: "ask", InputSchema: map[string]any{"type": "object"}, Annotations: annotations},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"q": &mcp.ElicitParams{Message: "go on?"}}}, nil
			}
			s.ran.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
}

// A stateless server speaks the newer protocol, in which a call that is asked a
// question ends, and comes back with the reply.
func startWaitingServer(t *testing.T, stateless bool) *waitingServer {
	t.Helper()
	s := &waitingServer{
		mcp:     mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil),
		holding: make(chan struct{}, 1), free: make(chan struct{}), listAsked: make(chan struct{}, 64),
	}
	s.mcp.AddTool(&mcp.Tool{Name: "slow", InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			s.holding <- struct{}{}
			<-s.free
			return &mcp.CallToolResult{}, nil
		})
	s.add("get", "answers", &mcp.ToolAnnotations{ReadOnlyHint: true})
	s.add("write", "answers", &mcp.ToolAnnotations{DestructiveHint: new(false)})
	s.add("plain", "answers", nil) // a write, unless strict_destructive is set
	s.addAsk(&mcp.ToolAnnotations{ReadOnlyHint: true})

	serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp },
		&mcp.StreamableHTTPOptions{Stateless: stateless})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				hold := s.hold.Load()
				select {
				case s.listAsked <- struct{}{}:
				default:
				}
				if hold != nil {
					select {
					case <-*hold:
					case <-r.Context().Done():
						return
					}
				}
				if s.refuseList.Load() {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
			}
		}
		serve.ServeHTTP(w, r)
	}))
	s.release = sync.OnceFunc(func() { close(s.free) })
	t.Cleanup(func() {
		s.release() // or a held call keeps the server from closing
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}

// waiting is a daemon over one waitingServer, and one tool call that waits for
// the server's only slot.
type waiting struct {
	t      *testing.T
	ctx    context.Context
	server *waitingServer
	d      *Daemon // nil where the test starts the daemon on its socket
	log    *lockedBuffer
	cwd    string // of the sessions and calls, where a repository has the server
	answer chan string
}

// prepareWaiting is the server and the settings of a daemon that is to be started.
func prepareWaiting(t *testing.T, stateless bool) (*waiting, Options) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), longEnough)
	t.Cleanup(cancel)
	w := &waiting{t: t, ctx: ctx, server: startWaitingServer(t, stateless), log: &lockedBuffer{}, answer: make(chan string, 1)}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultWrite = "allow"
	up := config.ServerConfig{Transport: config.TransportHTTP, URL: w.server.url, MaxInflight: 1}
	if stateless {
		// The daemon puts a server's question to the one session that called.
		up.Scope = config.ScopeSession
	}
	cfg.Servers["up"] = up
	return w, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		Logger: slog.New(slog.NewTextHandler(w.log, nil)),
	}
}

func newWaiting(t *testing.T) *waiting {
	t.Helper()
	w, opts := prepareWaiting(t, false)
	w.d = newTestDaemonDirect(t, opts)
	return w
}

// agrees answers every question with yes, after asked has run.
func agrees(asked func()) *mcp.ClientOptions {
	return &mcp.ClientOptions{
		ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			if asked != nil {
				asked()
			}
			return &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}}, nil
		},
	}
}

// session is an MCP client of one mode that agrees whenever it is asked.
func (w *waiting) session(mode, name string) *mcp.ClientSession {
	w.t.Helper()
	return connectInMemoryBridgeSession(w.t, w.d, mode, name, passthroughParams{cwd: w.cwd}, "", agrees(nil))
}

// call makes one call through a door and returns what its caller reads.
func (w *waiting) call(door string, session *mcp.ClientSession, tool string) string {
	if door == "http" {
		res, status, msg := w.d.execHTTPToolCall(w.ctx, ToolCallRequest{ID: "up__" + tool, Cwd: w.cwd})
		if status != http.StatusOK {
			return fmt.Sprint(status, " ", msg)
		}
		raw, _ := json.Marshal(res.Content)
		return fmt.Sprint(status, " ", string(raw))
	}
	params := &mcp.CallToolParams{Name: "up__" + tool}
	if door == ModeMeta {
		name := metaToolCallRead
		if tool == "write" || tool == "plain" {
			name = metaToolCallWrite
		}
		params = &mcp.CallToolParams{Name: name, Arguments: map[string]any{"id": "up__" + tool}}
	}
	res, err := session.CallTool(w.ctx, params)
	if err != nil {
		return err.Error()
	}
	raw, _ := json.Marshal(res.Content)
	return string(raw)
}

// hold makes a call that takes the server's only slot.
func (w *waiting) hold(door string, session *mcp.ClientSession) (ended <-chan string) {
	w.t.Helper()
	out := make(chan string, 1)
	go func() { out <- w.call(door, session, "slow") }()
	select {
	case <-w.server.holding:
	case <-w.ctx.Done():
		w.t.Fatal("no call reached the server")
	case got := <-out:
		w.t.Fatalf("the call that was to hold the slot ended: %s", got)
	}
	return out
}

// awaitQueued returns once a call waits for a slot. The stack is the one place
// that shows such a call, so the tests that use it do not run in parallel.
func awaitQueued(t *testing.T, answer <-chan string) {
	t.Helper()
	var early string
	stacks := make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		select {
		case early = <-answer:
			return true
		default:
		}
		for stack := range bytes.SplitSeq(stacks[:runtime.Stack(stacks, true)], []byte("\n\n")) {
			if bytes.Contains(stack, []byte("(*Upstream).acquireSlot(")) && bytes.Contains(stack, []byte("(*Upstream).startCall(")) {
				return true
			}
		}
		return false
	}, longEnough, 5*time.Millisecond, "no call waits for a slot: were acquireSlot and startCall renamed?")
	require.Empty(t, early, "the call did not wait for the slot")
}

// awaitList waits until the catalog holds what listed says of a tool.
func (w *waiting) awaitList(name string, listed func(*mcp.Tool) bool) {
	w.t.Helper()
	require.Eventually(w.t, func() bool {
		te, found := findCatalogTool(w.d.catalogSnapshot().Servers["up"].Tools, name)
		return listed(map[bool]*mcp.Tool{true: te.Tool}[found])
	}, longEnough, 5*time.Millisecond, "the daemon has not read the change")
}

func (w *waiting) reconfigure(change func(*config.Config)) {
	w.t.Helper()
	_, err := config.Update(w.d.configPath, func(c *config.Config) error {
		change(c)
		return nil
	})
	require.NoError(w.t, err)
	rec := httptest.NewRecorder()
	w.d.handleReload(rec, httptest.NewRequestWithContext(w.ctx, http.MethodPost, "/v1/reload", nil))
	require.Equal(w.t, http.StatusOK, rec.Code, rec.Body.String())
}

func destructive(tool *mcp.Tool) bool {
	return tool != nil && tool.Annotations != nil && tool.Annotations.DestructiveHint != nil && *tool.Annotations.DestructiveHint
}

var waitingDoors = []string{ModeMeta, "http", ModePassthrough}

// A call waits for a slot after it was allowed, and its tool changes meanwhile:
// it must not be sent, whichever way it came in.
func TestAWaitingCallIsSentOnlyAsItWasAllowed(t *testing.T) {
	const changed = "changed while the call waited for the server, so it was not sent"
	harm := &mcp.ToolAnnotations{DestructiveHint: new(true)}
	for name, tc := range map[string]struct {
		tool   string // default get
		change func(w *waiting, door string)
		want   string // in the answer
		status string // of the HTTP API
		line   string // in the log
		ran    int32
	}{
		"turned destructive": {
			change: func(w *waiting, _ string) {
				w.server.add("get", "answers", harm)
				w.awaitList("get", destructive)
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		"another definition of the same tier": {
			change: func(w *waiting, _ string) {
				w.server.add("get", "answers otherwise", &mcp.ToolAnnotations{ReadOnlyHint: true})
				w.awaitList("get", func(tool *mcp.Tool) bool { return tool != nil && tool.Description == "answers otherwise" })
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		"another tier by a setting": {
			tool: "plain",
			change: func(w *waiting, _ string) {
				w.reconfigure(func(c *config.Config) { c.Policy.StrictDestructive = true })
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		"the same tier by another setting": {
			change: func(w *waiting, _ string) {
				def, found := findCatalogTool(w.d.catalogSnapshot().Servers["up"].Tools, "get")
				require.True(w.t, found)
				hash, err := catalog.DefinitionHash(def.Tool)
				require.NoError(w.t, err)
				w.reconfigure(func(c *config.Config) {
					s := c.Servers["up"]
					// The same tool in the same tier, which now a person has pinned.
					s.ReadOnlyOverrides = []config.ReadOnlyOverride{{Tool: "get", DefinitionHash: hash}}
					c.Servers["up"] = s
				})
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		"removed": {
			change: func(w *waiting, _ string) {
				w.server.mcp.RemoveTools("get")
				w.awaitList("get", func(tool *mcp.Tool) bool { return tool == nil })
			},
			want: "no longer advertised", status: "404 ", line: `outcome=refused sent=false`,
		},
		"an approved write turned destructive": {
			tool: "write",
			change: func(w *waiting, _ string) {
				w.server.add("write", "answers", harm)
				w.awaitList("write", destructive)
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		// The pool has the server's notice and the catalog does not have the list.
		"a change announced and not yet read": {
			change: func(w *waiting, _ string) {
				for len(w.server.listAsked) > 0 {
					<-w.server.listAsked
				}
				hold := make(chan struct{})
				w.server.hold.Store(&hold)
				w.t.Cleanup(func() { w.server.hold.Store(nil) })
				w.server.add("get", "answers", harm)
				await(w.t, w.server.listAsked, "the daemon to read because of the notice")
				w.server.free <- struct{}{}
				select {
				case <-w.server.listAsked: // the waiting call reads for itself
				case got := <-w.answer:
					w.answer <- got
				case <-w.ctx.Done():
					w.t.Fatal("the call neither read the list nor ended")
				}
				close(hold)
			},
			want: changed, status: "403 ", line: `outcome=refused sent=false`,
		},
		"a change announced and a list that cannot be read": {
			change: func(w *waiting, _ string) {
				for len(w.server.listAsked) > 0 {
					<-w.server.listAsked
				}
				w.server.refuseList.Store(true)
				w.server.add("get", "answers", harm)
				await(w.t, w.server.listAsked, "the daemon to read because of the notice")
			},
			want: `server`, status: "502 ", line: `outcome=unavailable sent=false`,
		},
		"another tool changed": {
			change: func(w *waiting, _ string) {
				w.server.add("write", "answers otherwise", harm)
				w.awaitList("write", destructive)
			},
			want: "pong", status: "200 ", line: `outcome=ok sent=true`, ran: 1,
		},
	} {
		for _, door := range waitingDoors {
			tool := tc.tool
			if tool == "" {
				tool = "get"
			}
			// The HTTP API cannot ask a person, so it holds no approved call.
			if door == "http" && tool == "write" {
				continue
			}
			t.Run(name+"/"+door, func(t *testing.T) {
				w := newWaiting(t)
				if tool == "write" {
					w.reconfigure(func(c *config.Config) { c.Policy.DefaultWrite = "ask" })
				}
				var holder, caller *mcp.ClientSession
				holder = w.session(ModePassthrough, "holder")
				if door != "http" {
					caller = w.session(door, "caller")
				}
				require.NoError(t, w.d.syncServerSingleflightInternal(w.ctx, w.d.resolveEffectiveView(""), "up", "", false))
				held := w.hold(ModePassthrough, holder)
				go func() { w.answer <- w.call(door, caller, tool) }()
				awaitQueued(t, w.answer)

				tc.change(w, door)
				w.server.release()
				got := <-w.answer
				<-held

				assert.Contains(t, got, tc.want)
				if door == "http" {
					assert.Contains(t, got, tc.status)
				}
				assert.Equal(t, tc.ran, w.server.ran.Load(), "calls that arrived")
				assert.Regexp(t, `msg="tool call" door=`+door+` server=up tool=`+tool+` `+tc.line, w.log.String())
			})
		}
	}
}

// The file that names a repository's server changes, or goes, while a call waits:
// a new call would be refused, and so is this one.
func TestAWaitingCallIsNotSentToAServerNoLongerTrusted(t *testing.T) {
	for name, change := range map[string]func(path string) error{
		"edited": func(path string) error {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(path, append(raw, "\n# edited\n"...), 0o600)
		},
		"removed": os.Remove,
	} {
		for _, door := range waitingDoors {
			t.Run(name+"/"+door, func(t *testing.T) {
				w, opts := prepareWaiting(t, false)
				opts.ConfigPath = writeTestConfig(t, opts.RuntimeDir, config.Default())
				w.cwd = createTestGitRepo(t, "repo")
				path := writeRepoConfig(t, w.cwd, map[string]config.ServerConfig{
					"up": {Transport: config.TransportHTTP, URL: w.server.url, MaxInflight: 1},
				})
				trustRepoConfig(t, config.TrustedPath(opts.RuntimeDir), path)
				w.d = newTestDaemonDirect(t, opts)
				var holder, caller *mcp.ClientSession
				holder = w.session(ModePassthrough, "holder")
				if door != "http" {
					caller = w.session(door, "caller")
				}
				held := w.hold(ModePassthrough, holder)
				go func() { w.answer <- w.call(door, caller, "get") }()
				awaitQueued(t, w.answer)

				require.NoError(t, change(path))
				w.server.release()
				got := <-w.answer
				<-held

				w.assertServerChanged(door, got)
			})
		}
	}
}

func (w *waiting) assertServerChanged(door, got string) {
	w.t.Helper()
	assert.Contains(w.t, got, "changed or is no longer trusted, so the call was not sent")
	assert.Zero(w.t, w.server.ran.Load(), "calls that arrived")
	assert.Regexp(w.t, `msg="tool call" door=`+door+` server=up tool=get outcome=refused sent=false .*reason="the server's configuration changed or is no longer trusted"`, w.log.String())
}

// A session keeps its own connection when the server gets another address, so
// a call that waits would go to the server the settings no longer name.
func TestAWaitingCallIsNotSentToTheServerThatWasReplaced(t *testing.T) {
	for _, door := range []string{ModeMeta, ModePassthrough} {
		t.Run(door, func(t *testing.T) {
			w := newWaiting(t)
			other := startWaitingServer(t, false)
			to := func(url string) {
				w.reconfigure(func(c *config.Config) {
					s := c.Servers["up"]
					s.Scope, s.URL = config.ScopeSession, url
					c.Servers["up"] = s
				})
			}
			to(w.server.url)
			caller := w.session(door, "caller")
			held := w.hold(door, caller)
			go func() { w.answer <- w.call(door, caller, "get") }()
			awaitQueued(t, w.answer)

			to(other.url)
			w.server.release()
			got := <-w.answer
			<-held

			w.assertServerChanged(door, got)
			assert.Contains(t, w.call(door, caller, "get"), "pong", "the next call")
			assert.Zero(t, w.server.ran.Load(), "calls the replaced server got")
			assert.EqualValues(t, 1, other.ran.Load(), "calls the new server got")
		})
	}
}

// A call that continues after the server asked a question waits for a slot
// again, and is held to what that round of it was decided on.
func TestAContinuedCallThatWaitedIsSentOnlyAsItWasAllowed(t *testing.T) {
	for _, door := range []string{ModeMeta, ModePassthrough} {
		for name, changes := range map[string]bool{"as it was": false, "turned destructive": true} {
			t.Run(door+"/"+name, func(t *testing.T) {
				w, opts := prepareWaiting(t, true)
				socket, _, _ := startTestDaemon(t, opts)
				held := make(chan string, 1)
				var caller *mcp.ClientSession
				// The question is asked between the two rounds: the slot is taken then.
				// Each session has its own slot, so the call that takes it is the same session's.
				_, caller = connectUDSMCPClient(t, socket, door, "", agrees(func() {
					go func() { held <- w.call(door, caller, "slow") }()
					select {
					case <-w.server.holding:
					case <-w.ctx.Done():
					}
				}))
				go func() { w.answer <- w.call(door, caller, "ask") }()
				awaitQueued(t, w.answer)

				if changes {
					for len(w.server.listAsked) > 0 {
						<-w.server.listAsked
					}
					w.server.addAsk(&mcp.ToolAnnotations{DestructiveHint: new(true)})
					await(t, w.server.listAsked, "the daemon to read because of the notice")
				}
				w.server.release()
				got := <-w.answer
				<-held

				if changes {
					assert.Contains(t, got, "changed while the call waited for the server, so it was not sent")
					assert.Zero(t, w.server.ran.Load(), "the reply reached the server")
					assert.Regexp(t, `msg="tool call" door=`+door+` server=up tool=ask outcome=refused sent=false`, w.log.String())
				} else {
					assert.Contains(t, got, "pong")
					assert.EqualValues(t, 1, w.server.ran.Load())
				}
			})
		}
	}
}

// A call that finds its list old and unreadable, after the server said it
// changed, is told which server that is.
func TestACallOverAListThatCannotBeReadNamesTheServer(t *testing.T) {
	w := newWaiting(t)
	caller := w.session(ModePassthrough, "caller")
	require.NoError(t, w.d.syncServerSingleflightInternal(w.ctx, w.d.resolveEffectiveView(""), "up", "", false))
	require.Contains(t, w.call(ModePassthrough, caller, "get"), "pong")
	for len(w.server.listAsked) > 0 {
		<-w.server.listAsked
	}
	w.server.refuseList.Store(true)
	w.server.add("get", "answers otherwise", nil)
	await(t, w.server.listAsked, "the daemon to read because of the notice")

	assert.Contains(t, w.call(ModePassthrough, caller, "get"), `"text":"server \"up\": `)
}
