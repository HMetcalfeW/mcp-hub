package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

const olderProtocol = "2025-11-25"

// argsServer keeps the arguments of every call as they arrived.
type argsServer struct {
	url      string
	srv      *mcp.Server
	mu       sync.Mutex
	got      []string
	unlisted string // left out of tools/list, and still served
}

// add serves tool, which keeps the arguments of a call and answers "pong".
// The tool "confirm" first asks a question of its own.
func (s *argsServer) add(name, description string, annotations *mcp.ToolAnnotations) {
	s.srv.AddTool(&mcp.Tool{Name: name, Description: description, Annotations: annotations,
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"o": map[string]any{"type": "object"}}}},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if name == "confirm" && len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{RequestState: "asked", InputRequests: mcp.InputRequestMap{"sure": &mcp.ElicitParams{
					Mode: "form", Message: "sure?",
					RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{}},
				}}}, nil
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.got = append(s.got, string(req.Params.Arguments))
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
}

func (s *argsServer) hideUnlisted(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		if list, ok := res.(*mcp.ListToolsResult); ok {
			s.mu.Lock()
			defer s.mu.Unlock()
			list.Tools = slices.DeleteFunc(slices.Clone(list.Tools), func(t *mcp.Tool) bool { return t.Name == s.unlisted })
		}
		return res, err
	}
}

// endingWith ends a call the server still handles once end is done. A question the
// server asked has no answer after its client left, and the server would wait for
// one for ever before it closes.
func endingWith(end context.Context) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(end, cancel)()
			return next(ctx, method, req)
		}
	}
}

func (s *argsServer) received() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.got...)
}

func startArgsServer(t *testing.T) *argsServer {
	t.Helper()
	s := &argsServer{srv: mcp.NewServer(&mcp.Implementation{Name: "args", Version: "1"}, nil)}
	s.srv.AddReceivingMiddleware(s.hideUnlisted, endingWith(t.Context()))
	no, yes := false, true
	for name, annotations := range map[string]*mcp.ToolAnnotations{
		"read":    {ReadOnlyHint: true},
		"write":   {DestructiveHint: &no},
		"drop":    {DestructiveHint: &yes},
		"confirm": {DestructiveHint: &yes},
		"plain":   nil, // a write, or destructive under strict_destructive
	} {
		s.add(name, "", annotations)
	}
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.srv }, nil))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}

type policyFixture struct {
	server    *argsServer
	dir, sock string
	cfg       *config.Config
	log       *callLines
}

func newPolicyFixture(t *testing.T, rules func(*config.PolicyConfig)) *policyFixture {
	t.Helper()
	f := &policyFixture{server: startArgsServer(t), dir: shortTempDir(t), cfg: config.Default(), log: &callLines{}}
	rules(&f.cfg.Policy)
	f.cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: f.server.url}
	f.sock, _, _ = startTestDaemon(t, Options{
		RuntimeDir: f.dir, ConfigPath: writeTestConfig(t, f.dir, f.cfg), CacheDir: filepath.Join(f.dir, "cache"),
		Version: "1.0.0", Logger: slog.New(slog.NewJSONHandler(f.log, nil)),
	})
	return f
}

// session is a passthrough client that answers the hub's question with answer,
// or cannot be asked when answer is empty.
func (f *policyFixture) session(t *testing.T, protocol, answer string) (*mcp.ClientSession, func() []string) {
	t.Helper()
	var (
		mu    sync.Mutex
		asked []string
		opts  *mcp.ClientOptions
	)
	if answer != "" {
		opts = &mcp.ClientOptions{ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, req.Params.Message)
			return &mcp.ElicitResult{Action: answer, Content: map[string]any{"confirm": answer == elicitActionAccept}}, nil
		}}
	}
	_, sess := connectUDSMCPClient(t, f.sock, ModePassthrough, protocol, opts)
	return sess, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), asked...)
	}
}

// trustedRepo is a repository whose file, trusted by the user, declares the
// fixture's server as "local".
func (f *policyFixture) trustedRepo(t *testing.T, extra string) string {
	t.Helper()
	repo := shortTempDir(t)
	require.NoError(t, os.Mkdir(filepath.Join(repo, ".git"), 0o700))
	content := []byte("[servers.local]\ntransport = \"http\"\nurl = \"" + f.server.url + "\"\n" + extra)
	path := filepath.Join(repo, ".mcp-hub.toml")
	require.NoError(t, os.WriteFile(path, content, 0o600))
	sum := sha256.Sum256(content)
	_, err := config.NewTrustStore(config.TrustedPath(f.dir)).Trust(path, hex.EncodeToString(sum[:]))
	require.NoError(t, err)
	return repo
}

// repoSession is a client in repo that cannot be asked.
func (f *policyFixture) repoSession(t *testing.T, repo, mode string) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := DialMCP(ctx, DialMCPOptions{SocketPath: f.sock, Mode: mode, Cwd: repo})
	require.NoError(t, err)
	client := mcp.NewClient(&mcp.Implementation{Name: "repo", Version: "1"}, nil)
	sess, err := client.Connect(ctx, &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sess.Close() })
	return sess
}

func callTool(t *testing.T, sess *mcp.ClientSession, name, args string) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
	require.NoError(t, err)
	return res
}

// Not as a marshaller would write it, and with a value the meta tools would
// repair: passthrough sends it as it is.
const oddArgs = `{"z":1.50,"o":"{\"k\":1}","a":"\u0041"}`

func TestPassthroughHoldsWrittenRules(t *testing.T) {
	t.Parallel()
	ask := func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyAsk }
	for _, tc := range []struct {
		name         string
		rules        func(*config.PolicyConfig)
		tool, answer string
		refusal      string // empty when the call reaches the server
		asked        int
		tier, rule   string // as logged; empty when no rule was asked
		policy       string
	}{
		{name: "nothing written keeps a destructive tool callable", tool: "drop",
			rules: func(*config.PolicyConfig) {}},
		{name: "nothing written beside strict_destructive", tool: "plain",
			rules: func(p *config.PolicyConfig) { p.StrictDestructive = true }},
		{name: "denied by default, written as the built-in is", tool: "drop",
			rules:   func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyDeny },
			refusal: `tool "srv__drop" (destructive) is denied by policy: default_destructive under [policy] in config.toml; to override, set "srv__drop" = "allow" under [policy.tools] in config.toml, then run hub sync`,
			tier:    "destructive", policy: "deny", rule: "policy.default_destructive"},
		{name: "allowed by default, written as the built-in is", tool: "write",
			rules: func(p *config.PolicyConfig) { p.DefaultWrite = config.PolicyAllow },
			tier:  "write", policy: "allow", rule: "policy.default_write"},
		{name: "an unwritten default beside a written one", tool: "drop",
			rules: func(p *config.PolicyConfig) { p.DefaultWrite = config.PolicyDeny },
			tier:  "destructive", policy: "allow", rule: "passthrough"},
		{name: "denied for the server", tool: "write",
			rules: func(p *config.PolicyConfig) {
				p.Servers = map[string]config.ServerPolicy{"srv": {DefaultWrite: config.PolicyDeny}}
			},
			refusal: `tool "srv__write" (write) is denied by policy: default_write under [policy.servers.srv] in config.toml; to override, set "srv__write" = "allow" under [policy.tools] in config.toml, then run hub sync`,
			tier:    "write", policy: "deny", rule: "policy.servers.default_write"},
		{name: "denied for the tool, a read", tool: "read",
			rules:   func(p *config.PolicyConfig) { p.Tools = map[string]string{"srv__read": config.PolicyDeny} },
			refusal: `tool "srv__read" (read) is denied by policy: the "srv__read" entry under [policy.tools] in config.toml; to override, set "srv__read" = "allow" under [policy.tools] in config.toml, then run hub sync`,
			tier:    "read", policy: "deny", rule: "policy.tools"},
		{name: "allowed for the tool over the default", tool: "drop",
			rules: func(p *config.PolicyConfig) {
				p.DefaultDestructive = config.PolicyDeny
				p.Tools = map[string]string{"srv__drop": config.PolicyAllow}
			},
			tier: "destructive", policy: "allow", rule: "policy.tools"},
		{name: "strict_destructive classifies", tool: "plain",
			rules: func(p *config.PolicyConfig) {
				p.StrictDestructive, p.DefaultDestructive = true, config.PolicyDeny
			},
			refusal: `tool "srv__plain" (destructive) is denied by policy: default_destructive under [policy] in config.toml; to override, set "srv__plain" = "allow" under [policy.tools] in config.toml, then run hub sync`,
			tier:    "destructive", policy: "deny", rule: "policy.default_destructive"},
		{name: "strict_destructive of the server classifies", tool: "plain",
			rules: func(p *config.PolicyConfig) {
				p.DefaultDestructive = config.PolicyDeny
				p.Servers = map[string]config.ServerPolicy{"srv": {StrictDestructive: new(true)}}
			},
			refusal: `tool "srv__plain" (destructive) is denied by policy: default_destructive under [policy] in config.toml`,
			tier:    "destructive", policy: "deny", rule: "policy.default_destructive"},
		{name: "ask, accepted", tool: "drop", rules: ask, answer: elicitActionAccept, asked: 1,
			tier: "destructive", policy: "ask", rule: "policy.default_destructive"},
		{name: "ask, declined", tool: "drop", rules: ask, answer: "decline", asked: 1,
			refusal: `tool "srv__drop" (destructive) confirmation decline by user`,
			tier:    "destructive", policy: "ask", rule: "policy.default_destructive"},
		{name: "ask, a client that cannot be asked", tool: "drop", rules: ask,
			refusal: "requires confirmation via MCP form elicitation, which this client does not support",
			tier:    "destructive", policy: "ask", rule: "policy.default_destructive"},
	} {
		for _, protocol := range []string{modernProtocolVersion, olderProtocol} {
			t.Run(tc.name+"/"+protocol, func(t *testing.T) {
				t.Parallel()
				f := newPolicyFixture(t, tc.rules)
				sess, asked := f.session(t, protocol, tc.answer)
				res := callTool(t, sess, "srv__"+tc.tool, oddArgs)

				if tc.refusal == "" {
					assert.False(t, res.IsError, extractResultText(t, res))
					assert.Equal(t, []string{oddArgs}, f.server.received())
				} else {
					assert.True(t, res.IsError)
					assert.Contains(t, extractResultText(t, res), tc.refusal)
					assert.Empty(t, f.server.received())
				}
				assert.Len(t, asked(), tc.asked)

				// A newer client answers with a second request, which has its own line.
				lines := 1
				if tc.asked > 0 && protocol == modernProtocolVersion {
					lines = 2
				}
				require.Eventually(t, func() bool { return len(f.log.calls(t)) == lines }, 10*time.Second, 5*time.Millisecond)
				last := f.log.calls(t)[lines-1]
				for key, want := range map[string]string{"tier": tc.tier, "policy": tc.policy, "rule": tc.rule} {
					if want == "" {
						assert.NotContains(t, last, key)
					} else {
						assert.Equal(t, want, last[key], key)
					}
				}
				if tc.refusal == "" {
					assert.Equal(t, "ok", last["outcome"])
					assert.NotContains(t, last, "reason")
				} else {
					assert.Equal(t, "refused", last["outcome"])
				}
			})
		}
	}
}

func TestPassthroughAsksAboutNoRepeatedKey(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultWrite = config.PolicyAsk })
	sess, asked := f.session(t, modernProtocolVersion, elicitActionAccept)
	res := callTool(t, sess, "srv__write", `{"id":"1","id":"2"}`)
	assert.True(t, res.IsError)
	assert.Contains(t, extractResultText(t, res), `arguments for "srv__write" cannot be approved`)
	assert.Empty(t, asked())
	assert.Empty(t, f.server.received())
}

func TestPassthroughRuleAddedByReloadReachesAnOpenSession(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, func(*config.PolicyConfig) {})
	sess, _ := f.session(t, modernProtocolVersion, "")
	assert.False(t, callTool(t, sess, "srv__drop", `{}`).IsError)

	f.cfg.Policy.Tools = map[string]string{"srv__drop": config.PolicyDeny}
	writeTestConfig(t, f.dir, f.cfg)
	_, err := NewClient(f.sock).Reload(context.Background())
	require.NoError(t, err)

	assert.True(t, callTool(t, sess, "srv__drop", `{}`).IsError)
	assert.Len(t, f.server.received(), 1)
}

// The refusal says how to lift it, and doing what it says does, whichever way
// the call comes in and in a session that is already open.
func TestPassthroughRefusalIsLiftedAsItSays(t *testing.T) {
	t.Parallel()
	const advice = `set "srv__drop" = "allow" under [policy.tools] in config.toml, then run hub sync`
	f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyAsk })
	sess, _ := f.session(t, modernProtocolVersion, "")
	res := callTool(t, sess, "srv__drop", `{}`)
	require.True(t, res.IsError)
	require.Contains(t, extractResultText(t, res), advice)
	meta := f.repoSession(t, "", ModeMeta)
	const metaCall = `{"id":"srv__drop","args":{}}`
	res = callTool(t, meta, "call_destructive", metaCall)
	require.True(t, res.IsError)
	require.Contains(t, extractResultText(t, res), advice)
	hubCall := ToolCallRequest{ID: "srv__drop", Args: json.RawMessage(`{}`), Tier: "destructive"}
	_, err := NewClient(f.sock).CallTool(t.Context(), hubCall)
	require.ErrorContains(t, err, advice)

	file, err := os.OpenFile(filepath.Join(f.dir, "config.toml"), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteString("\n[policy.tools]\n\"srv__drop\" = \"allow\"\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	assert.True(t, callTool(t, sess, "srv__drop", `{}`).IsError, "the file alone changes nothing")

	// What hub sync asks of a running daemon.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client := NewClient(f.sock)
	_, err = client.Reload(ctx)
	require.NoError(t, err)
	_, err = client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	res = callTool(t, sess, "srv__drop", `{}`)
	assert.False(t, res.IsError, extractResultText(t, res))
	res = callTool(t, meta, "call_destructive", metaCall)
	assert.False(t, res.IsError, extractResultText(t, res))
	_, err = client.CallTool(ctx, hubCall)
	require.NoError(t, err)
	assert.Len(t, f.server.received(), 3)
}

// A rule that names a repository's server hides it, so the refusal has to say
// more there. Doing what it says, in new sessions, lifts it whichever way the
// call comes in.
func TestRefusalForARepositorysServerIsLiftedAsItSays(t *testing.T) {
	t.Parallel()
	const advice = `; to override, also declare server "local" in config.toml, set "local__drop" = "allow" under [policy.tools] there, run hub sync and connect again; it then runs in every folder, so its command must take nothing from the current one (absolute paths, no npx or python -m)`
	for _, action := range []string{config.PolicyDeny, config.PolicyAsk} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = action })
			repo := f.trustedRepo(t, "")
			answers := func() []string {
				passthrough := callTool(t, f.repoSession(t, repo, ModePassthrough), "local__drop", `{}`)
				meta := callTool(t, f.repoSession(t, repo, ModeMeta), "call_destructive", `{"id":"local__drop","args":{}}`)
				_, err := NewClient(f.sock).CallTool(t.Context(),
					ToolCallRequest{ID: "local__drop", Args: json.RawMessage(`{}`), Tier: "destructive", Cwd: repo})
				out := []string{extractResultText(t, passthrough), extractResultText(t, meta), ""}
				if err != nil {
					out[2] = err.Error()
				}
				return out
			}
			for i, refusal := range answers() {
				assert.Contains(t, refusal, advice, "way %d", i)
			}
			require.Empty(t, f.server.received())

			f.cfg.Servers["local"] = config.ServerConfig{Transport: config.TransportHTTP, URL: f.server.url}
			f.cfg.Policy.Tools = map[string]string{"local__drop": config.PolicyAllow}
			f.reload(t)
			for i, answer := range answers() {
				assert.NotContains(t, answer, "local__drop", "way %d", i)
			}
			assert.Len(t, f.server.received(), 3)
		})
	}
}

// A call refused when its answer comes back gives up the slot it held while the
// server waited for that answer.
func TestPassthroughRefusedAnswerFreesItsSlot(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	// An older server asks while its call runs, which holds a slot.
	srv := sbMockServerConfig(config.ScopeSession, "--legacy")
	srv.MaxInflight = 1
	cfg.Servers["srv"] = srv
	sock, _ := startSBTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	f := &policyFixture{dir: dir, sock: sock, cfg: cfg}
	sess := f.byHand(t)
	const tool, args = "srv__danger_elicit", `{"mode":"form","message":"Confirm upstream"}`
	asked := callTool(t, sess, tool, args)
	require.True(t, callToolResultNeedsInput(asked))

	cfg.Policy.Tools = map[string]string{tool: config.PolicyDeny}
	f.reload(t)
	var key string
	for k := range asked.InputRequests {
		key = k
	}
	res, err := answer(t, sess, tool, args, key, asked)
	require.NoError(t, err)
	require.Contains(t, extractResultText(t, res), "is denied by policy")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = sess.CallTool(ctx, &mcp.CallToolParams{Name: "srv__inspect_caps"})
	require.NoError(t, err, "the refused call still holds the only slot")
}

// A refusal waits for nothing that closes the server it is about.
func TestPassthroughRefusesWhileTheServerIsEvicted(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyDeny })
	ending, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return f.server.srv }, nil)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete { // the end of a session is never answered
			once.Do(func() { close(ending) })
			<-release
		}
		serve.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		close(release)
		ts.CloseClientConnections()
		ts.Close()
	})
	f.cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	f.reload(t)
	sess, _ := f.session(t, modernProtocolVersion, "")
	// Connects the server, so that the reload has a session to end.
	require.False(t, callTool(t, sess, "srv__read", `{}`).IsError)

	f.cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, MaxInflight: 1}
	writeTestConfig(t, f.dir, f.cfg)
	reloaded := make(chan error, 1)
	go func() {
		_, err := NewClient(f.sock).Reload(context.Background())
		reloaded <- err
	}()
	select {
	case <-ending:
	case <-time.After(10 * time.Second):
		t.Fatal("the reload ended no session")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "srv__drop"})
	require.NoError(t, err)
	assert.Contains(t, extractResultText(t, res), "is denied by policy")
	assert.Empty(t, reloaded, "the eviction was over before the call")
	require.NoError(t, <-reloaded)
}

// A repository's file declares servers; what the user wrote holds for them, and
// a file that brings rules of its own is not used at all.
func TestPassthroughRepoFileCannotLoosenWrittenRules(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, extra string
		offered     bool
	}{
		{name: "servers alone", offered: true},
		{name: "with a policy of its own", extra: "\n[policy]\ndefault_destructive = \"allow\"\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyDeny })
			sess := f.repoSession(t, f.trustedRepo(t, tc.extra), ModePassthrough)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "local__drop"})
			if !tc.offered {
				require.ErrorContains(t, err, "unknown tool")
			} else {
				require.NoError(t, err)
				assert.Contains(t, extractResultText(t, res), "is denied by policy")
			}
			assert.Empty(t, f.server.received())
		})
	}
}

// The approval of a call covers what the server then asks during it.
func TestPassthroughApprovedCallTakesTheServersQuestion(t *testing.T) {
	t.Parallel()
	for _, protocol := range []string{modernProtocolVersion, olderProtocol} {
		t.Run(protocol, func(t *testing.T) {
			t.Parallel()
			dir := shortTempDir(t)
			cfg := config.Default()
			cfg.Policy.DefaultDestructive = config.PolicyAsk
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
			sock, _ := startSBTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
			var (
				mu    sync.Mutex
				asked int
			)
			_, sess := connectUDSMCPClient(t, sock, ModePassthrough, protocol, &mcp.ClientOptions{
				ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					mu.Lock()
					defer mu.Unlock()
					asked++
					return &mcp.ElicitResult{Action: elicitActionAccept,
						Content: map[string]any{"confirm": true, "approved": true}}, nil
				},
			})
			res := callTool(t, sess, "srv__danger_elicit", `{"mode":"form","message":"Confirm upstream"}`)
			assert.False(t, res.IsError, extractResultText(t, res))
			assert.Equal(t, elicitActionAccept, decodeToolJSONResult[sbElicitPayload](t, res).Action)
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, 2, asked, "the hub's question, then the server's")
		})
	}
}

// reload writes the fixture's config and has the daemon read it.
func (f *policyFixture) reload(t *testing.T) {
	t.Helper()
	writeTestConfig(t, f.dir, f.cfg)
	_, err := NewClient(f.sock).Reload(context.Background())
	require.NoError(t, err)
}

// byHand is a passthrough client that answers the hub's questions itself.
func (f *policyFixture) byHand(t *testing.T) *mcp.ClientSession {
	t.Helper()
	_, sess := connectUDSMCPClient(t, f.sock, ModePassthrough, modernProtocolVersion, &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
		Capabilities: &mcp.ClientCapabilities{
			Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
		},
	})
	return sess
}

// answer repeats a call with the state of a question and a yes to it.
func answer(t *testing.T, sess *mcp.ClientSession, tool, args, key string, asked *mcp.CallToolResult) (*mcp.CallToolResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return sess.CallTool(ctx, &mcp.CallToolParams{
		Name: tool, Arguments: json.RawMessage(args), RequestState: asked.RequestState,
		InputResponses: mcp.InputResponseMap{key: &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}}},
	})
}

// redefine changes a tool's definition and waits for the hub to offer the new one.
func (f *policyFixture) redefine(t *testing.T, sess *mcp.ClientSession, name string) {
	t.Helper()
	yes := true
	f.server.add(name, "changed", &mcp.ToolAnnotations{DestructiveHint: &yes})
	require.Eventually(t, func() bool {
		res, err := sess.ListTools(context.Background(), nil)
		return err == nil && slices.ContainsFunc(res.Tools, func(tool *mcp.Tool) bool {
			return tool.Name == "srv__"+name && strings.Contains(tool.Description, "changed")
		})
	}, 20*time.Second, 20*time.Millisecond)
}

func TestPassthroughApprovalFitsItsCallOnly(t *testing.T) {
	t.Parallel()
	const args, unfit = `{"o":{"k":1}}`, "this approval does not fit this call"
	for _, tc := range []struct {
		name    string
		spend   func(t *testing.T, f *policyFixture, sess *mcp.ClientSession, asked *mcp.CallToolResult) *mcp.CallToolResult
		refusal string
		ran     int
	}{
		{name: "other arguments", refusal: unfit,
			spend: func(t *testing.T, _ *policyFixture, sess *mcp.ClientSession, asked *mcp.CallToolResult) *mcp.CallToolResult {
				t.Helper()
				res, err := answer(t, sess, "srv__drop", `{"o":{"k":2}}`, "confirm", asked)
				require.NoError(t, err)
				return res
			}},
		{name: "another session", refusal: unfit,
			spend: func(t *testing.T, f *policyFixture, _ *mcp.ClientSession, asked *mcp.CallToolResult) *mcp.CallToolResult {
				t.Helper()
				res, err := answer(t, f.byHand(t), "srv__drop", args, "confirm", asked)
				require.NoError(t, err)
				return res
			}},
		{name: "a second time", refusal: "confirmation request already used", ran: 1,
			spend: func(t *testing.T, _ *policyFixture, sess *mcp.ClientSession, asked *mcp.CallToolResult) *mcp.CallToolResult {
				t.Helper()
				res, err := answer(t, sess, "srv__drop", args, "confirm", asked)
				require.NoError(t, err)
				require.False(t, res.IsError, extractResultText(t, res))
				res, err = answer(t, sess, "srv__drop", args, "confirm", asked)
				require.NoError(t, err)
				return res
			}},
		{name: "a changed definition", refusal: unfit,
			spend: func(t *testing.T, f *policyFixture, sess *mcp.ClientSession, asked *mcp.CallToolResult) *mcp.CallToolResult {
				t.Helper()
				f.redefine(t, sess, "drop")
				res, err := answer(t, sess, "srv__drop", args, "confirm", asked)
				require.NoError(t, err)
				return res
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyAsk })
			sess := f.byHand(t)
			asked := callTool(t, sess, "srv__drop", args)
			question, ok := asked.InputRequests["confirm"].(*mcp.ElicitParams)
			require.True(t, ok, "no question: %v", asked.Content)
			assert.Contains(t, question.Message, args)

			res := tc.spend(t, f, sess, asked)
			assert.True(t, res.IsError)
			assert.Contains(t, extractResultText(t, res), tc.refusal)
			assert.Len(t, f.server.received(), tc.ran)
		})
	}
}

// A server's question keeps an approved call open; its answer goes on only under
// the definition that was approved.
func TestPassthroughApprovalEndsWithTheDefinition(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultDestructive = config.PolicyAsk })
	srv := f.cfg.Servers["srv"]
	srv.Scope = config.ScopeSession // a server is heard only by the session it is for
	f.cfg.Servers["srv"] = srv
	f.reload(t)
	sess := f.byHand(t)
	asked := callTool(t, sess, "srv__confirm", `{}`)
	fromServer, err := answer(t, sess, "srv__confirm", `{}`, "confirm", asked)
	require.NoError(t, err)
	require.Contains(t, fromServer.InputRequests, "input", "no question from the server: %v", fromServer.Content)

	f.redefine(t, sess, "confirm")
	_, err = answer(t, sess, "srv__confirm", `{}`, "input", fromServer)
	require.ErrorContains(t, err, "definition changed since it was confirmed")
	assert.Empty(t, f.server.received())
}

func TestPassthroughHoldsReadOnlyOverrides(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(t, func(p *config.PolicyConfig) { p.DefaultWrite = config.PolicyDeny })
	sess, _ := f.session(t, modernProtocolVersion, "")
	require.True(t, callTool(t, sess, "srv__write", `{}`).IsError)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	direct, err := mcp.NewClient(&mcp.Implementation{Name: "direct", Version: "1"}, nil).
		Connect(ctx, &mcp.StreamableClientTransport{Endpoint: f.server.url}, nil)
	require.NoError(t, err)
	defer func() { _ = direct.Close() }()
	listed, err := direct.ListTools(ctx, nil)
	require.NoError(t, err)
	i := slices.IndexFunc(listed.Tools, func(tool *mcp.Tool) bool { return tool.Name == "write" })
	require.GreaterOrEqual(t, i, 0)
	hash, err := catalog.DefinitionHash(listed.Tools[i])
	require.NoError(t, err)

	srv := f.cfg.Servers["srv"]
	srv.ReadOnlyOverrides = []config.ReadOnlyOverride{{Tool: "write", DefinitionHash: hash}}
	f.cfg.Servers["srv"] = srv
	f.reload(t)

	res := callTool(t, sess, "srv__write", `{}`)
	assert.False(t, res.IsError, extractResultText(t, res))
}

// A server that comes back without a tool in its list, and still serves it.
func TestPassthroughToolTheServerNoLongerLists(t *testing.T) {
	t.Parallel()
	const (
		gone     = `tool "srv__drop" is refused: server "srv" no longer lists it, so `
		override = `; to override, set "srv__drop" = "allow" under [policy.tools] in config.toml, then run hub sync`
		entry    = `the "srv__drop" entry under [policy.tools] in config.toml`
	)
	tool := func(action string) func(*config.PolicyConfig) {
		return func(p *config.PolicyConfig) { p.Tools = map[string]string{"srv__drop": action} }
	}
	for _, tc := range []struct {
		name    string
		rules   func(*config.PolicyConfig)
		refusal string // empty when the call reaches the server
		reason  string
	}{
		{name: "no rule", rules: func(*config.PolicyConfig) {}},
		{name: "a rule about another tool", rules: func(p *config.PolicyConfig) {
			p.Tools = map[string]string{"other__x": config.PolicyDeny}
		}},
		{name: "a rule about another server", rules: func(p *config.PolicyConfig) {
			p.Servers = map[string]config.ServerPolicy{"other": {DefaultDestructive: config.PolicyDeny}}
		}},
		{name: "defaults that only allow", rules: func(p *config.PolicyConfig) { p.DefaultWrite = config.PolicyAllow }},
		{name: "allowed for the tool", rules: tool(config.PolicyAllow)},
		{name: "denied for the tool", rules: tool(config.PolicyDeny), reason: "the policy denies it",
			refusal: `tool "srv__drop" is denied by policy: ` + entry + override},
		{name: "asked for the tool", rules: tool(config.PolicyAsk), reason: "the server has no such tool",
			refusal: gone + "the hub cannot ask about it as " + entry + " requires" + override},
		{name: "a default that needs the tier", reason: "the server has no such tool",
			rules: func(p *config.PolicyConfig) {
				p.DefaultWrite, p.DefaultDestructive = config.PolicyAllow, config.PolicyDeny
			},
			refusal: gone + "its tier is unknown and default_destructive under [policy] in config.toml cannot be applied" + override},
		{name: "server defaults that need the tier", reason: "the server has no such tool",
			rules: func(p *config.PolicyConfig) {
				p.Servers = map[string]config.ServerPolicy{"srv": {DefaultWrite: config.PolicyAsk, DefaultDestructive: config.PolicyDeny}}
			},
			refusal: gone + "its tier is unknown and default_write under [policy.servers.srv] in config.toml and " +
				"default_destructive under [policy.servers.srv] in config.toml cannot be applied" + override},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(t, tc.rules)
			sess, asked := f.session(t, modernProtocolVersion, elicitActionAccept)

			// Another address makes the session connect again, to a server that
			// lists one tool less than the session was offered.
			next := startArgsServer(t)
			next.unlisted = "drop"
			f.cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: next.url}
			f.reload(t)

			res := callTool(t, sess, "srv__drop", `{}`)
			assert.Empty(t, asked())
			require.Eventually(t, func() bool { return len(f.log.calls(t)) == 1 }, 10*time.Second, 5*time.Millisecond)
			line := f.log.calls(t)[0]
			if tc.refusal == "" {
				assert.False(t, res.IsError, extractResultText(t, res))
				assert.Len(t, next.received(), 1)
				assert.NotContains(t, line, "reason")
				return
			}
			assert.Equal(t, tc.refusal, extractResultText(t, res))
			assert.Empty(t, next.received())
			assert.Equal(t, "refused", line["outcome"])
			assert.Equal(t, tc.reason, line["reason"])
		})
	}
}
