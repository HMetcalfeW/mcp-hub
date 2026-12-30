package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// callLines keeps the "tool call" lines of a logger.
type callLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *callLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// text is every line so far.
func (l *callLines) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// calls are the lines so far, without what differs from run to run.
func (l *callLines) calls(t *testing.T) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, raw := range bytes.Split(l.buf.Bytes(), []byte("\n")) {
		var line map[string]any
		if json.Unmarshal(raw, &line) != nil || line["msg"] != "tool call" {
			continue
		}
		for _, key := range []string{"time", "level", "msg", "duration_ms"} {
			delete(line, key)
		}
		out = append(out, line)
	}
	return out
}

func TestCallRecord(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	long := strings.Repeat("x", 500)
	for _, tc := range []struct {
		name string
		do   func(r *callRecord)
		want map[string]any
	}{
		{"nothing was recorded", func(*callRecord) {},
			map[string]any{"outcome": "failed", "reason": "the call did not finish"}},
		{"a long name", func(r *callRecord) { r.named(long, long); r.refuse("no") },
			map[string]any{"server": long[:128], "tool": long[:128], "outcome": "refused", "reason": "no"}},
		{"a name that is not one", func(r *callRecord) { r.named("s", "read token=abc"); r.refuse("no") },
			map[string]any{"server": "s", "tool": "(other)", "outcome": "refused", "reason": "no"}},
		{"allowed, with its setting", func(r *callRecord) {
			r.decided(guard.TierRead, guard.Decision{Action: guard.ActionAllow, Rule: "read"})
			r.result(&mcp.CallToolResult{}, false)
		}, map[string]any{"outcome": "ok", "tier": "read", "policy": "allow", "rule": "read"}},
		{"a refusal's words are the hub's", func(r *callRecord) {
			r.engineError(ctx, &core.Refusal{Kind: core.Denied, Reason: long, Tier: guard.TierWrite})
		}, map[string]any{"outcome": "refused", "reason": "the policy denies it", "tier": "write"}},
		{"what was recorded stands", func(r *callRecord) {
			r.refuse(reasonCannotAsk)
			r.engineError(ctx, &toolCallError{status: http.StatusForbidden, msg: long})
		}, map[string]any{"outcome": "refused", "reason": "this client cannot ask the person"}},
		{"sign in", func(r *callRecord) {
			r.engineError(ctx, &toolCallError{status: http.StatusUnauthorized, msg: long})
		}, map[string]any{"outcome": "sign_in_required", "cause": "sign_in"}},
		{"no connection", func(r *callRecord) {
			r.engineError(ctx, &core.Failure{Stage: core.StageConnect, Err: errors.New(long)})
		}, map[string]any{"outcome": "unavailable"}},
		{"not signed in", func(r *callRecord) {
			r.failed(ctx, auth.ErrAuthRequired, false)
		}, map[string]any{"outcome": "sign_in_required", "cause": "sign_in"}},
		{"a stdio server may have run it", func(r *callRecord) {
			r.stdio = true
			r.sending(ctx)
			r.failed(ctx, errors.New(long), false)
		}, map[string]any{"outcome": "failed", "sent": true}},
		{"but not a refused one", func(r *callRecord) {
			r.stdio = true
			r.sending(ctx)
			r.engineError(ctx, &core.Refusal{Kind: core.Hidden})
		}, map[string]any{"outcome": "refused", "reason": "the server's settings hide the tool"}},
		{"nor one whose list could not be read again as it was to go", func(r *callRecord) {
			r.stdio = true
			r.sending(ctx)
			r.engineError(ctx, &core.Failure{Stage: core.StageList, Err: errors.New(long)})
		}, map[string]any{"outcome": "unavailable"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out := &callLines{}
			d := &Daemon{logger: slog.New(slog.NewJSONHandler(out, nil))}
			_, r := newCallRecord(ctx, doorHTTP, "", nil)
			tc.do(r)
			d.logCall(r)

			want := map[string]any{"door": "http", "server": "", "tool": "", "sent": false,
				"args_bytes": 0.0, "result_bytes": 0.0}
			for k, v := range tc.want {
				want[k] = v
			}
			assert.Equal(t, []map[string]any{want}, out.calls(t))
		})
	}
}

func TestWhyNotApproved(t *testing.T) {
	t.Parallel()
	asking := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Meta: mcp.Meta{
		"io.modelcontextprotocol/clientCapabilities": map[string]any{"elicitation": map[string]any{}},
	}}}
	require.True(t, guard.SupportsFormElicitation(asking))
	answer := func(action string, confirm bool) mcp.InputResponseMap {
		return mcp.InputResponseMap{"confirm": &mcp.ElicitResult{Action: action, Content: map[string]any{"confirm": confirm}}}
	}
	assert.Equal(t, "this client cannot ask the person", whyNotApproved(&mcp.CallToolRequest{}, nil))
	assert.Equal(t, "the person declined", whyNotApproved(asking, answer("cancel", true)))
	assert.Equal(t, "the person declined", whyNotApproved(asking, answer("accept", false)))
	assert.Equal(t, "the approval was not accepted", whyNotApproved(asking, answer("accept", true)))
}

// A stdio server has no requests to trace, and a request that is refused as it
// arrives has a line too.
func TestCallLogStdioAndBadRequests(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultWrite = config.PolicyAsk
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
	out := &callLines{}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), CacheDir: filepath.Join(dir, "cache"),
		Version: "1.0.0", Logger: slog.New(slog.NewJSONHandler(out, nil)),
	})
	_, sess := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, nil)

	for _, call := range []struct {
		tool string
		args map[string]any
	}{
		{metaToolCallWrite, map[string]any{"id": "srv__unannotated_get"}},
		{metaToolCallRead, map[string]any{"id": "srv__x", "max_bytes": "100"}},
		{metaToolCallRead, map[string]any{}},
		{metaToolCallRead, map[string]any{"id": "srv__x", "offset": 1}},
		{metaToolCallRead, map[string]any{"id": "srv__x", "result_id": "y"}},
		{metaToolCallWrite, map[string]any{"id": 1}},
	} {
		_, err := sess.CallTool(context.Background(), &mcp.CallToolParams{Name: call.tool, Arguments: call.args})
		require.NoError(t, err)
	}
	require.Error(t, NewClient(sock).doJSON(context.Background(), http.MethodPost, "/v1/tools/call", "not a call", nil))

	lines := out.calls(t)
	require.Len(t, lines, 7)
	assert.Equal(t, "refused", lines[0]["outcome"])
	assert.Equal(t, "this client cannot ask the person", lines[0]["reason"])
	assert.Equal(t, false, lines[0]["sent"])
	for _, line := range lines[1:] {
		assert.Equal(t, "refused", line["outcome"])
		assert.Equal(t, "the request is not valid", line["reason"])
	}

	// The same tool, once the policy lets it through.
	allowed := config.Default()
	allowed.Servers = cfg.Servers
	writeTestConfig(t, dir, allowed)
	_, err := NewClient(sock).Reload(context.Background())
	require.NoError(t, err)
	_, err = sess.CallTool(context.Background(), &mcp.CallToolParams{Name: metaToolCallWrite,
		Arguments: map[string]any{"id": "srv__unannotated_get"}})
	require.NoError(t, err)
	last := out.calls(t)[7]
	assert.Equal(t, "ok", last["outcome"])
	assert.Equal(t, true, last["sent"])
}

// A continuation the hub does not know, and a server that left the config while
// a passthrough session was open.
func TestCallLogContinuationAndRemovedServer(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
	out := &callLines{}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), CacheDir: filepath.Join(dir, "cache"),
		Version: "1.0.0", Logger: slog.New(slog.NewJSONHandler(out, nil)),
	})
	manual := &mcp.ClientOptions{MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true}}
	_, meta := connectUDSMCPClient(t, sock, ModeMeta, modernProtocolVersion, manual)
	_, through := connectUDSMCPClient(t, sock, ModePassthrough, modernProtocolVersion, manual)

	call := func(sess *mcp.ClientSession, params *mcp.CallToolParams) map[string]any {
		_, _ = sess.CallTool(context.Background(), params)
		lines := out.calls(t)
		require.NotEmpty(t, lines)
		return lines[len(lines)-1]
	}
	for i, sess := range []*mcp.ClientSession{meta, through} {
		name, args := metaToolCallWrite, map[string]any{"id": "srv__unannotated_get"}
		if i == 1 {
			name, args = "srv__unannotated_get", nil
		}
		line := call(sess, &mcp.CallToolParams{Name: name, Arguments: args, RequestState: mrtrTokenPrefix + "made-up"})
		assert.Equal(t, "refused", line["outcome"], line["door"])
		assert.Equal(t, "the continuation is not valid", line["reason"], line["door"])
		assert.Equal(t, false, line["sent"], line["door"])
	}

	delete(cfg.Servers, "srv")
	writeTestConfig(t, dir, cfg)
	_, err := NewClient(sock).Reload(context.Background())
	require.NoError(t, err)
	line := call(through, &mcp.CallToolParams{Name: "srv__unannotated_get"})
	assert.Equal(t, "refused", line["outcome"])
	assert.Equal(t, "the server is no longer configured or trusted", line["reason"])
}

// A passthrough session whose server has to be connected again logs what the
// connection met.
func TestCallLogReconnect(t *testing.T) {
	t.Parallel()
	signedOut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(signedOut.Close)
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(broken.Close)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	fat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(make([]byte, pool.DefaultResponseBytes+1))
	}))
	t.Cleanup(fat.Close)
	for _, tc := range []struct {
		name, url string
		want      map[string]any
		said      string // how the sentence begins
	}{
		{"a 401", signedOut.URL, map[string]any{"outcome": "sign_in_required", "cause": "sign_in", "http_status": 401.0},
			`authentication required for server "srv"`},
		{"a refused connection", gone.URL, map[string]any{"outcome": "unavailable", "cause": "unreachable"},
			`failed to reconnect to server "srv": `},
		{"a 502", broken.URL, map[string]any{"outcome": "unavailable", "cause": "http", "http_status": 502.0},
			`failed to reconnect to server "srv": `},
		{"an answer over the limit", fat.URL, map[string]any{"outcome": "unavailable", "cause": "too_large"},
			`server "srv" sent an answer over the limit of 64 MiB, which was dropped`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			upstream := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
			upstream.AddTool(&mcp.Tool{Name: "read", InputSchema: map[string]any{"type": "object"}},
				func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				})
			ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil))
			t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })

			dir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
			out := &callLines{}
			sock, _, _ := startTestDaemon(t, Options{
				RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), CacheDir: filepath.Join(dir, "cache"),
				Version: "1.0.0", Logger: slog.New(slog.NewJSONHandler(out, nil)),
			})
			_, sess := connectUDSMCPClient(t, sock, ModePassthrough, modernProtocolVersion, nil)

			// The server moves, so the session connects again.
			cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: tc.url}
			writeTestConfig(t, dir, cfg)
			_, err := NewClient(sock).Reload(context.Background())
			require.NoError(t, err)
			for range 2 { // the second time in the pause after a failed connect, but for a 401
				res, err := sess.CallTool(context.Background(), &mcp.CallToolParams{Name: "srv__read"})
				require.NoError(t, err)
				assert.Regexp(t, "^"+regexp.QuoteMeta(tc.said), extractResultText(t, res))
				assert.NotContains(t, extractResultText(t, res), toolMayHaveRun)
			}

			want := map[string]any{"door": "passthrough", "server": "srv", "tool": "read", "sent": false}
			maps.Copy(want, tc.want)
			lines := out.calls(t)
			require.Len(t, lines, 2)
			for _, line := range lines {
				delete(line, "args_bytes")
				delete(line, "result_bytes")
				assert.Equal(t, want, line)
			}
		})
	}
}

// A call that is running when another request of its session is told the session
// is gone may have run: its line does not call the server unavailable, and its
// caller is not told to retry.
func TestASessionLostByAnotherCall(t *testing.T) {
	t.Parallel()
	for _, door := range []string{ModeMeta, ModePassthrough} {
		t.Run(door, func(t *testing.T) {
			t.Parallel()
			sessionLostByAnotherCall(t, door)
		})
	}
}

func sessionLostByAnotherCall(t *testing.T, door string) {
	t.Helper()
	started, finish := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	upstream := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil)
	for _, name := range []string{"slow", "read"} {
		upstream.AddTool(&mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				close(started) // only slow gets here
				<-finish
				return nil, errors.New("it broke")
			})
	}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, nil)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"name":"read"`)) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { release(); ts.CloseClientConnections(); ts.Close() })

	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	out := &callLines{}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), CacheDir: filepath.Join(dir, "cache"),
		Version: "1.0.0", Logger: slog.New(slog.NewJSONHandler(out, nil)),
	})
	_, sess := connectUDSMCPClient(t, sock, door, modernProtocolVersion, nil)
	call := func(id string) string {
		params := &mcp.CallToolParams{Name: id}
		if door == ModeMeta {
			params = &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": id}}
		}
		res, err := sess.CallTool(context.Background(), params)
		if err != nil {
			return err.Error()
		}
		return extractResultText(t, res)
	}

	slow := make(chan string, 1)
	go func() { slow <- call("srv__slow") }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the slow call did not reach the server")
	}
	assert.Contains(t, call("srv__read"), "; retry the call to reconnect")
	release() // the server answers the slow call, over a session now held to be lost
	select {
	case answer := <-slow:
		assert.Contains(t, answer, toolMayHaveRun)
		assert.NotContains(t, answer, "retry")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the slow call did not end")
	}

	said := map[any][]any{}
	for _, line := range out.calls(t) {
		said[line["tool"]] = []any{line["outcome"], line["sent"]}
	}
	assert.Equal(t, map[any][]any{"slow": {"failed", true}, "read": {"unavailable", false}}, said)
}
