// Package doors_test sends the same calls through the four ways into a server:
// hub.Call, and the daemon's meta tools, HTTP API and passthrough. It holds what
// each does today. Where one does another thing than hub.Call, the row says so,
// so that a change shows which differences it removes.
package doors_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const (
	doorHub         = "hub"
	doorMeta        = "meta"
	doorHTTP        = "http"
	doorPassthrough = "passthrough"
)

var doors = []string{doorHub, doorMeta, doorHTTP, doorPassthrough}

// secret is an argument value and a result that must reach no log line.
const secret = "s3cret-value"

// row is one call and what each door makes of it, written as
// "sent class policy": how often the server received tools/call, what the caller
// sees, and the tier and answer of the policy ("-" when it was not asked).
type row struct {
	name  string
	tool  string // default "read"; "veiled" is hidden by the server's settings
	args  string // default {"n":1}
	fault fault
	// policy is what the server's side of the world is like, beyond fault.
	server    string        // "", "dns", "refused", "certificate", "hidden"
	change    bool          // the tool turns destructive after the door has seen it
	silent    bool          // the server sends no notice of a change
	old       bool          // by the next call the door's list is older than it goes by
	wrongTier bool          // the caller says write for a read
	cancel    bool          // the caller gives up once the server has the call
	patience  time.Duration // the caller gives up this long after the server has the call
	twice     bool          // two callers at once, one slot
	answer    string        // what the person says when asked: "accept" or "decline"
	legacy    bool          // a server of an older protocol, with a session of its own
	scoped    bool          // the server has a session for each caller
	badLevel  bool          // the MCP request names a log level that is none

	// line is the daemon's log line: outcome, cause, status, and "sent" if the
	// server may have run the call. passLine is passthrough's where it differs.
	line, passLine string
	httpLine       string // where the HTTP API's differs
	reason         string // the last line's, at the meta door
	passReason     string // the last line's, at passthrough

	want    map[string]string
	differs map[string]string // door to why it is not what hub.Call does
}

// all is the same expectation at every door.
func all(want string) map[string]string {
	return map[string]string{doorHub: want, doorMeta: want, doorHTTP: want, doorPassthrough: want}
}

// passing changes what passthrough is expected to do.
func passing(want map[string]string, other string) map[string]string {
	want[doorPassthrough] = other
	return want
}

const (
	noListing = "a server that did not connect gives the session no tools"
	noLimit   = "the daemon gives a call no time limit of its own"
	noResend  = "hub.Call sends again when the server lost the session"
	noAsking  = "the HTTP API cannot ask a person"
	noMeta    = "hub.Call and the HTTP API take no _meta"
)

var rows = []row{
	{name: "an ordinary read", line: "ok sent",
		want: all("1 ok read:allow")},
	{name: "a write that needs approval", line: "refused", tool: "write",
		passReason: "this client cannot ask the person",
		want:       all("0 needs_approval write:ask")},
	{name: "a write the person approves", line: "ok sent", httpLine: "refused", tool: "write",
		answer: "accept",
		want: map[string]string{doorHub: "1 ok write:ask", doorMeta: "1 ok write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "1 ok write:ask"},
		differs: map[string]string{doorHTTP: noAsking}},
	{name: "a write the person declines", line: "refused", tool: "write",
		answer: "decline", reason: "the person declined", passReason: "the person declined",
		want: all("0 needs_approval write:ask")},
	{name: "a hidden tool", line: "refused", tool: "veiled", reason: "the server's settings hide the tool",
		want:    passing(all("0 hidden -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: "a hidden tool is not in the session at all"}},
	{name: "a session-scoped server of an older protocol", line: "ok sent", legacy: true,
		want: all("1 ok read:allow")},
	{name: "refused by policy", line: "refused", tool: "banned",
		want: all("0 refused read:deny")},
	{name: "the caller names the wrong tier", line: "refused", passLine: "ok sent", wrongTier: true,
		// hub.Call and passthrough take no tier.
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "0 wrong_tier read:deny",
			doorHTTP: "0 wrong_tier read:deny", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "hub.Call takes no tier", doorHTTP: "hub.Call takes no tier"}},
	{name: "an unknown tool", line: "refused", tool: "nothing",
		want: all("0 unknown -")},
	{name: "a hidden server", line: "refused", server: "hidden",
		want: all("0 unknown -")},
	{name: "arguments the server rejects", line: "failed sent", tool: "read", fault: fault{invalid: true},
		reason: "the server refused the arguments",
		want: map[string]string{doorHub: "1 invalid_args read:allow", doorMeta: "1 invalid_args read:allow",
			doorHTTP: "1 invalid_args read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
		differs: map[string]string{doorPassthrough: "the server's error reaches the client as it is"}},
	{name: "arguments the schema does not list", line: "ok sent", args: `{"n":1,"extra":"` + secret + `"}`,
		want:    passing(all("1 ok+note read:allow"), "1 ok read:allow"),
		differs: map[string]string{doorPassthrough: "passthrough says nothing about unlisted arguments"}},
	{name: "a definition that changed", line: "refused", change: true,
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 wrong_tier destructive:deny",
			doorHTTP: "0 needs_approval destructive:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_read is no longer the tool's tier"}},
	// A list that is not old yet is gone by, whatever the server has done since.
	{name: "a definition that changed without a notice, called at once", line: "ok sent", change: true, silent: true,
		want: all("1 ok read:allow")},
	{name: "a definition that changed without a notice, the list old", line: "refused", change: true, silent: true, old: true,
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 wrong_tier destructive:deny",
			doorHTTP: "0 failed destructive:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_read is no longer the tool's tier",
			doorHTTP: "it decides from the catalogue, and reads the old list only as it is about to send"}},
	{name: "signed out (401)", line: "sign_in_required sign_in 401", fault: fault{status: http.StatusUnauthorized},
		want: all("1 sign_in read:allow")},
	{name: "403", line: "failed forbidden 403", fault: fault{status: http.StatusForbidden},
		want: all("1 forbidden read:allow")},
	{name: "403 insufficient_scope", line: "sign_in_required sign_in 403", fault: fault{status: http.StatusForbidden, scope: true},
		want: all("1 sign_in read:allow")},
	{name: "429 with Retry-After", line: "failed http 429 sent", fault: fault{status: http.StatusTooManyRequests},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: "a protocol error, not a tool error"}},
	{name: "502", line: "failed http 502 sent", fault: fault{status: http.StatusBadGateway},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: "a protocol error, not a tool error"}},
	{name: "a name that does not resolve", line: "unavailable dns", passLine: "refused", server: "dns",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a refused connection", line: "unavailable unreachable", passLine: "refused", server: "refused",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a certificate that is not trusted", line: "unavailable tls", passLine: "refused", server: "certificate",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a session lost", line: "failed http 404", fault: fault{status: http.StatusNotFound, once: true},
		want: map[string]string{doorHub: "2 ok read:allow", doorMeta: "1 session_lost read:allow",
			doorHTTP: "1 session_lost read:allow", doorPassthrough: "1 session_lost read:allow"},
		differs: map[string]string{doorMeta: noResend, doorHTTP: noResend, doorPassthrough: noResend}},
	{name: "an answer that never comes", line: "cancelled sent", fault: fault{hang: true}, patience: 2 * time.Second,
		want: map[string]string{doorHub: "1 timeout read:allow", doorMeta: "1 caller_gave_up read:allow",
			doorHTTP: "1 caller_gave_up read:allow", doorPassthrough: "1 caller_gave_up read:allow"},
		differs: map[string]string{doorMeta: noLimit, doorHTTP: noLimit, doorPassthrough: noLimit}},
	{name: "a cancelled caller", line: "cancelled sent", fault: fault{hang: true}, cancel: true,
		want: all("1 caller_gave_up read:allow")},
	{name: "the server's own tool error", line: "tool_error sent", fault: fault{toolError: true},
		want: all("1 tool_error read:allow")},
	{name: "a large answer", line: "ok sent", fault: fault{size: 200 << 10},
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "1 ok+cut read:allow",
			doorHTTP: "1 ok+cut read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "the daemon cuts and pages", doorHTTP: "the daemon cuts and pages"}},
	{name: "an answer over 8 MiB", line: "ok sent", fault: fault{size: 9 << 20},
		want: map[string]string{doorHub: "1 too_large read:allow", doorMeta: "1 ok+cut read:allow",
			doorHTTP: "1 ok+cut read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "the daemon reads up to 64 MiB", doorHTTP: "the daemon reads up to 64 MiB",
			doorPassthrough: "passthrough passes on up to 64 MiB"}},
	{name: "an answer over 64 MiB", line: "failed too_large sent", fault: fault{size: 65 << 20},
		want: all("1 too_large read:allow")},
	{name: "a server that asks with a bad URL", line: "failed sent", tool: "badurl", scoped: true,
		want: map[string]string{doorHub: "1 failed read:allow", doorMeta: "1 protocol:failed read:allow",
			doorHTTP: "1 invalid_args read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
		differs: map[string]string{doorMeta: "a protocol error, not a tool error",
			doorHTTP: "the error is passed on as invalid params", doorPassthrough: "a protocol error, not a tool error"}},
	{name: "a log level that is not one", line: "refused", httpLine: "ok sent", badLevel: true,
		reason: "the request is not valid", passReason: "the request is not valid",
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "0 protocol:failed -",
			doorHTTP: "1 ok read:allow", doorPassthrough: "0 protocol:invalid_args -"},
		differs: map[string]string{doorMeta: noMeta, doorPassthrough: noMeta}},
	{name: "two callers at once, one slot", line: "ok sent", twice: true,
		want: all("2 ok read:allow")},
}

func TestDoors(t *testing.T) {
	marked := 0
	for _, r := range rows {
		for _, door := range doors {
			core := func(d string) string { return r.want[d] }
			_, isMarked := r.differs[door]
			require.Equal(t, core(door) != core(doorHub), isMarked,
				"%s, %s: a row marks exactly the doors that differ from hub.Call", r.name, door)
			if isMarked {
				marked++
			}
		}
	}
	t.Logf("%d rows, %d marked differences", len(rows), marked)

	for _, r := range rows {
		for _, door := range doors {
			t.Run(r.name+"/"+door, func(t *testing.T) {
				t.Parallel()
				assert.Equal(t, r.want[door], run(t, r, door))
			})
		}
	}
}

// run makes the row's call through door and says what happened.
func run(t *testing.T, r row, door string) string {
	t.Helper()
	srv := startServer(t, r.legacy, r.scoped, r.silent)
	url := srv.url
	switch r.server {
	case "dns":
		url = "https://no-such-host.invalid/mcp"
	case "refused":
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		url = "http://" + l.Addr().String() + "/mcp"
		require.NoError(t, l.Close())
	case "certificate":
		ts := httptest.NewUnstartedServer(http.NotFoundHandler())
		ts.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
		ts.StartTLS()
		t.Cleanup(ts.Close)
		url = ts.URL
	}
	name := "s"
	if r.tool == "" {
		r.tool = "read"
	}
	if r.args == "" {
		r.args = `{"n":1}`
	}
	id := name + "__" + r.tool

	var c caller
	if door == doorHub {
		c = hubCaller(t, url, r)
	} else {
		c = daemonCaller(t, door, url, r)
	}

	if r.change {
		first := c.call(t.Context(), id, r.args, r.wrongTier)
		require.Equal(t, "ok", first)
		srv.destroy()
		switch {
		case !r.silent:
			c.awaitChange(t, id)
		case r.old:
			c.age()
		}
		c.forget()
		srv.sent.Store(0)
	}
	srv.fault.Store(&r.fault)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if r.cancel || r.patience > 0 {
		patience := r.patience
		if door == doorHub {
			patience *= 5 // the hub's own limit is to end the call first
		}
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		// Counted from when the server has the call, however long that took.
		go func() {
			select {
			case <-srv.received:
			case <-ctx.Done():
				return
			}
			select {
			case <-time.After(patience):
				cancel()
			case <-ctx.Done():
			}
		}()
	}

	var saw string
	if r.twice {
		srv.hold.Store(true)
		results := make(chan string, 2)
		for range 2 {
			go func() { results <- c.call(ctx, id, r.args, r.wrongTier) }()
		}
		first, second := <-results, <-results
		require.Equal(t, first, second)
		assert.Equal(t, int32(1), srv.most.Load(), "calls at the server at once")
		saw = first
	} else {
		saw = c.call(ctx, id, r.args, r.wrongTier)
	}
	policy := c.asked(t)
	if d, ok := c.(*daemonDoor); ok {
		line := r.line
		if door == doorPassthrough && r.passLine != "" {
			line = r.passLine
		}
		if door == doorHTTP && r.httpLine != "" {
			line = r.httpLine
		}
		assert.Equal(t, line, d.line(), "the log line")
		if door == doorMeta && r.reason != "" {
			assert.Equal(t, r.reason, d.last()["reason"])
		}
		if door == doorPassthrough && r.passReason != "" {
			assert.Equal(t, r.passReason, d.last()["reason"])
		}
	}
	got := fmt.Sprintf("%d %s %s", srv.sent.Load(), saw, policy)
	if r.tool == "veiled" {
		// The read makes sure the list has been read from the server.
		require.Equal(t, "ok", c.call(ctx, name+"__read", r.args, false))
		listed := c.lists(t)
		assert.Contains(t, listed, "read")
		assert.NotContains(t, listed, "veiled")
	}
	return got
}

// A question the server asks during a call leaves a line, and so does the
// answer that goes back; the server has had the call both times.
func TestDoorsQuestionMidCall(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, last string
		fault      fault
	}{
		{name: "answered", last: "ok sent"},
		{name: "the server fails afterwards", last: "failed sent", fault: fault{invalid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := startServer(t, true, false, false)
			srv.fault.Store(&tc.fault)
			d := daemonCaller(t, doorMeta, srv.url, row{legacy: true, answer: "accept"}).(*daemonDoor)
			_, err := d.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "call_read",
				Arguments: map[string]any{"id": "s__ask"}})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return len(d.log.calls()) == 2 }, 10*time.Second, 5*time.Millisecond)
			first := d.log.calls()[0]
			assert.Equal(t, "asked sent", summary(first))
			assert.Equal(t, "the server asks a question", first["reason"])
			assert.Equal(t, tc.last, d.line())
		})
	}
}

// caller is one door.
type caller interface {
	call(ctx context.Context, id, args string, wrongTier bool) (saw string)
	// asked is the tier and answer of the policy for the last call.
	asked(t *testing.T) string
	awaitChange(t *testing.T, id string)
	// age makes the door's lists older than it goes by.
	age()
	forget()
	// lists is every tool the door names to its caller.
	lists(t *testing.T) string
}

// class names what a sentence of the hub or the daemon says.
func class(text string) string {
	low := strings.ToLower(text)
	for _, c := range []struct{ has, class string }{
		{"is classified as", "wrong_tier"},
		{"is hidden", "hidden"},
		{"confirmation", "needs_approval"},
		{"denied by policy", "refused"},
		{"invalid params", "invalid_args"},
		{"insufficient_scope", "sign_in"},
		{"authentication required", "sign_in"},
		{"forbidden", "forbidden"},
		{"refused the call", "forbidden"},
		{"over the limit", "too_large"},
		{"session", "session_lost"},
		{"failed to connect", "unreachable"},
		{"not found", "unknown"},
		{"unknown tool", "unknown"},
		{"not available", "unknown"},
	} {
		if strings.Contains(low, c.has) {
			return c.class
		}
	}
	return "failed"
}

type hubDoor struct {
	h  *hub.Hub
	mu sync.Mutex
	// answers holds what the policy was asked, in order.
	answers []string
	approve bool // the person agrees when asked
}

func hubCaller(t *testing.T, url string, r row) caller {
	t.Helper()
	d := &hubDoor{approve: r.answer == "accept"}
	limits := hub.Limits{Inflight: 1}
	if r.old {
		limits.Fresh = time.Nanosecond // the hub takes no clock, so every list is old
	}
	if r.patience > 0 {
		limits.Call = 3 * time.Second // long enough for a busy machine to send the call
	}
	h, err := hub.New(hub.Options{Name: "doors", Version: "1", Limits: limits,
		Policy: func(_ context.Context, c hub.PolicyCall) hub.Verdict {
			v, word := hub.Verdict{Action: hub.Ask}, "ask"
			switch {
			case strings.HasSuffix(c.Tool.ID, "__banned"):
				v, word = hub.Verdict{Action: hub.Refuse, Reason: "denied by policy"}, "deny"
			case c.Tool.Tier == hub.TierRead:
				v, word = hub.Verdict{Action: hub.Allow}, "allow"
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			d.answers = append(d.answers, string(c.Tool.Tier)+":"+word)
			return v
		}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close(context.Background()) })
	if r.server != "hidden" {
		require.NoError(t, h.SetServers([]hub.Server{{Name: "s", URL: url, TrustAnnotations: true,
			HideTools: []string{"veiled"}}}))
	}
	d.h = h
	return d
}

func (d *hubDoor) call(ctx context.Context, id, args string, _ bool) string {
	req := hub.CallRequest{ID: id, Args: json.RawMessage(args)}
	res, err := d.h.Call(ctx, req)
	if approval := (*hub.ApprovalError)(nil); d.approve && errors.As(err, &approval) {
		req.Approval = approval.State
		res, err = d.h.Call(ctx, req)
	}
	if err == nil {
		saw := said(res.Result)
		if len(res.Unlisted) > 0 {
			saw += "+note"
		}
		return saw
	}
	var (
		refused *hub.RefusedError
		ask     *hub.ApprovalError
		callErr *hub.CallError
		server  *hub.ServerError
	)
	sent := errors.As(err, &callErr) && callErr.Sent
	switch {
	case errors.As(err, &ask):
		return "needs_approval"
	case errors.As(err, &refused):
		return "refused"
	case errors.Is(err, hub.ErrHiddenTool):
		return "hidden"
	case errors.Is(err, hub.ErrUnknownTool):
		return "unknown"
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return "timeout"
	case ctx.Err() != nil:
		return "caller_gave_up"
	case errors.Is(err, hub.ErrSignInRequired):
		return "sign_in"
	case errors.Is(err, hub.ErrTooLarge):
		return "too_large"
	case errors.Is(err, hub.ErrInvalidArgs):
		return "invalid_args"
	case errors.As(err, &server) && server.Cause == hub.CauseForbidden:
		return "forbidden"
	case !sent && errors.Is(err, hub.ErrUnavailable):
		return "unreachable"
	default:
		return "failed"
	}
}

func (d *hubDoor) asked(*testing.T) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.answers) == 0 {
		return "-"
	}
	return d.answers[len(d.answers)-1]
}

func (d *hubDoor) lists(t *testing.T) string {
	t.Helper()
	listed, err := d.h.List(t.Context(), hub.ListRequest{})
	require.NoError(t, err)
	raw, err := json.Marshal(listed)
	require.NoError(t, err)
	return string(raw)
}

func (d *hubDoor) forget() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.answers = nil
}

// age waits for the clock to move, which makes a list a nanosecond old.
func (d *hubDoor) age() {
	for start := time.Now().Round(0); !time.Now().Round(0).After(start.Add(time.Nanosecond)); {
		runtime.Gosched()
	}
}

func (d *hubDoor) awaitChange(t *testing.T, id string) {
	t.Helper()
	require.Eventually(t, func() bool {
		tool, err := d.h.Tool(t.Context(), id)
		return err == nil && tool.Tier == hub.TierDestructive
	}, 10*time.Second, 10*time.Millisecond)
}

// said is the class of an answer that came as a result.
func said(res *mcp.CallToolResult) string {
	var all strings.Builder
	for _, c := range res.Content {
		all.WriteString(textOf(c))
	}
	text := all.String()
	if !res.IsError {
		if len(text) > 100 && len(text) < 100<<10 {
			return "ok+cut"
		}
		return "ok"
	}
	if strings.Contains(text, "boom") {
		return "tool_error"
	}
	return class(text)
}

type daemonDoor struct {
	door    string
	client  *daemon.Client
	session *mcp.ClientSession
	log     *lines
	meta    mcp.Meta // of every MCP call
	seen    int      // lines before the last call
	mu      sync.Mutex
	calls   int
	later   atomic.Int64 // how far the daemon's clock is ahead
	perCall int          // lines a call leaves: two where the client is asked and answers
}

func daemonCaller(t *testing.T, door, url string, r row) caller {
	t.Helper()
	dir := testutil.ShortTempDir(t, "doors-*")
	cfg := config.Default()
	cfg.Policy.DefaultWrite, cfg.Policy.DefaultDestructive = "ask", "ask"
	cfg.Policy.Tools = map[string]string{"s__banned": "deny"}
	server := config.ServerConfig{Transport: config.TransportHTTP, URL: url, MaxInflight: 1,
		HideTools: []string{"veiled"}}
	if r.legacy || r.scoped {
		server.Scope = config.ScopeSession
	}
	if r.server == "hidden" {
		server.Profiles = []string{"another"}
	}
	cfg.Servers["s"] = server
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, config.Save(path, cfg))

	d := &daemonDoor{door: door, log: &lines{}, perCall: 1}
	if r.badLevel {
		d.meta = mcp.Meta{"io.modelcontextprotocol/logLevel": "loud"}
	}
	dm, err := daemon.New(daemon.Options{
		Version: "1", RuntimeDir: dir, ConfigPath: path,
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
		TrustPath: config.TrustedPath(dir),
		Logger:    slog.New(slog.NewJSONHandler(d.log, nil)),
		PoolOpts:  pool.Options{Now: func() time.Time { return time.Now().Add(time.Duration(d.later.Load())) }},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- dm.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Error("the daemon did not stop")
		}
	})
	select {
	case <-dm.Ready():
	case err := <-done:
		t.Fatalf("the daemon ended: %v", err)
	}
	d.client = daemon.NewClient(config.SocketPath(dir))
	if door != doorHTTP {
		conn, err := daemon.DialMCP(t.Context(), daemon.DialMCPOptions{SocketPath: config.SocketPath(dir), Mode: door})
		require.NoError(t, err)
		var opts *mcp.ClientOptions
		if r.answer != "" {
			opts = &mcp.ClientOptions{ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				return &mcp.ElicitResult{Action: r.answer, Content: map[string]any{"confirm": r.answer == "accept"}}, nil
			}}
			if door == doorMeta || door == doorPassthrough {
				d.perCall = 2
			}
		}
		client := mcp.NewClient(&mcp.Implementation{Name: "doors", Version: "1"}, opts)
		d.session, err = client.Connect(t.Context(), &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = d.session.Close() })
	}
	return d
}

func (d *daemonDoor) call(ctx context.Context, id, args string, wrongTier bool) string {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	gaveUp := func(err error) string {
		if ctx.Err() != nil {
			return "caller_gave_up"
		}
		return class(err.Error())
	}
	switch d.door {
	case doorHTTP:
		req := daemon.ToolCallRequest{ID: id, Args: json.RawMessage(args)}
		if wrongTier {
			req.Tier = "write"
		}
		res, err := d.client.CallTool(ctx, req)
		if err != nil {
			return gaveUp(err)
		}
		content, _ := json.Marshal(res.Content)
		saw := "ok"
		switch {
		case res.IsError && bytes.Contains(content, []byte("boom")):
			return "tool_error"
		case res.IsError:
			return class(string(content))
		case res.ResultID != "":
			saw += "+cut"
		}
		if res.ArgumentNote != "" {
			saw += "+note"
		}
		return saw
	case doorMeta:
		verb := "call_read"
		if wrongTier {
			verb = "call_write"
		}
		if strings.HasSuffix(id, "__write") {
			verb = "call_write"
		}
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: verb, Meta: d.meta,
			Arguments: map[string]any{"id": id, "args": json.RawMessage(args)}})
		if err != nil && ctx.Err() != nil {
			return "caller_gave_up"
		}
		if err != nil {
			return "protocol:" + class(err.Error())
		}
		saw := said(res)
		if strings.HasPrefix(saw, "ok") && len(res.Content) > 1 && strings.Contains(textOf(res.Content[len(res.Content)-1]), "extra") {
			saw = "ok+note"
		}
		return saw
	default:
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: id, Meta: d.meta, Arguments: json.RawMessage(args)})
		switch {
		case err != nil && ctx.Err() != nil:
			return "caller_gave_up"
		case isInvalidParams(err) && !strings.Contains(err.Error(), "unknown tool"):
			return "protocol:invalid_args"
		case err != nil && class(err.Error()) == "unknown":
			return "unknown"
		case err != nil:
			return "protocol:" + class(err.Error())
		}
		return said(res)
	}
}

func isInvalidParams(err error) bool {
	var rpc *jsonrpc.Error
	return errors.As(err, &rpc) && rpc.Code == jsonrpc.CodeInvalidParams
}

func textOf(c mcp.Content) string {
	if t, ok := c.(*mcp.TextContent); ok {
		return t.Text
	}
	return ""
}

func (d *daemonDoor) lists(t *testing.T) string {
	t.Helper()
	var listed []any
	if d.door == doorHTTP {
		found, err := d.client.DiscoverTools(t.Context(), daemon.DiscoverRequest{Query: "answers"})
		require.NoError(t, err)
		listed = append(listed, found)
	} else {
		tools, err := d.session.ListTools(t.Context(), nil)
		require.NoError(t, err)
		listed = append(listed, tools)
	}
	if d.door == doorMeta {
		found, err := d.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "discover_tools",
			Arguments: map[string]any{"query": "answers"}})
		require.NoError(t, err)
		listed = append(listed, found)
	}
	raw, err := json.Marshal(listed)
	require.NoError(t, err)
	return string(raw)
}

func (d *daemonDoor) age() { d.later.Add(int64(pool.DefaultFresh + time.Minute)) }

func (d *daemonDoor) forget() {
	d.seen = len(d.log.calls())
	d.calls = 0
}

func (d *daemonDoor) last() map[string]any {
	calls := d.log.calls()
	return calls[len(calls)-1]
}

// line sums up the last log line.
func (d *daemonDoor) line() string {
	return summary(d.last())
}

func summary(last map[string]any) string {
	words := []string{fmt.Sprint(last["outcome"])}
	for _, key := range []string{"cause", "http_status"} {
		if last[key] != nil {
			words = append(words, fmt.Sprint(last[key]))
		}
	}
	if last["sent"] == true {
		words = append(words, "sent")
	}
	return strings.Join(words, " ")
}

// asked reads the call's log line, which there is exactly one of for each call.
func (d *daemonDoor) asked(t *testing.T) string {
	t.Helper()
	want := d.calls * d.perCall
	require.Eventually(t, func() bool { return len(d.log.calls())-d.seen >= want }, 10*time.Second, 5*time.Millisecond)
	got := d.log.calls()[d.seen:]
	require.Len(t, got, want, "one line for each call")
	if d.perCall == 2 {
		assert.Equal(t, "asked", got[0]["outcome"])
		assert.Equal(t, "the policy asks for approval", got[0]["reason"])
	}
	for _, line := range got {
		raw, err := json.Marshal(line)
		require.NoError(t, err)
		assert.NotContains(t, string(raw), secret)
		assert.NotContains(t, string(raw), "127.0.0.1")
		for _, key := range []string{"door", "server", "tool", "outcome", "sent", "duration_ms", "args_bytes", "result_bytes"} {
			assert.Contains(t, line, key)
		}
		assert.Equal(t, d.door, line["door"])
		if line["outcome"] == "refused" {
			assert.NotEmpty(t, line["reason"], "why it was refused")
			if line["policy"] != nil {
				assert.NotEmpty(t, line["rule"], "what refused it")
			}
		}
	}
	last := got[len(got)-1]
	if last["policy"] == nil {
		return "-"
	}
	return fmt.Sprintf("%v:%v", last["tier"], last["policy"])
}

// awaitChange waits until the door goes by the new definition. The server's
// notice takes a moment to reach the daemon. A passthrough session holds its own
// list, which can be behind the one discovery answers from.
func (d *daemonDoor) awaitChange(t *testing.T, id string) {
	t.Helper()
	require.Eventually(t, func() bool {
		if d.door == doorPassthrough {
			listed, err := d.session.ListTools(t.Context(), nil)
			return err == nil && slices.ContainsFunc(listed.Tools, func(tool *mcp.Tool) bool {
				return tool.Name == id && tool.Annotations != nil &&
					tool.Annotations.DestructiveHint != nil && *tool.Annotations.DestructiveHint
			})
		}
		found, err := d.client.DiscoverTools(t.Context(), daemon.DiscoverRequest{IDs: []string{id}})
		return err == nil && len(found.Tools) == 1 && string(found.Tools[0].Tier) == string(hub.TierDestructive)
	}, 10*time.Second, 10*time.Millisecond)
}

// lines keeps what the daemon logs.
type lines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lines) calls() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, raw := range bytes.Split(l.buf.Bytes(), []byte("\n")) {
		var line map[string]any
		if json.Unmarshal(raw, &line) == nil && line["msg"] == "tool call" {
			out = append(out, line)
		}
	}
	return out
}

// fault is what a tools/call meets.
type fault struct {
	status    int
	scope     bool // the 403 is for insufficient_scope
	once      bool // only the first call meets the status
	hang      bool
	invalid   bool // JSON-RPC invalid params
	toolError bool
	size      int // of the answer
}

// server is a real MCP server over HTTP with the tools read, write and banned.
type server struct {
	url      string
	older    bool // answers no server/discover, as before protocol 2026-07-28
	mcp      *mcp.Server
	fault    atomic.Pointer[fault]
	sent     atomic.Int32
	received chan struct{}
	// hold keeps a call for a moment, or until another arrives beside it.
	hold          atomic.Bool
	inside, most  atomic.Int32
	another, done chan struct{}
}

func (s *server) add(name string, annotations *mcp.ToolAnnotations) {
	s.mcp.AddTool(&mcp.Tool{Name: name, Description: "answers", Annotations: annotations,
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			f := s.fault.Load()
			switch {
			case f != nil && f.invalid:
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "n is odd"}
			case f != nil && f.toolError:
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "boom"}}}, nil
			case f != nil && f.size > 0:
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", f.size)}}}, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
}

// destroy makes read a destructive tool, and says so to whoever listens.
func (s *server) destroy() {
	yes := true
	s.add("read", &mcp.ToolAnnotations{DestructiveHint: &yes})
}

// startServer starts it; a stateless one speaks protocol 2026-07-28.
func startServer(t *testing.T, older, stateless, silent bool) *server {
	t.Helper()
	var opts *mcp.ServerOptions
	if silent {
		opts = &mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}}
	}
	s := &server{older: older, mcp: mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, opts),
		received: make(chan struct{}, 8), another: make(chan struct{}, 8), done: make(chan struct{})}
	// ask puts a question to its caller before it answers.
	s.mcp.AddTool(&mcp.Tool{Name: "ask", Description: "asks", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if _, err := req.Session.Elicit(ctx, &mcp.ElicitParams{Message: "go on?"}); err != nil {
				return nil, err
			}
			if f := s.fault.Load(); f != nil && f.invalid {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "n is odd"}
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
	// badurl answers with a question that points nowhere.
	s.mcp.AddTool(&mcp.Tool{Name: "badurl", Description: "asks badly", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{
				"q": &mcp.ElicitParams{Mode: "url", Message: "go on?", URL: "nowhere", ElicitationID: "1"},
			}}, nil
		})
	for _, name := range []string{"read", "banned", "veiled"} {
		s.add(name, &mcp.ToolAnnotations{ReadOnlyHint: true})
	}
	no := false
	s.add("write", &mcp.ToolAnnotations{DestructiveHint: &no})
	inner := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp },
		&mcp.StreamableHTTPOptions{Stateless: stateless})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		if r.Method == http.MethodPost {
			body, _ = io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		if s.older && bytes.Contains(body, []byte(`"method":"server/discover"`)) {
			var rpc struct{ ID json.RawMessage }
			_ = json.Unmarshal(body, &rpc)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"no such method"}}`, rpc.ID)
			return
		}
		if !bytes.Contains(body, []byte(`"method":"tools/call"`)) {
			inner.ServeHTTP(w, r)
			return
		}
		n := s.sent.Add(1)
		s.received <- struct{}{}
		if now := s.inside.Add(1); now > s.most.Load() {
			s.most.Store(now)
		}
		if s.hold.Load() {
			if s.inside.Load() > 1 {
				s.another <- struct{}{}
			}
			select {
			case <-s.another:
			case <-time.After(300 * time.Millisecond):
			}
		}
		// Before the answer is written: the next call may arrive as soon as the
		// caller has it, before this handler returns.
		s.inside.Add(-1)
		f := s.fault.Load()
		switch {
		case f != nil && f.hang:
			select {
			case <-r.Context().Done():
			case <-s.done:
			}
		case f != nil && f.status != 0 && (!f.once || n == 1):
			if f.scope {
				w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope"`)
			}
			if f.status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "1")
			}
			w.WriteHeader(f.status)
		default:
			inner.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(func() {
		close(s.done)
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}
