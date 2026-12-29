// Package doors_test sends the same calls through the four ways into a server:
// hub.Call, and the daemon's meta tools, HTTP API and passthrough. It holds what
// each does today. Where one does another thing than hub.Call, the row says so,
// and which is right, so that a change shows which differences it removes.
//
// To add a case, add one entry to rows, in rows_test.go.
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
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

func TestDoors(t *testing.T) {
	marked := 0
	for _, r := range rows {
		for _, door := range doors {
			core := func(d string) string { return r.want[d] + " " + r.gets[d] }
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
				// A queued row looks for its call among all goroutines, so it runs alone.
				if r.when != "queued" {
					t.Parallel()
				}
				assert.Equal(t, r.want[door], run(t, r, door))
			})
		}
	}
}

// hung is set once a row has waited in vain, for a slot that never came free or
// for a call in the goroutine stacks, so that the other rows do not wait as well.
var hung atomic.Bool

// run makes the row's call through door and says what happened.
func run(t *testing.T, r row, door string) string {
	t.Helper()
	srv := startServer(t, r.legacy, r.scoped, r.silent)
	srv.noList.Store(r.server == "no list")
	srv.badList.Store(r.server == "list error")
	url := srv.url
	switch r.server {
	case "401":
		srv.down.Store(http.StatusUnauthorized)
	case "403":
		srv.down.Store(http.StatusForbidden)
	case "dns":
		url = "https://no-such-host.invalid/mcp"
	case "refused":
		url = "http://" + closedAddress(t) + "/mcp"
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

	// change does to the tool what the row says, and returns once the door goes by it.
	change := func() {
		switch r.change {
		case "destructive":
			srv.destroy(r.tool)
		case "reworded":
			srv.reword(r.tool)
		case "removed":
			srv.mcp.RemoveTools(r.tool)
		case "hidden":
			c.hide(t, r.tool)
			return
		}
		switch {
		case !r.silent:
			awaitChange(t, c, id, r.change)
		case r.old:
			c.age()
		}
	}
	// The call made first gives the door a list and a connection, which hears of a
	// change. The HTTP API asks no one, so it cannot make a write first.
	if r.change != "" && r.when != "queued" && (r.when != "asked" || door != doorHTTP) {
		require.Equal(t, "ok", c.call(t.Context(), id, r.args, r.wrongTier))
		if r.when == "" {
			change()
		}
		c.forget()
		srv.forget()
	}
	if r.when == "asked" {
		c.whileAsked(sync.OnceFunc(change))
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
	if r.when == "queued" {
		if r.change == "" {
			change = func() {}
		}
		saw = queued(ctx, t, c, srv, id, r, change)
	} else {
		saw = c.call(ctx, id, r.args, r.wrongTier)
	}
	arrived := srv.arrived()
	policy := c.asked(t)
	assert.Equal(t, r.lineAt(door), c.line(), "the log line, or the record the program gets")
	if d, ok := c.(*daemonDoor); ok {
		if door == doorMeta && r.reason != "" {
			assert.Equal(t, r.reason, d.last()["reason"])
		}
		if door == doorPassthrough && r.passReason != "" {
			assert.Equal(t, r.passReason, d.last()["reason"])
		}
		if door == doorHTTP {
			assert.Equal(t, r.httpStatus, d.status, "the HTTP API's status")
		}
	}
	if r.gets != nil {
		assert.Equal(t, r.gets[door], arrived, "the arguments at the server")
	}
	got := fmt.Sprintf("%d %s %s", srv.sent.Load(), saw, policy)
	if r.server == "" && !r.badLevel && !hung.Load() {
		// Whatever became of the call, it gave its slot back and left the door usable.
		srv.fault.Store(&fault{})
		next, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		assert.Equal(t, "ok", c.call(next, name+"__shape", `{}`, false), "the next call")
		if next.Err() != nil {
			hung.Store(true)
		}
	}
	if r.tool == "veiled" {
		listed := c.lists(t)
		assert.Contains(t, listed, "read")
		assert.NotContains(t, listed, "veiled")
	}
	return got
}

// queued makes the call while another holds the server's only slot, does change
// once this one waits for that slot, and then frees it.
func queued(ctx context.Context, t *testing.T, c caller, srv *server, id string, r row, change func()) string {
	t.Helper()
	require.False(t, hung.Load(), "not run: an earlier row waited in vain, see there")
	first, second := make(chan string, 1), make(chan string, 1)
	go func() { first <- c.call(ctx, "s__slow", `{}`, false) }()
	select {
	case <-srv.holding:
	case saw := <-first:
		t.Fatalf("the call that was to hold the slot ended: %s", saw)
	}
	go func() { second <- c.call(ctx, id, r.args, r.wrongTier) }()

	// The stack is the one place that shows a call which waits for a slot.
	var saw string
	ended, stacks := false, make([]byte, 4<<20)
	if !assert.Eventually(t, func() bool {
		select {
		case saw = <-second:
			ended = true
			return true
		default:
		}
		for stack := range bytes.SplitSeq(stacks[:runtime.Stack(stacks, true)], []byte("\n\n")) {
			if bytes.Contains(stack, []byte("(*Upstream).acquireSlot(")) && bytes.Contains(stack, []byte("(*Upstream).startCall(")) {
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond, "no call waits for a slot: were acquireSlot and startCall renamed?") {
		hung.Store(true)
		t.FailNow()
	}
	if ended {
		assert.Zero(t, srv.sent.Load(), "a call was sent past the slot that another one held")
	} else {
		change()
	}
	close(srv.release)
	assert.Equal(t, "ok", <-first)
	if !ended {
		saw = <-second
	}
	return saw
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
	// whileAsked sets what happens while the person is asked, before the answer.
	whileAsked(func())
	// hide changes the server's settings so that they hide tool.
	hide(t *testing.T, tool string)
	// line is what the door logged of the last call, or recorded for the program.
	line() string
	// knows is what the door makes of a tool: "", or the change it has seen.
	knows(ctx context.Context, id string) string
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
		{"changed while the call waited", "changed"},
		{"definition changed", "changed"},
		{"confirmation", "needs_approval"},
		{"denied by policy", "refused"},
		{"refreshed input_schema", "invalid_args+schema"},
		{"invalid params", "invalid_args"},
		{"must be a json object", "invalid_args"},
		{"cannot be approved", "invalid_args"},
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
	h   *hub.Hub
	set hub.Server
	mu  sync.Mutex
	// answers holds what the policy was asked, in order.
	answers []string
	records []hub.CallRecord
	approve bool // the person agrees when asked
	during  func()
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
		Observe: func(_ context.Context, c hub.CallRecord) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if c.Tool != "slow" {
				d.records = append(d.records, c)
			}
		},
		Policy: func(_ context.Context, c hub.PolicyCall) hub.Verdict {
			v, word := hub.Verdict{Action: hub.Ask}, "ask"
			switch {
			case r.unwritten:
				v = hub.DefaultPolicy(context.Background(), c)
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
	d.set = hub.Server{Name: "s", URL: url, TrustAnnotations: true, HideTools: []string{"veiled"}}
	if r.fault.token {
		tokens := &rotating{}
		if r.fault.noRedial {
			wire := newRedial(t)
			d.set.Transport, tokens.then = wire, wire.lose
		}
		d.set.Tokens = tokens
	}
	if r.server != "hidden" {
		require.NoError(t, h.SetServers([]hub.Server{d.set}))
	}
	d.h = h
	return d
}

// rotating is a token source that has another token once the first is refused.
type rotating struct {
	refused atomic.Bool
	then    func() // runs as the token is refused; nil does nothing
}

func (s *rotating) Token(context.Context) (string, error) {
	if s.refused.Load() {
		return "new", nil
	}
	return oldToken, nil
}

func (s *rotating) Rejected(context.Context, string, hub.Rejection) error {
	s.refused.Store(true)
	if s.then != nil {
		s.then()
	}
	return nil
}

// renewing is rotating as an OAuth handler of the daemon's. Unlike the one the
// daemon ships, it has the call sent again.
type renewing struct{ *rotating }

func (h renewing) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	token, err := h.Token(ctx)
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token}), err
}

func (h renewing) Authorize(ctx context.Context, _ *http.Request, resp *http.Response) error {
	_ = resp.Body.Close()
	return h.Rejected(ctx, "", hub.Rejection{})
}

// redial carries the requests, and after lose sends the next call to where
// nothing listens, so that its dial is refused.
type redial struct {
	base    *http.Transport
	nowhere string
	lost    atomic.Bool
}

func newRedial(t *testing.T) *redial {
	t.Helper()
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)
	return &redial{base: base, nowhere: closedAddress(t)}
}

func (r *redial) lose() { r.lost.Store(true) }

func (r *redial) RoundTrip(req *http.Request) (*http.Response, error) {
	if netutil.MessageMethod(req) == "tools/call" && r.lost.CompareAndSwap(true, false) {
		req = req.Clone(req.Context())
		req.URL.Host = r.nowhere
	}
	return r.base.RoundTrip(req)
}

// closedAddress is an address of this machine where nothing listens.
func closedAddress(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, l.Close())
	return l.Addr().String()
}

func (d *hubDoor) whileAsked(during func()) { d.during = during }

func (d *hubDoor) hide(t *testing.T, tool string) {
	t.Helper()
	set := d.set
	set.HideTools = append(slices.Clone(set.HideTools), tool)
	require.NoError(t, d.h.SetServers([]hub.Server{set}))
}

func (d *hubDoor) recordedSent() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.records) > 0 && d.records[len(d.records)-1].Sent
}

// line is the last record, in the words of the daemon's log line.
func (d *hubDoor) line() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.records) == 0 {
		return "no record"
	}
	last := d.records[len(d.records)-1]
	words := []string{string(last.Outcome)}
	if last.Cause != "" {
		words = append(words, string(last.Cause))
	}
	if last.HTTPStatus != 0 {
		words = append(words, strconv.Itoa(last.HTTPStatus))
	}
	if last.Sent {
		words = append(words, "sent")
	}
	return strings.Join(words, " ")
}

func (d *hubDoor) call(ctx context.Context, id, args string, _ bool) string {
	req := hub.CallRequest{ID: id, Args: json.RawMessage(args)}
	res, err := d.h.Call(ctx, req)
	if approval := (*hub.ApprovalError)(nil); d.approve && errors.As(err, &approval) {
		if d.during != nil {
			d.during()
		}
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
	// A program reads the error to know whether it may call again.
	if callErr != nil && id != "s__slow" && callErr.Sent != d.recordedSent() {
		return "the error and the record differ on whether it was sent"
	}
	switch {
	case errors.As(err, &ask):
		return "needs_approval"
	case errors.As(err, &refused):
		return "refused"
	case errors.Is(err, hub.ErrHiddenTool):
		return "hidden"
	case errors.Is(err, hub.ErrToolChanged):
		return "changed"
	case errors.Is(err, hub.ErrNeedsInput):
		return "needs_input"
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
	d.answers, d.records = nil, nil
}

// age waits for the clock to move, which makes a list a nanosecond old.
func (d *hubDoor) age() {
	for start := time.Now().Round(0); !time.Now().Round(0).After(start.Add(time.Nanosecond)); {
		runtime.Gosched()
	}
}

func (d *hubDoor) knows(ctx context.Context, id string) string {
	tool, err := d.h.Tool(ctx, id)
	switch {
	case errors.Is(err, hub.ErrUnknownTool):
		return "removed"
	case err != nil:
		return err.Error()
	}
	return changed(tool.Tier, tool.Definition.Description)
}

// said is the class of an answer that came as a result.
func said(res *mcp.CallToolResult) string {
	var all strings.Builder
	for _, c := range res.Content {
		all.WriteString(textOf(c))
	}
	text := all.String()
	switch {
	case res.IsError && strings.Contains(text, "boom"):
		return "tool_error"
	case res.IsError:
		return class(text)
	}
	size := 0
	_, _ = fmt.Sscanf(text, "size %d ", &size) // "pong" names none
	whole := answer(size)
	added, found := strings.CutPrefix(text, textOf(whole.Content[0]))
	switch {
	case found && fmt.Sprint(res.StructuredContent) == fmt.Sprint(whole.StructuredContent):
		if added != "" || len(res.Content) > 1 {
			return "ok+more"
		}
		return "ok"
	case size > 0 && len(text) < size:
		return "ok+cut"
	}
	return "another answer"
}

type daemonDoor struct {
	door    string
	client  *daemon.Client
	session *mcp.ClientSession
	log     *lines
	meta    mcp.Meta // of every MCP call
	seen    int      // lines before the last call
	status  string   // of the last HTTP call that failed
	during  func()   // while the person is asked
	cfg     *config.Config
	path    string // of the config file
	first   string // why the first of two lines asked
	mu      sync.Mutex
	calls   int
	later   atomic.Int64 // how far the daemon's clock is ahead
	perCall int          // lines a call leaves: two where the client is asked and answers
}

func daemonCaller(t *testing.T, door, url string, r row) caller {
	t.Helper()
	dir := testutil.ShortTempDir(t, "doors-*")
	cfg := config.Default()
	if !r.unwritten {
		cfg.Policy.DefaultWrite, cfg.Policy.DefaultDestructive = "ask", "ask"
		cfg.Policy.Tools = map[string]string{"s__banned": "deny"}
	}
	server := config.ServerConfig{Transport: config.TransportHTTP, URL: url, MaxInflight: 1,
		HideTools: []string{"veiled"}}
	if r.fault.token {
		server.Auth, server.AuthEnv = config.AuthBearer, "DOORS_TOKEN"
	}
	// Only the rows with renews have the daemon sign in by OAuth: its handler is
	// not the one it ships.
	pooled := pool.Options{EnvLookup: func(string) (string, bool) { return oldToken, true }}
	if r.renews {
		server.Auth, server.AuthEnv = config.AuthOAuth, ""
		handler := renewing{&rotating{}}
		if r.fault.noRedial {
			wire := newRedial(t)
			pooled.HTTPClient, handler.then = &http.Client{Transport: wire}, wire.lose
		}
		pooled.OAuthHandlerFactory = func(pool.UpstreamSpec) mcpauth.OAuthHandler { return handler }
	}
	if r.legacy || r.scoped {
		server.Scope = config.ScopeSession
	}
	if r.server == "hidden" {
		server.Profiles = []string{"another"}
	}
	cfg.Servers["s"] = server
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, config.Save(path, cfg))

	d := &daemonDoor{door: door, log: &lines{}, perCall: 1, cfg: cfg, path: path,
		first: "the policy asks for approval"}
	if r.question {
		d.first = "the server asks a question"
	}
	if r.badLevel {
		d.meta = mcp.Meta{"io.modelcontextprotocol/logLevel": "loud"}
	}
	pooled.Now = func() time.Time { return time.Now().Add(time.Duration(d.later.Load())) }
	dm, err := daemon.New(daemon.Options{
		Version: "1", RuntimeDir: dir, ConfigPath: path,
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
		TrustPath: config.TrustedPath(dir),
		Logger:    slog.New(slog.NewJSONHandler(d.log, nil)),
		PoolOpts:  pooled,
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
				if d.during != nil {
					d.during()
				}
				return &mcp.ElicitResult{Action: r.answer, Content: map[string]any{"confirm": r.answer == "accept"}}, nil
			}}
			if (door == doorMeta || door == doorPassthrough) && !r.unasked {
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
	if id != "s__slow" {
		d.mu.Lock()
		d.calls++
		d.mu.Unlock()
	}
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
		if id != "s__slow" {
			d.status = ""
			if api := (*daemon.APIError)(nil); errors.As(err, &api) {
				d.status = strings.TrimSpace(strconv.Itoa(api.StatusCode) + " " + api.Code)
			}
		}
		if err != nil {
			return gaveUp(err)
		}
		result := &mcp.CallToolResult{IsError: res.IsError, StructuredContent: res.StructuredContent}
		for _, c := range res.Content {
			block, _ := c.(map[string]any)
			text, _ := block["text"].(string)
			result.Content = append(result.Content, &mcp.TextContent{Text: text})
		}
		saw := said(result)
		if res.IsError {
			return saw
		}
		if saw == "ok+cut" && res.ResultID == "" {
			saw = "ok+cut, the rest lost"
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
		if strings.HasSuffix(id, "__erase") {
			verb = "call_destructive"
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
		if saw == "ok+more" && strings.Contains(textOf(res.Content[len(res.Content)-1]), "extra") {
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
		assert.Equal(t, d.first, got[0]["reason"])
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

func (d *daemonDoor) whileAsked(during func()) { d.during = during }

func (d *daemonDoor) hide(t *testing.T, tool string) {
	t.Helper()
	server := d.cfg.Servers["s"]
	server.HideTools = append(slices.Clone(server.HideTools), tool)
	d.cfg.Servers["s"] = server
	require.NoError(t, config.Save(d.path, d.cfg))
	_, err := d.client.Reload(t.Context())
	require.NoError(t, err)
}

// knows asks a passthrough session for its own list, which can be behind the one
// discovery answers from.
func (d *daemonDoor) knows(ctx context.Context, id string) string {
	if d.door == doorPassthrough {
		listed, err := d.session.ListTools(ctx, nil)
		if err != nil {
			return err.Error()
		}
		i := slices.IndexFunc(listed.Tools, func(tool *mcp.Tool) bool { return tool.Name == id })
		if i < 0 {
			return "removed"
		}
		tier, a := hub.TierRead, listed.Tools[i].Annotations
		if a != nil && a.DestructiveHint != nil && *a.DestructiveHint {
			tier = hub.TierDestructive
		}
		return changed(tier, listed.Tools[i].Description)
	}
	found, err := d.client.DiscoverTools(ctx, daemon.DiscoverRequest{IDs: []string{id}})
	switch {
	case err != nil:
		return err.Error()
	case len(found.Tools) == 0:
		return "removed"
	}
	return changed(hub.Tier(found.Tools[0].Tier), found.Tools[0].Description)
}

// changed names the change that made a tool what it is.
func changed(tier hub.Tier, description string) string {
	switch {
	case tier == hub.TierDestructive:
		return "destructive"
	case description != described:
		return "reworded"
	}
	return ""
}

// awaitChange waits until the door goes by the change, whose notice takes a
// moment to reach it.
func awaitChange(t *testing.T, c caller, id, change string) {
	t.Helper()
	// assert, not require: this also runs on the goroutine that asks the person.
	assert.Eventually(t, func() bool { return c.knows(t.Context(), id) == change },
		10*time.Second, 10*time.Millisecond, "the door has not seen the change")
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
		if json.Unmarshal(raw, &line) == nil && line["msg"] == "tool call" && line["tool"] != "slow" {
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
	size      int  // of the answer
	die       bool // the connection closes after the server has read the call
	token     bool // the first token is refused (401, or 403 with scope); the server takes another
	noRedial  bool // with token: the dial to send the call again is refused
}

// oldToken is the token every door has at first.
const oldToken = "old-token"

// server is a real MCP server over HTTP.
type server struct {
	url      string
	older    bool // answers no server/discover, as before protocol 2026-07-28
	mcp      *mcp.Server
	fault    atomic.Pointer[fault]
	noList   atomic.Bool  // tools/list meets 502
	badList  atomic.Bool  // tools/list is answered with a JSON-RPC error
	down     atomic.Int32 // the status every request but tools/call meets
	sent     atomic.Int32
	args     atomic.Pointer[string] // of the last call to arrive
	received chan struct{}
	// A call to the tool slow is held until release is closed.
	holding, release, done chan struct{}
}

// forget drops what the server saw of the calls so far.
func (s *server) forget() {
	s.sent.Store(0)
	s.args.Store(nil)
	for len(s.received) > 0 {
		<-s.received
	}
}

func (s *server) arrived() string {
	if args := s.args.Load(); args != nil {
		return *args
	}
	return ""
}

// answer is what a tool answers, in both places a result has for one: "pong", or
// a text of more than size bytes that names its size.
func answer(size int) *mcp.CallToolResult {
	text := "pong"
	if size > 0 {
		text = fmt.Sprintf("size %d ", size) + strings.Repeat("x", size)
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}},
		StructuredContent: map[string]any{"size": size}}
}

// described is every tool's description until it is reworded.
const described = "answers"

func (s *server) add(name, description string, annotations *mcp.ToolAnnotations) {
	s.mcp.AddTool(&mcp.Tool{Name: name, Description: description, Annotations: annotations,
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			f := s.fault.Load()
			switch {
			case f != nil && f.invalid:
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "n is odd"}
			case f != nil && f.toolError:
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "boom"}}}, nil
			case f != nil && f.size > 0:
				return answer(f.size), nil
			}
			return answer(0), nil
		})
}

// destroy makes name a destructive tool, and says so to whoever listens.
func (s *server) destroy(name string) {
	yes := true
	s.add(name, described, &mcp.ToolAnnotations{DestructiveHint: &yes})
}

// reword gives name, a read or the write, another description.
func (s *server) reword(name string) {
	no := false
	s.add(name, "answers otherwise", &mcp.ToolAnnotations{DestructiveHint: &no, ReadOnlyHint: name == "read"})
}

// startServer starts it; a stateless one speaks protocol 2026-07-28.
func startServer(t *testing.T, older, stateless, silent bool) *server {
	t.Helper()
	var opts *mcp.ServerOptions
	if silent {
		opts = &mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}}
	}
	s := &server{older: older, mcp: mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, opts),
		received: make(chan struct{}, 8), holding: make(chan struct{}, 8), release: make(chan struct{}),
		done: make(chan struct{})}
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
			return answer(0), nil
		})
	// badurl answers with a question that points nowhere.
	s.mcp.AddTool(&mcp.Tool{Name: "badurl", Description: "asks badly", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{
				"q": &mcp.ElicitParams{Mode: "url", Message: "go on?", URL: "nowhere", ElicitationID: "1"},
			}}, nil
		})
	for _, name := range []string{"read", "banned", "veiled", "slow"} {
		s.add(name, described, &mcp.ToolAnnotations{ReadOnlyHint: true})
	}
	no, yes := false, true
	s.add("write", described, &mcp.ToolAnnotations{DestructiveHint: &no})
	s.add("erase", described, &mcp.ToolAnnotations{DestructiveHint: &yes})
	// shape takes an object.
	s.mcp.AddTool(&mcp.Tool{Name: "shape", Description: "answers", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"o": map[string]any{"type": "object"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return answer(0), nil
		})
	// confirm asks a question first, and answers when the call comes with the reply.
	s.mcp.AddTool(&mcp.Tool{Name: "confirm", Description: "asks first", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"q": &mcp.ElicitParams{Message: "go on?"}}}, nil
			}
			return answer(0), nil
		})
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
		// A call gets past, to be counted: a door should have none to make.
		if status := int(s.down.Load()); status != 0 && !bytes.Contains(body, []byte(`"method":"tools/call"`)) {
			w.WriteHeader(status)
			return
		}
		if s.noList.Load() && bytes.Contains(body, []byte(`"method":"tools/list"`)) {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if s.badList.Load() && bytes.Contains(body, []byte(`"method":"tools/list"`)) {
			var list struct {
				ID json.RawMessage `json:"id"`
			}
			_ = json.Unmarshal(body, &list)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"the list is broken"}}`, list.ID)
			return
		}
		if !bytes.Contains(body, []byte(`"method":"tools/call"`)) {
			inner.ServeHTTP(w, r)
			return
		}
		var call struct {
			Params struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"params"`
		}
		_ = json.Unmarshal(body, &call)
		if call.Params.Name == "slow" {
			s.holding <- struct{}{}
			select {
			case <-s.release:
			case <-s.done:
			}
			inner.ServeHTTP(w, r)
			return
		}
		n := s.sent.Add(1)
		args := string(call.Params.Arguments)
		s.args.Store(&args)
		s.received <- struct{}{}
		f := s.fault.Load()
		switch {
		case f != nil && f.token && r.Header.Get("Authorization") == "Bearer "+oldToken:
			status, problem := http.StatusUnauthorized, "invalid_token"
			if f.scope {
				status, problem = http.StatusForbidden, "insufficient_scope"
			}
			w.Header().Set("WWW-Authenticate", `Bearer error="`+problem+`"`)
			w.WriteHeader(status)
		case f != nil && f.die:
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = conn.Close()
			}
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
