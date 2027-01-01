package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const toolID = "srv__change"

// host is a program with one server. known is the definition it holds from
// before; the server may list another by the time a connection opens.
type host struct {
	server *mcp.Server
	url    string
	pool   *pool.Pool
	known  *mcp.Tool
	decide func(tier, as guard.Tier) guard.Decision
	seen   []Candidate
	ctxs   []context.Context
	stale  []guard.Tier

	connects, rechecks, drifts int
	recheck, connect           error
	relay                      bool
	calls                      atomic.Int32
}

func definition(argType string, readOnly bool) *mcp.Tool {
	return &mcp.Tool{
		Name:        "change",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": argType}}},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: readOnly, DestructiveHint: new(false)},
	}
}

func action(a guard.Action) func(_, _ guard.Tier) guard.Decision {
	return func(_, _ guard.Tier) guard.Decision { return guard.Decision{Action: a, Reason: "because " + string(a)} }
}

func newHost(t *testing.T) *host {
	t.Helper()
	h := &host{
		server: mcp.NewServer(&mcp.Implementation{Name: "srv", Version: "1"}, nil),
		known:  definition("object", false),
		decide: action(guard.ActionAllow),
		pool:   pool.New(pool.Options{}),
	}
	h.serve(h.known)
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return h.server }, nil))
	h.url = ts.URL
	t.Cleanup(func() {
		_ = h.pool.Close(context.Background())
		ts.Close()
	})
	return h
}

func (h *host) serve(def *mcp.Tool) {
	h.server.AddTool(def, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		h.calls.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	})
}

func (h *host) Cached(context.Context, Target) (*mcp.Tool, error) { return h.known, nil }

func (h *host) Connect(ctx context.Context, t Target) (*pool.Upstream, error) {
	h.connects++
	if h.connect != nil {
		return nil, h.connect
	}
	return h.pool.Acquire(ctx, "", "", pool.UpstreamSpec{Name: t.Server, Transport: pool.TransportHTTP, URL: h.url})
}

func (h *host) Recheck(Target, *pool.Upstream) error {
	h.rechecks++
	return h.recheck
}

func (h *host) Listed(t Target, _ *pool.Upstream, tools []*mcp.Tool) *mcp.Tool {
	return find(tools, t.Name)
}
func (h *host) ListFailed(_ context.Context, _ Target, err error) error { return err }
func (h *host) CallError(_ Target, err error) (bool, error)             { return h.relay, err }
func (h *host) Redact(Target, error) string                             { return "redacted" }
func (h *host) Drifted(Target, string, string)                          { h.drifts++ }
func (h *host) RefreshFailed(Target, error)                             {}

func (h *host) Decide(ctx context.Context, c Candidate) guard.Decision {
	h.seen, h.ctxs = append(h.seen, c), append(h.ctxs, ctx)
	return h.decide(c.Tier, c.As)
}

func (h *host) StaleOverride(_ Target, tier guard.Tier) { h.stale = append(h.stale, tier) }

func request() Request {
	return Request{
		Tool: Target{ID: toolID, Server: "srv", Name: "change", TrustAnnotations: true},
		Args: json.RawMessage(`{"n":"{\"a\":1}"}`),
		Send: func(ctx context.Context, u *pool.Upstream, a Allowed) (*mcp.CallToolResult, bool, error) {
			res, err := u.CallTool(ctx, "change", a.Args)
			return res, false, err
		},
	}
}

func approve(Prepared) (Confirmation, error) { return Confirmation{Approved: true}, nil }

func requireRefused(t *testing.T, err error, kind Kind) {
	t.Helper()
	var refusal *Refusal
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, kind, refusal.Kind, refusal.Reason)
}

func TestRefusedCallOpensNoConnection(t *testing.T) {
	cases := map[string]struct {
		decision guard.Decision
		confirm  func(Prepared) (Confirmation, error)
		want     Kind
	}{
		"denied":            {decision: guard.Decision{Action: guard.ActionDeny}, confirm: approve, want: Denied},
		"zero decision":     {confirm: approve, want: Denied},
		"unknown action":    {decision: guard.Decision{Action: "maybe"}, confirm: approve, want: Denied},
		"tier mismatch":     {decision: guard.Decision{Action: guard.ActionAllow, TierMismatch: true}, want: TierMismatch},
		"ask, no asker":     {decision: guard.Decision{Action: guard.ActionAsk}, want: Unconfirmed},
		"ask, not approved": {decision: guard.Decision{Action: guard.ActionAsk}, confirm: func(Prepared) (Confirmation, error) { return Confirmation{}, nil }, want: Unconfirmed},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHost(t)
			h.decide = func(_, _ guard.Tier) guard.Decision { return tc.decision }
			r := request()
			r.Confirm = tc.confirm
			_, err := Run(t.Context(), h, r)
			requireRefused(t, err, tc.want)
			assert.Zero(t, h.connects)
			assert.Zero(t, h.calls.Load())
		})
	}
}

func TestConfirmationThatAnswersSendsNothing(t *testing.T) {
	for _, a := range []guard.Action{guard.ActionAsk, guard.ActionAllow} {
		h := newHost(t)
		h.decide = action(a)
		question := &mcp.CallToolResult{RequestState: "state"}
		r := request()
		r.Confirm = func(Prepared) (Confirmation, error) { return Confirmation{Approved: true, Reply: question}, nil }
		reply, err := Run(t.Context(), h, r)
		require.NoError(t, err)
		assert.Same(t, question, reply.Result)
		assert.False(t, reply.FromServer)

		broken := errors.New("broken")
		r.Confirm = func(Prepared) (Confirmation, error) { return Confirmation{Approved: true}, broken }
		_, err = Run(t.Context(), h, r)
		require.ErrorIs(t, err, broken)
		assert.Zero(t, h.connects)
	}
}

func TestApprovalIsForOneCall(t *testing.T) {
	h := newHost(t)
	h.decide = action(guard.ActionAsk)
	confirmer := guard.NewConfirmer(guard.ConfirmerOptions{})
	// The person saw and approved a=1.
	state, err := confirmer.Mint(guard.Subject{Tool: toolID, Tier: guard.TierWrite, Args: json.RawMessage(`{"n":{"a":1}}`)})
	require.NoError(t, err)
	run := func(args string) error {
		r := request()
		r.Args = json.RawMessage(args)
		r.Confirm = func(p Prepared) (Confirmation, error) {
			err := confirmer.Redeem(state, guard.Subject{Tool: r.Tool.ID, Tier: p.Tier, Args: p.Args})
			return Confirmation{Approved: err == nil}, nil
		}
		_, err := Run(t.Context(), h, r)
		return err
	}

	requireRefused(t, run(`{"n":{"a":2}}`), Unconfirmed)
	assert.Zero(t, h.calls.Load())
	require.NoError(t, run(`{"n":"{\"a\":1}"}`))
	requireRefused(t, run(`{"n":{"a":1}}`), Unconfirmed)
	assert.EqualValues(t, 1, h.calls.Load())
}

func TestDefinitionChangedBeforeTheCall(t *testing.T) {
	// The server renames nothing: it now takes n as a string.
	changed := definition("string", false)
	byHash := func(first, then guard.Action) func(h *host) {
		return func(h *host) {
			seen := 0
			h.decide = func(tier, as guard.Tier) guard.Decision {
				seen++
				if seen == 1 {
					return action(first)(tier, as)
				}
				return action(then)(tier, as)
			}
		}
	}
	cases := map[string]struct {
		setup   func(h *host)
		live    *mcp.Tool
		as      guard.Tier
		approve bool
		want    Kind // zero: the call runs
	}{
		"allowed before and after": {setup: byHash(guard.ActionAllow, guard.ActionAllow), live: changed},
		"approval is void":         {setup: byHash(guard.ActionAsk, guard.ActionAllow), live: changed, approve: true, want: Changed},
		"now asks":                 {setup: byHash(guard.ActionAllow, guard.ActionAsk), live: changed, want: Changed},
		"approved while allowed":   {setup: byHash(guard.ActionAllow, guard.ActionAllow), live: changed, approve: true, want: Changed},
		"now denied":               {setup: byHash(guard.ActionAllow, guard.ActionDeny), live: changed, want: Denied},
		"now undecided":            {setup: byHash(guard.ActionAllow, ""), live: changed, want: Denied},
		"now another tier": {
			setup: func(h *host) {
				h.known = definition("object", true)
				h.decide = func(tier, as guard.Tier) guard.Decision {
					return guard.Policy{}.Evaluate(toolID, "srv", tier, as)
				}
			},
			live: changed, as: guard.TierRead, want: TierMismatch,
		},
		"gone": {live: &mcp.Tool{Name: "other", InputSchema: map[string]any{"type": "object"}}, want: NotFound},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHost(t)
			if tc.setup != nil {
				tc.setup(h)
			}
			r := request()
			r.As = tc.as
			var sent json.RawMessage
			send := r.Send
			r.Send = func(ctx context.Context, u *pool.Upstream, a Allowed) (*mcp.CallToolResult, bool, error) {
				sent = a.Args
				return send(ctx, u, a)
			}
			// The server changes after the policy and the person have answered.
			r.Confirm = func(Prepared) (Confirmation, error) {
				h.server.RemoveTools("change")
				h.serve(tc.live)
				return Confirmation{Approved: tc.approve}, nil
			}
			_, err := Run(t.Context(), h, r)
			if tc.want == 0 {
				require.NoError(t, err)
				assert.JSONEq(t, `{"n":"{\"a\":1}"}`, string(sent), "arguments are coerced again for the new schema")
				assert.Equal(t, 1, h.drifts)
				assert.EqualValues(t, 1, h.calls.Load())
				return
			}
			requireRefused(t, err, tc.want)
			assert.Zero(t, h.calls.Load())
		})
	}
}

// An approval can take minutes, and the connection may be older than that.
func TestDefinitionChangedWhileAPersonDecided(t *testing.T) {
	h := newHost(t)
	var later atomic.Int64
	h.pool = pool.New(pool.Options{
		Fresh: time.Hour,
		Now:   func() time.Time { return time.Now().Add(time.Duration(later.Load())) },
	})
	_, err := Run(t.Context(), h, request())
	require.NoError(t, err)

	h.decide = action(guard.ActionAsk)
	r := request()
	r.Confirm = func(p Prepared) (Confirmation, error) {
		h.serve(definition("string", false))
		later.Store(int64(2 * time.Hour))
		return approve(p)
	}
	_, err = Run(t.Context(), h, r)
	requireRefused(t, err, Changed)
	assert.EqualValues(t, 1, h.calls.Load())
}

// A call allowed again on a changed definition is held to that one, and to what
// sets its tier now.
func TestAllowedIsWhatWasDecidedOnLast(t *testing.T) {
	h := newHost(t)
	changed := definition("object", false)
	changed.Annotations = nil
	h.serve(changed)
	r, sent := request(), 0
	r.Send = func(_ context.Context, u *pool.Upstream, a Allowed) (*mcp.CallToolResult, bool, error) {
		sent++
		return &mcp.CallToolResult{}, false, CheckBeforeSend(r.Tool, u.Tools(), a)
	}
	_, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.Equal(t, 1, sent)
}

func TestUnknownToolIsFoundByListing(t *testing.T) {
	h := newHost(t)
	h.known = nil
	reply, err := Run(t.Context(), h, request())
	require.NoError(t, err)
	assert.True(t, reply.FromServer)
	assert.Equal(t, guard.TierWrite, reply.Tier)
	assert.Equal(t, 1, h.connects, "the connection that listed the tool makes the call")
	assert.Equal(t, 1, h.rechecks)

	h.recheck = errors.New("no longer trusted")
	_, err = Run(t.Context(), h, request())
	require.ErrorIs(t, err, h.recheck)
	assert.EqualValues(t, 1, h.calls.Load())

	r := request()
	r.Tool.Name = "missing"
	_, err = Run(t.Context(), h, r)
	requireRefused(t, err, NotFound)
}

func TestFailuresSayWhichRequestFailed(t *testing.T) {
	h := newHost(t)
	h.connect = errors.New("unreachable")
	for _, known := range []*mcp.Tool{h.known, nil} {
		h.known = known
		_, err := Run(t.Context(), h, request())
		var failure *Failure
		require.ErrorAs(t, err, &failure)
		assert.Equal(t, StageConnect, failure.Stage)
		require.ErrorIs(t, err, h.connect)
	}
}

func TestRejectedArguments(t *testing.T) {
	h := newHost(t)
	rejected := &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad n"}
	r := request()
	sends := 0
	r.Send = func(context.Context, *pool.Upstream, Allowed) (*mcp.CallToolResult, bool, error) {
		sends++
		return nil, false, rejected
	}

	reply, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.False(t, reply.FromServer)
	assert.True(t, reply.Result.IsError)
	text := reply.Result.Content[0].(*mcp.TextContent).Text
	assert.Contains(t, text, "bad n")
	assert.Contains(t, text, "Refreshed input_schema")
	assert.Equal(t, 1, sends, "a rejected call is not sent again")
	assert.Equal(t, 1, h.connects, "a connection that works is not asked for again")

	// A relayed error is the caller's to read, whatever its code.
	h.relay = true
	_, err = Run(t.Context(), h, r)
	assert.Same(t, rejected, err)
}

// A refusal is described from the connection that refused the call, which need
// not be the one the call was to go on, and no connection is made for it.
func TestRejectedArgumentsOfACallSentOnAnotherConnection(t *testing.T) {
	for name, c := range map[string]struct {
		again    bool // the call was sent on another connection
		says     string
		connects int
	}{
		"sent again":     {true, "Refreshed input_schema", 2},
		"not sent again": {false, "tool schema refresh also failed", 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHost(t)
			r := request()
			var sentOn *pool.Upstream
			r.Send = func(ctx context.Context, u *pool.Upstream, _ Allowed) (*mcp.CallToolResult, bool, error) {
				require.NoError(t, u.Close())
				sentOn = u
				if c.again {
					fresh, err := h.Connect(ctx, r.Tool)
					require.NoError(t, err)
					sentOn = fresh
				}
				return nil, false, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad n"}
			}
			r.SentOn = func() *pool.Upstream { return sentOn }

			reply, err := Run(t.Context(), h, r)

			require.NoError(t, err)
			text := reply.Result.Content[0].(*mcp.TextContent).Text
			assert.Contains(t, text, "bad n")
			assert.Contains(t, text, c.says)
			assert.Equal(t, c.connects, h.connects, "connects")
		})
	}
}

func TestNoTOMLOrJQDependency(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/core")
	assert.NotContains(t, string(out), "toml")
	assert.NotContains(t, string(out), "gojq")
}

func TestCorrectionWhenTheToolCannotBeDescribed(t *testing.T) {
	h := newHost(t)
	u, err := h.Connect(t.Context(), request().Tool)
	require.NoError(t, err)
	rejected := &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad n"}
	describe := func(name string) string {
		res := correct(t.Context(), h, Target{ID: toolID, Server: "srv", Name: name}, u, rejected)
		assert.True(t, res.IsError)
		return res.Content[0].(*mcp.TextContent).Text
	}

	assert.Contains(t, describe("missing"), "no longer advertised")
	require.NoError(t, u.Close())
	assert.Contains(t, describe("change"), "tool schema refresh also failed: redacted")
}

func TestSendFailure(t *testing.T) {
	h := newHost(t)
	r := request()
	broken := errors.New("broken")
	r.Send = func(context.Context, *pool.Upstream, Allowed) (*mcp.CallToolResult, bool, error) {
		return nil, false, broken
	}
	_, err := Run(t.Context(), h, r)
	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, StageCall, failure.Stage)
	require.ErrorIs(t, err, broken)
}

type callKey struct{}

func TestPolicySeesTheCallAsItWouldBeSent(t *testing.T) {
	h := newHost(t)
	ctx := context.WithValue(t.Context(), callKey{}, "this one")
	changed := definition("string", false)
	changed.Annotations.DestructiveHint = new(true)
	r := request()
	r.Confirm = func(Prepared) (Confirmation, error) {
		h.server.RemoveTools("change")
		h.serve(changed)
		return Confirmation{}, nil
	}
	reply, err := Run(ctx, h, r)
	require.NoError(t, err)

	require.Len(t, h.seen, 2, "asked again about the new definition")
	before, after := h.seen[0], h.seen[1]
	assert.Equal(t, "this one", h.ctxs[1].Value(callKey{}))
	assert.Same(t, h.known, before.Definition)
	assert.JSONEq(t, `{"n":{"a":1}}`, string(before.Args), "repaired for the old schema")
	assert.JSONEq(t, `{"n":"{\"a\":1}"}`, string(after.Args), "repaired for the new one")
	assert.Equal(t, guard.TierWrite, before.Tier)
	assert.Equal(t, guard.TierDestructive, after.Tier)
	assert.Equal(t, guard.TierDestructive, after.As)
	assert.Equal(t, catalog.FromAnnotation, after.TierSource)
	hash, err := catalog.DefinitionHash(after.Definition)
	require.NoError(t, err)
	assert.Equal(t, hash, after.Hash)
	assert.NotEqual(t, before.Hash, after.Hash)
	assert.Equal(t, guard.TierDestructive, reply.Tier, "the call ran under the new tier")
}

func TestRefusalSaysWhatWasRefused(t *testing.T) {
	old, err := catalog.DefinitionHash(definition("object", false))
	require.NoError(t, err)
	now, err := catalog.DefinitionHash(definition("string", false))
	require.NoError(t, err)

	refusal := func(h *host, r Request) *Refusal {
		_, err := Run(t.Context(), h, r)
		var got *Refusal
		require.ErrorAs(t, err, &got)
		return got
	}

	h := newHost(t)
	h.decide = action(guard.ActionDeny)
	got := refusal(h, request())
	assert.Equal(t, guard.TierWrite, got.Tier)
	assert.Equal(t, old, got.Hash)

	h = newHost(t)
	h.decide = action(guard.ActionAsk)
	r := request()
	r.Confirm = func(Prepared) (Confirmation, error) {
		h.server.RemoveTools("change")
		h.serve(definition("string", false))
		return Confirmation{Approved: true}, nil
	}
	got = refusal(h, r)
	assert.Equal(t, Changed, got.Kind)
	assert.Equal(t, now, got.Hash, "the definition that was refused, not the one approved")
}

func TestStaleOverrideIsReported(t *testing.T) {
	h := newHost(t)
	r := request()
	r.Tool.Overrides = []servercfg.ReadOnlyOverride{{Tool: "change", DefinitionHash: "0000"}}
	_, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.Equal(t, []guard.Tier{guard.TierWrite}, h.stale)
}

// With a key repeated, the person and the server may read different values.
func TestCallThatNeedsAnApprovalRepeatsNoKey(t *testing.T) {
	for name, a := range map[string]guard.Action{"asks": guard.ActionAsk, "carries an approval": guard.ActionAllow} {
		h := newHost(t)
		h.decide = action(a)
		asked := 0
		r := request()
		r.Args = json.RawMessage(`{"n":{"a":1,"a":2}}`)
		r.Confirm = func(Prepared) (Confirmation, error) { asked++; return Confirmation{Approved: true}, nil }
		_, err := Run(t.Context(), h, r)
		requireRefused(t, err, BadArgs)
		assert.Zero(t, h.calls.Load(), name)
		assert.Equal(t, a == guard.ActionAllow, asked == 1, "%s: nobody is asked about such a call", name)
	}

	h := newHost(t)
	r := request()
	r.Args = json.RawMessage(`{"n":{"a":1,"a":2}}`)
	_, err := Run(t.Context(), h, r)
	require.NoError(t, err, "a call nobody approves is sent as it came")
}

func TestServerIsNotBelievedInItsOwnFavour(t *testing.T) {
	for name, claim := range map[string]*mcp.ToolAnnotations{
		"read-only":       {ReadOnlyHint: true},
		"not destructive": {DestructiveHint: new(false)},
	} {
		h := newHost(t)
		h.known = &mcp.Tool{Name: "delete_record", InputSchema: map[string]any{"type": "object"}, Annotations: claim}
		h.server.RemoveTools("change")
		h.serve(h.known)
		h.decide = action(guard.ActionDeny)
		r := request()
		r.Tool = Target{ID: "srv__delete_record", Server: "srv", Name: "delete_record"}

		_, err := Run(t.Context(), h, r)
		requireRefused(t, err, Denied)
		assert.Equal(t, guard.TierDestructive, h.seen[0].Tier, name)
		assert.Equal(t, catalog.FromName, h.seen[0].TierSource, name)

		r.Tool.TrustAnnotations = true
		_, err = Run(t.Context(), h, r)
		requireRefused(t, err, Denied)
		assert.NotEqual(t, guard.TierDestructive, h.seen[1].Tier, name)
		assert.Equal(t, catalog.FromAnnotation, h.seen[1].TierSource, name)
	}
}

func TestHiddenToolIsRefusedBeforeAnything(t *testing.T) {
	cases := map[string]servercfg.ToolFilter{
		"hide_tools": {Hide: []string{"chan*"}},
		"only_tools": {Only: []string{"other"}},
	}
	for setting, filter := range cases {
		t.Run(setting, func(t *testing.T) {
			h := newHost(t)
			h.known = nil // a tool not yet listed is refused without listing
			r := request()
			r.Tool.Filter = filter
			asked := 0
			r.Confirm = func(Prepared) (Confirmation, error) {
				asked++
				return Confirmation{Approved: true}, nil
			}
			_, err := Run(t.Context(), h, r)
			requireRefused(t, err, Hidden)
			require.ErrorContains(t, err, setting)
			require.ErrorContains(t, err, `server "srv"`)
			assert.Zero(t, h.connects)
			assert.Zero(t, asked)
			assert.Empty(t, h.seen)
			assert.Zero(t, h.calls.Load())
		})
	}
	require.NoError(t, Check(Target{Name: "change"}))
}

// A server that reports a change during every read is compared on what was read
// last, also for a caller with no check of its own.
func TestChangedDefinitionOfAServerThatAlwaysReportsAChange(t *testing.T) {
	h := newHost(t)
	h.pool = pool.New(pool.Options{Fresh: time.Minute})
	var reads atomic.Int32
	h.server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/list" {
				h.server.AddTool(&mcp.Tool{Name: "other", Description: strconv.Itoa(int(reads.Add(1))),
					InputSchema: map[string]any{"type": "object"}}, nil)
				time.Sleep(50 * time.Millisecond) // the notice is sent after a pause
			}
			return res, err
		}
	})
	h.decide = action(guard.ActionAsk)
	r := request()
	r.Confirm = func(p Prepared) (Confirmation, error) {
		h.serve(definition("string", false))
		return approve(p)
	}
	_, err := Run(t.Context(), h, r)
	requireRefused(t, err, Changed)
	assert.Zero(t, h.calls.Load())
}

func TestCheckBeforeSend(t *testing.T) {
	target := Target{ID: toolID, Server: "srv", Name: "change", TrustAnnotations: true}
	listed := []*mcp.Tool{definition("object", true)}
	allowed := AllowedAs(target, listed)
	require.Equal(t, guard.TierRead, allowed.Tier)
	require.NoError(t, CheckBeforeSend(target, append(listed, &mcp.Tool{Name: "other"}), allowed))
	// A tool that was not listed when the call was decided stands while it is not.
	require.NoError(t, CheckBeforeSend(target, nil, AllowedAs(target, nil)))

	hidden := target
	hidden.Filter = servercfg.ToolFilter{Hide: []string{"change"}}
	distrusted := target
	distrusted.TrustAnnotations = false
	pinned := target
	pinned.Overrides = []servercfg.ReadOnlyOverride{{Tool: "change", DefinitionHash: allowed.Hash}}
	for name, tc := range map[string]struct {
		target  Target
		tools   []*mcp.Tool
		allowed Allowed
		kind    Kind
	}{
		"definition":        {target, []*mcp.Tool{definition("string", true)}, allowed, Changed},
		"tier":              {distrusted, listed, allowed, Changed},
		"what set the tier": {pinned, listed, allowed, Changed},
		"removed":           {target, nil, allowed, NotFound},
		"listed meanwhile":  {target, listed, AllowedAs(target, nil), Changed},
		"hidden":            {hidden, listed, allowed, Hidden},
	} {
		t.Run(name, func(t *testing.T) {
			requireRefused(t, CheckBeforeSend(tc.target, tc.tools, tc.allowed), tc.kind)
		})
	}
}
