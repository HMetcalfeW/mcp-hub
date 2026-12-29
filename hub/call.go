package hub

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// CallRequest is one tool call.
type CallRequest struct {
	ID       string
	Args     json.RawMessage // a JSON object; nil is {}
	Caller   string          // who asks; opaque, copied to PolicyCall and CallRecord
	Approval string          // ApprovalError.State, once a person has agreed
	Progress func(*mcp.ProgressNotificationParams)
}

func (s *server) target(name string) engine.Target {
	t := engine.Target{
		ID:               catalog.CanonicalToolID(s.cfg.Name, name),
		Server:           s.cfg.Name,
		Name:             name,
		TrustAnnotations: s.cfg.TrustAnnotations,
	}
	if hash, ok := s.cfg.Accepted[name]; ok {
		t.Overrides = []servercfg.ReadOnlyOverride{{Tool: name, DefinitionHash: hash}}
	}
	return t
}

// CallResult is the answer to a call the server ran.
type CallResult struct {
	Result *mcp.CallToolResult // as the server sent it
	// Unlisted are the names in the arguments that the tool's schema does not
	// list; the server may have ignored them.
	Unlisted []string
	// Repaired says the arguments were changed to fit the tool's schema before
	// the policy saw them: an object or array sent as a string, for one.
	Repaired bool
}

// Call checks and runs one tool call. It never sends a request again once the
// server may have run it. A Result with IsError set is the server's report that
// the tool failed, and comes with a nil error.
//
// A call that needs or carries an approval must not repeat a key in its
// arguments: a person shown them may read another value than the server gets.
func (h *Hub) Call(ctx context.Context, r CallRequest) (out *CallResult, err error) {
	c := &call{h: h, req: r, record: CallRecord{Caller: r.Caller, Started: time.Now()}}
	observed := context.WithoutCancel(ctx)
	observe := func() {
		var res *mcp.CallToolResult
		if out != nil {
			res = out.Result
		}
		h.observe(observed, c.record, res, err)
	}

	ctx, end, err := h.begin(ctx)
	if err != nil {
		observe()
		return nil, err
	}
	defer end()
	defer observe() // before end, so that Close waits for it

	s, name, err := h.resolve(r.ID)
	if err != nil {
		return nil, err
	}
	c.server, c.record.Server = s, s.cfg.Name
	args, err := c.canonical(r.Args)
	if err != nil {
		return nil, failed(s.cfg.Name, err.Error(), "correct the arguments", ErrInvalidArgs)
	}
	c.record.ArgsBytes, c.given = int64(len(args)), args
	// Named also when the server then cannot be reached.
	if entries, _ := s.list(); entries[name] != nil {
		c.record.Tool = name
	}
	e, ld, err := h.find(ctx, s, name)
	if err != nil {
		return nil, err
	}
	c.entry = e
	c.record.Tool, c.record.Hash = name, e.hash
	c.record.Tier, c.record.TierSource = e.tier, e.source
	c.record.ProtocolVersion = ld.up.ProtocolVersion()

	reply, err := engine.Run(ctx, c, engine.Request{
		Tool:    s.target(name),
		Args:    args,
		Confirm: c.confirm,
		Send:    c.send,
	})
	if err != nil {
		return nil, c.explain(ctx, err)
	}
	return &CallResult{Result: reply.Result, Unlisted: reply.Unlisted.Names, Repaired: c.repaired}, nil
}

// call is one Call, and the engine's Host for it.
type call struct {
	h      *Hub
	req    CallRequest
	server *server
	entry  *entry
	record CallRecord

	unlisted []string
	given    []byte // the arguments before any repair
	from, to []byte // the last arguments encoded, and what came of them
	repaired bool
	asked    bool // the policy has answered
	decision guard.Decision
	changed  bool // the definition changed after the policy saw it
}

var _ engine.Host = (*call)(nil)

// canonical is canonicalArgs, done once: the engine hands every step the same
// bytes unless it has repaired them.
func (c *call) canonical(raw json.RawMessage) (json.RawMessage, error) {
	if c.to != nil && (bytes.Equal(raw, c.from) || bytes.Equal(raw, c.to)) {
		return c.to, nil
	}
	out, err := canonicalArgs(raw)
	if err == nil {
		c.from, c.to = raw, out
	}
	return out, err
}

func (c *call) Cached(context.Context, engine.Target) (*mcp.Tool, error) { return c.entry.def, nil }

func (c *call) Connect(ctx context.Context, _ engine.Target) (*pool.Upstream, error) {
	return c.h.connect(ctx, c.server.link)
}

func (c *call) Recheck(engine.Target, *pool.Upstream) error { return nil }

func (c *call) Listed(t engine.Target, u *pool.Upstream, _ []*mcp.Tool) *mcp.Tool {
	c.server.link.take(u)
	entries, _ := c.server.list()
	if e := entries[t.Name]; e != nil {
		return e.def
	}
	return nil
}

// Decide asks the policy the first time only. A definition that changed since
// is refused, so that what runs is what the policy saw.
func (c *call) Decide(ctx context.Context, cand engine.Candidate) guard.Decision {
	refuse := func(reason string) guard.Decision {
		return guard.Decision{Action: guard.ActionDeny, Reason: reason}
	}
	if c.asked {
		if cand.Hash != c.record.Hash {
			c.changed = true
			return refuse("the definition changed")
		}
		return c.decision
	}
	args, err := c.canonical(cand.Args)
	if err != nil {
		return refuse(err.Error())
	}
	c.asked, c.unlisted = true, cand.Unlisted.Names
	c.repaired = !bytes.Equal(c.given, args)
	c.record.Hash, c.record.ArgsBytes = cand.Hash, int64(len(args))
	c.record.Tier, c.record.TierSource = Tier(cand.Tier), TierSource(cand.TierSource)

	v := c.h.ask(ctx, PolicyCall{
		Caller: c.req.Caller,
		Tool:   c.server.tool(cand.Definition, c.record.Tier, c.record.TierSource, cand.Hash),
		Args:   bytes.Clone(args),

		Unlisted: slices.Clone(cand.Unlisted.Names),
	}, c.server.link.limits)
	c.record.Rule, c.record.Reason = v.Rule, v.Reason
	switch v.Action {
	case Allow:
		c.record.Action = Allow
		c.decision = guard.Decision{Action: guard.ActionAllow, Reason: v.Reason}
	case Ask:
		c.record.Action = Ask
		c.decision = guard.Decision{Action: guard.ActionAsk, Reason: v.Reason}
	default:
		c.record.Reason = cmp.Or(v.Reason, "the policy refused it")
		c.decision = refuse(c.record.Reason)
	}
	return c.decision
}

func (c *call) ListFailed(_ context.Context, _ engine.Target, err error) error { return err }

// CallError passes on what send made of the failure.
func (c *call) CallError(_ engine.Target, err error) (bool, error) { return true, err }

func (c *call) Redact(engine.Target, error) string { return "" }

func (c *call) StaleOverride(t engine.Target, _ guard.Tier) {
	c.h.log(LevelInfo, "an accepted tool has another definition now", "server", t.Server, "tool", t.Name)
}

func (c *call) Drifted(t engine.Target, _, _ string) {
	c.changed = true
	c.h.log(LevelWarn, "a tool's definition changed during a call", "server", t.Server, "tool", t.Name)
}

func (c *call) RefreshFailed(engine.Target, error) {}

// confirm redeems the approval the caller brought, or says one is needed.
func (c *call) confirm(p engine.Prepared) (engine.Confirmation, error) {
	needs := p.Decision.Action == guard.ActionAsk
	// The arguments as the program gave them, which are what it shows a person.
	if (needs || c.req.Approval != "") && len(c.req.Args) > 0 {
		if err := guard.CheckRepeatedKeys(c.req.Args); err != nil {
			return engine.Confirmation{}, failed(c.server.cfg.Name, "the arguments cannot be approved: "+err.Error(),
				"give each key once", ErrInvalidArgs)
		}
	}
	if !needs {
		return engine.Confirmation{}, nil
	}
	args, err := c.canonical(p.Args)
	if err != nil {
		return engine.Confirmation{}, err
	}
	subject := guard.Subject{
		Caller: c.req.Caller, Tool: c.id(), Hash: p.Hash, Tier: p.Tier, Args: args,
	}
	reason := p.Decision.Reason
	if c.req.Approval != "" {
		err := c.h.confirm.Redeem(c.req.Approval, subject)
		if err == nil {
			c.record.Approved = true
			return engine.Confirmation{Approved: true}, nil
		}
		reason += " (the approval given cannot be used: " + err.Error() + ")"
	}
	state, err := c.h.confirm.Mint(subject)
	if err != nil {
		return engine.Confirmation{}, err
	}
	def := c.entry.def
	entries, _ := c.server.list()
	if e := entries[c.record.Tool]; e != nil && e.hash == p.Hash {
		def = e.def
	}
	return engine.Confirmation{}, &ApprovalError{
		Server:   c.server.cfg.Name,
		Tool:     c.server.tool(def, c.record.Tier, c.record.TierSource, p.Hash),
		Reason:   reason,
		Rule:     c.record.Rule,
		Unlisted: c.unlisted,
		State:    state,
		Expires:  time.Now().Add(approvalTTL).Truncate(time.Second),
	}
}

func (c *call) id() string { return catalog.CanonicalToolID(c.server.cfg.Name, c.record.Tool) }

// callError is err as the failure of this call.
func (c *call) callError(sent bool, err error) *CallError {
	out := &CallError{ID: c.id(), Server: c.server.cfg.Name, Sent: sent, Err: err}
	var failure *ServerError
	if errors.As(err, &failure) {
		out.Cause, out.HTTPStatus = failure.Cause, failure.HTTPStatus
	}
	return out
}

// unchanged runs once the call holds its slot, which may have taken long: what
// is sent must still be what the policy saw.
func (c *call) unchanged(ctx context.Context, up *pool.Upstream, a engine.Allowed) error {
	name, tool := c.server.cfg.Name, c.record.Tool
	// Reads the list again only if it may be old, by the pool's one rule.
	if err := c.server.link.freshen(ctx, up); err != nil {
		return c.h.unusable(ctx, c.server, err)
	}
	now := c.h.server(name)
	if err := c.server.gone(now); err != nil {
		return err
	}
	if by := now.link.hidden(tool); by != "" {
		return hiddenTool(name, tool, by)
	}
	entries, _ := now.list()
	e := entries[tool]
	if e == nil || !a.Holds(catalog.Classification{Tier: guard.Tier(e.tier), Source: catalog.TierSource(e.source), Hash: e.hash}) {
		return toolChanged(name, tool)
	}
	return nil
}

// send makes the request. It makes it again only when the server said it did
// not run it, because the session was gone.
func (c *call) send(ctx context.Context, up *pool.Upstream, a engine.Allowed) (*mcp.CallToolResult, bool, error) {
	args, err := c.canonical(a.Args)
	if err != nil {
		return nil, false, c.callError(false, err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.server.link.limits.Call)
	defer cancel()

	opts := pool.CallOptions{Before: func() error { return c.unchanged(ctx, up, a) }}
	if progress := c.req.Progress; progress != nil {
		opts.Progress = func(_ context.Context, u pool.ProgressUpdate) {
			if c.h.background.add("progress") {
				defer c.h.background.done("progress")
			}
			progress(&mcp.ProgressNotificationParams{Progress: u.Progress, Total: u.Total, Message: u.Message})
		}
	}
	for try := 0; ; try++ {
		at := &attempt{}
		var res *mcp.CallToolResult
		goroutine.Do(context.WithValue(ctx, attemptKey{}, at), func(ctx context.Context) {
			res, err = up.CallToolWithOptions(ctx, c.record.Tool, args, opts)
		})
		if err != nil && try == 0 && at.sessionLost() && ctx.Err() == nil {
			if fresh, connectErr := c.h.connect(ctx, c.server.link); connectErr == nil {
				up = fresh
				continue
			}
		}
		var unsent *ServerError
		if errors.As(err, &unsent) { // from unchanged: the hub's own, never go-sdk's
			return nil, false, c.callError(false, unsent)
		}
		if err != nil {
			sent, cause := c.sendFailure(ctx, at, err)
			if !sent && c.h.ctx.Err() == nil && ctx.Err() == nil {
				if gone := c.server.gone(c.h.server(c.server.cfg.Name), err); gone != nil {
					cause = gone
				}
			}
			c.record.Sent = sent
			return nil, false, c.callError(sent, cause)
		}
		c.record.Sent = true
		if res.NeedsInput() || res.InputRequests != nil || res.RequestState != "" {
			return nil, false, c.callError(true, failed(c.server.cfg.Name,
				"it asked for input, which the hub cannot relay", "use a tool that needs none", ErrNeedsInput))
		}
		return res, false, nil
	}
}

// sendFailure says whether the server may have run the call, and why it failed.
func (c *call) sendFailure(ctx context.Context, a *attempt, err error) (sent bool, cause error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	name := c.server.cfg.Name
	why, code := causeOf(err, a.err, a.status)
	as := func(why Cause, what, next string, causes ...error) *ServerError {
		e := failed(name, what, next, append(causes, err)...)
		e.Cause, e.HTTPStatus = why, code
		return e
	}
	notSent := func(why Cause, what, next string, causes ...error) (bool, error) {
		return false, as(why, what, next, causes...)
	}
	// Whether the server ran it is unknown, unless the request never left.
	lost := func(why Cause, what string, causes ...error) (bool, error) {
		// Not sent also where the answer refused the call, whatever ended it then.
		if !core.Sent(a.posted, a.status, a.session) {
			return notSent(why, what, "call again later", causes...)
		}
		return true, as(why, what, "it may have run: check before calling again", append(causes, ErrNoAnswer)...)
	}
	const signIn = "sign in to it and call again"
	var (
		rpc      *jsonrpc.Error
		tokenErr *tokenError
	)
	switch {
	case c.h.ctx.Err() != nil:
		return lost(CauseClosed, "the hub closed before it answered", ErrClosed)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return lost(CauseTimeout, "the call ran out of time", context.DeadlineExceeded)
	case ctx.Err() != nil:
		return lost("", "the call was cancelled", context.Canceled)
	case errors.As(err, &tokenErr) && errors.Is(err, ErrUnavailable):
		return notSent("", "no access token can be had now", "call again later")
	case errors.As(err, &tokenErr), a.status == http.StatusUnauthorized, a.scope:
		return notSent(CauseSignIn, "sign-in required", signIn, ErrSignInRequired)
	case a.status == http.StatusForbidden:
		return notSent(CauseForbidden, "it refuses this account (HTTP 403)", "ask its owner for access", ErrServer)
	case a.status == http.StatusNotFound && a.session:
		return notSent(CauseHTTP, "it lost the session", "call again later", ErrUnavailable)
	case errors.Is(err, pool.ErrResponseTooLarge):
		return lost(CauseTooLarge, "its answer is over the size limit", ErrTooLarge)
	case errors.Is(err, auth.ErrAuthRequired):
		return notSent(CauseSignIn, "sign-in required", signIn, ErrSignInRequired)
	case errors.Is(err, pool.ErrPoolClosed):
		return lost(CauseClosed, "its connection was closed", ErrUnavailable)
	case a.status/100 == 2 && errors.As(err, &rpc) && fromServer(rpc):
		code = 0 // the server's own answer, not a failing one
		causes := []error{ErrServer}
		if rpc.Code == jsonrpc.CodeInvalidParams {
			causes = append(causes, ErrInvalidArgs)
		}
		return true, as("", "it answered with JSON-RPC error "+strconv.FormatInt(rpc.Code, 10),
			"correct the call, or see the server's error", causes...)
	case !a.posted:
		return notSent(why, "it cannot be reached", "call again later", ErrUnavailable)
	default:
		return lost(why, "the connection failed before it answered")
	}
}

// fromServer is false for the codes go-sdk gives its own failures.
func fromServer(e *jsonrpc.Error) bool {
	switch e.Code {
	case -32001, -32003, -32004, -32005:
		return false
	}
	return true
}

// explain turns what engine.Run returned into the package's errors.
func (c *call) explain(ctx context.Context, err error) error {
	var (
		refusal *engine.Refusal
		failure *engine.Failure
		callErr *CallError
		ask     *ApprovalError
	)
	name, tool := c.server.cfg.Name, c.record.Tool
	switch {
	case errors.As(err, &callErr), errors.As(err, &ask), errors.Is(err, ErrInvalidArgs):
		return err
	case errors.As(err, &refusal):
		switch {
		case ctx.Err() != nil:
			return c.h.unusable(ctx, c.server, ctx.Err())
		case c.changed || refusal.Kind == engine.Changed:
			return toolChanged(name, tool)
		case refusal.Kind == engine.BadArgs:
			return failed(name, refusal.Reason, "correct the arguments", ErrInvalidArgs)
		case refusal.Kind == engine.NotFound:
			return unknownTool(name, refusal.Reason)
		case refusal.Kind == engine.Denied:
			return &RefusedError{ID: c.id(), Server: name, Reason: refusal.Reason, Rule: c.record.Rule}
		default:
			return failed(name, refusal.Reason, "report this as a bug", refusal)
		}
	case errors.As(err, &failure):
		return c.callError(false, c.h.unusable(ctx, c.server, failure.Err))
	default:
		return err
	}
}

// gone says that SetServers removed s or gave it other settings, and is nil
// while now, the server of that name, has the connection of s. It comes before
// any other reason for a call that was not sent: what a closed connection
// answers depends on the moment.
func (s *server) gone(now *server, causes ...error) error {
	var e *ServerError
	switch {
	case now == nil:
		e = failed(s.cfg.Name, "it was removed", "search for the tool again", append(causes, ErrUnknownTool)...)
	case now.link != s.link:
		e = failed(s.cfg.Name, "its settings were replaced", "call again", append(causes, ErrUnavailable)...)
	default:
		return nil
	}
	e.Cause = CauseClosed
	return e
}

// unusable words why a server could not be connected to or listed. Nothing of
// the call was sent.
func (h *Hub) unusable(ctx context.Context, s *server, err error) error {
	name, l := s.cfg.Name, s.link
	as := func(cause Cause, what, next string, causes ...error) error {
		e := failed(name, what, next, causes...)
		e.Cause = cause
		return e
	}
	gone := s.gone(h.server(name), err)
	switch {
	case h.ctx.Err() != nil, errors.Is(err, pool.ErrPoolClosed) && h.isClosed():
		return as(CauseClosed, "its connection was closed", "call again, on a new hub if this one is closed", ErrClosed, err)
	case ctx.Err() != nil:
		return as("", "the call ended before the server was ready", "call again", ctx.Err())
	case gone != nil:
		return gone
	}
	code, wire := l.wire.last()
	cause, code := causeOf(err, wire, code)
	l.mu.Lock()
	if l.failure != nil {
		cause, code = l.cause, l.code
	}
	l.mu.Unlock()
	_, reason := describe(cause, code)
	next, sentinel := "call again later", ErrUnavailable
	switch cause {
	case CauseSignIn:
		next, sentinel = "sign in to it and call again", ErrSignInRequired
	case CauseTooLarge:
		next, sentinel = "raise Limits.ResponseBytes or fix the server", ErrTooLarge
	}
	e := failed(name, reason, next, sentinel, err)
	e.Cause, e.HTTPStatus = cause, code
	return e
}
