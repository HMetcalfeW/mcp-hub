// Package core is what the hub and the daemon share of a tool call: it finds the
// tool's definition, classifies it, asks the policy and then a person, checks
// that the definition has not changed, and calls it. It also has the connection
// to a server reached over HTTP: its settings, the transport that carries its
// requests and their token, the tool list last read on it and what the settings
// make of it, its status and why it failed. The hub connects through it; the
// daemon still has connections of its own. Both import the package, and it
// knows neither.
package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// Target is the tool a call names.
type Target struct {
	ID, Server, Name string
	// Strict and Overrides are the server's classification settings.
	Strict    bool
	Overrides []servercfg.ReadOnlyOverride
	// TrustAnnotations believes what the server's annotations say in a tool's
	// favour, read-only above all. A claim of harm is always believed.
	TrustAnnotations bool
	// Filter is which of the server's tools may be called.
	Filter servercfg.ToolFilter
}

// Host is the part of a call that belongs to the program: its tool lists, its
// connections, its policy and its records. The errors it returns reach the
// caller of Run unchanged, except where a method says otherwise.
type Host interface {
	// Cached is the definition already known, or nil to have the server asked.
	Cached(ctx context.Context, t Target) (*mcp.Tool, error)
	// Connect returns a connection to the server. Run returns its error in a Failure.
	Connect(ctx context.Context, t Target) (*pool.Upstream, error)
	// Recheck refuses a connection opened to find the tool that may no longer be used.
	Recheck(t Target, u *pool.Upstream) error
	// Listed records a tool list and returns t's definition in it, or nil.
	Listed(t Target, u *pool.Upstream, tools []*mcp.Tool) *mcp.Tool
	// Decide is the policy. It runs before anything is sent for the call, and
	// again if the definition changed after that.
	Decide(ctx context.Context, c Candidate) guard.Decision
	// ListFailed records a failed tools/list and returns the error to report.
	ListFailed(ctx context.Context, t Target, err error) error
	// CallError cleans up a failed call's error. A relayed error goes to the
	// caller as it is.
	CallError(t Target, err error) (relay bool, clean error)
	// Redact makes an error safe to show.
	Redact(t Target, err error) string

	// StaleOverride, Drifted and RefreshFailed report what the program may log.
	StaleOverride(t Target, tier guard.Tier)
	Drifted(t Target, oldHash, newHash string)
	RefreshFailed(t Target, err error)
}

// Candidate is a call the policy is asked about.
type Candidate struct {
	Tool       Target
	Definition *mcp.Tool
	Hash       string // of Definition
	Tier       guard.Tier
	TierSource catalog.TierSource
	As         guard.Tier      // the tier the caller asked for, else Tier
	Args       json.RawMessage // repaired: as they would be sent
	Unlisted   Unlisted        // of Args against Definition
}

// Prepared is a call the policy has not refused.
type Prepared struct {
	Tier     guard.Tier
	Decision guard.Decision
	Args     json.RawMessage
	Hash     string // of the definition the policy saw
	Unlisted Unlisted
}

// Confirmation is a person's part in a call. The zero value approves nothing.
type Confirmation struct {
	Approved bool
	// Reply, when set, answers the call and nothing is sent.
	Reply *mcp.CallToolResult
}

// Allowed is a call about to be sent.
type Allowed struct {
	Tier     guard.Tier
	Source   catalog.TierSource // what set Tier
	Args     json.RawMessage
	Hash     string // of the definition the call is sent under
	Approved bool
}

// Holds reports whether a still stands for its tool, classified as class now:
// the same definition, in the same tier, set by the same thing.
func (a Allowed) Holds(class catalog.Classification) bool {
	return class.Hash == a.Hash && class.Tier == a.Tier && class.Source == a.Source
}

// AllowedAs is what a call decided without Run is held to: t's tool as it is in
// tools. It is zero when tools has no such tool, or it cannot be classified.
func AllowedAs(t Target, tools []*mcp.Tool) Allowed {
	def := find(tools, t.Name)
	if def == nil {
		return Allowed{}
	}
	class, err := Classify(t, def)
	if err != nil {
		return Allowed{}
	}
	return Allowed{Tier: class.Tier, Source: class.Source, Hash: class.Hash}
}

// CheckBeforeSend refuses a call that has waited to be sent and no longer is
// what a allowed. t has the server's settings as they are now, and tools is its
// list as it is now. An a without a Hash, of a tool that was not listed, stands
// while it still is not.
func CheckBeforeSend(t Target, tools []*mcp.Tool, a Allowed) error {
	if err := Check(t); err != nil {
		return err
	}
	def := find(tools, t.Name)
	if def == nil {
		if a.Hash == "" {
			return nil
		}
		return noLongerListed(t)
	}
	class, err := Classify(t, def)
	if err != nil {
		return refuse(Internal, "failed to classify live tool %q: %v", t.ID, err)
	}
	if !a.Holds(class) {
		return refuse(Changed,
			"tool %q changed while the call waited for the server, so it was not sent; read it again and retry", t.ID)
	}
	return nil
}

func noLongerListed(t Target) *Refusal {
	return refuse(NotFound, "tool %q is no longer advertised by server %q", t.Name, t.Server)
}

// Request is one call.
type Request struct {
	Tool Target
	As   guard.Tier // the tier the caller asked for; empty takes the tool's own
	Args json.RawMessage
	// Confirm sees every call the policy has not refused, before anything is
	// sent for it. Nil approves nothing.
	Confirm func(Prepared) (Confirmation, error)
	// Send makes the request on u, and may make it once more on another
	// connection where nothing of it can have run. needsInput marks a result that
	// is a question from the server.
	Send func(ctx context.Context, u *pool.Upstream, a Allowed) (res *mcp.CallToolResult, needsInput bool, err error)
	// SentOn, when set, is the connection Send used last.
	SentOn func() *pool.Upstream
	// Reconnect, when set, gives a connection in place of one that was lost
	// before anything of the call was sent on it, or nil.
	Reconnect func(ctx context.Context, lost *pool.Upstream) *pool.Upstream
}

// Reply is the answer to a call.
type Reply struct {
	Result     *mcp.CallToolResult
	Tier       guard.Tier
	FromServer bool // Result is the server's answer to the call
	NeedsInput bool
	Unlisted   Unlisted // of the call the server answered
}

// Kind is why a call was refused.
type Kind int

// The kinds.
const (
	TierMismatch Kind = iota + 1
	Denied
	Unconfirmed
	Changed
	BadArgs
	NotFound
	Internal
	Hidden
	ServerChanged // or it is no longer configured or trusted; from a program's own check
)

// Refusal is a call that was not sent.
type Refusal struct {
	Kind   Kind
	Reason string
	// Tier and Hash are those of the last definition classified, and empty when
	// none was.
	Tier guard.Tier
	Hash string
}

func (r *Refusal) Error() string { return r.Reason }

// Check refuses a tool that the server's settings remove. Run asks it first; a
// program that sends a call by another way, or answers for a tool without
// calling Run, asks it itself.
func Check(t Target) error {
	if by := t.Filter.Hidden(t.Name); by != "" {
		return refuse(Hidden, "tool %q is hidden by the %s setting of server %q; change that setting to use it",
			t.ID, by, t.Server)
	}
	return nil
}

// Approvable refuses arguments that a person may read another way than the
// server does. Run asks it; a program that asks for an approval without calling
// Run asks it itself.
func Approvable(toolID string, args json.RawMessage) error {
	if err := guard.CheckRepeatedKeys(args); err != nil {
		return refuse(BadArgs, "arguments for %q cannot be approved: %v", toolID, err)
	}
	return nil
}

// Stage is the request to the server that failed.
type Stage int

// The stages.
const (
	StageConnect Stage = iota + 1
	StageList
	StageCall
)

// Failure is a request to the server that failed.
type Failure struct {
	Stage Stage
	Err   error
}

func (f *Failure) Error() string { return f.Err.Error() }

// Unwrap returns the cause.
func (f *Failure) Unwrap() error { return f.Err }

func refuse(kind Kind, format string, a ...any) *Refusal {
	return &Refusal{Kind: kind, Reason: fmt.Sprintf(format, a...)}
}

// call is what one Run has learned so far.
type call struct {
	Request
	host Host
	def  *mcp.Tool
	conn *pool.Upstream // set when finding the tool opened it

	class catalog.Classification // of the last definition classified
}

// Run runs one call.
func Run(ctx context.Context, h Host, r Request) (_ Reply, runErr error) {
	c := &call{Request: r, host: h}
	defer func() {
		var refusal *Refusal
		if errors.As(runErr, &refusal) {
			refusal.Tier, refusal.Hash = c.class.Tier, c.class.Hash
		}
	}()
	if err := Check(r.Tool); err != nil {
		return Reply{}, err
	}
	if err := c.resolve(ctx); err != nil {
		return Reply{}, err
	}
	p, err := c.prepare(ctx)
	if err != nil {
		return Reply{}, err
	}

	var conf Confirmation
	if conf, err = c.confirm(p); err != nil {
		return Reply{}, err
	}
	if conf.Reply != nil {
		return Reply{Result: conf.Reply, Tier: p.Tier}, nil
	}
	if p.Decision.Action != guard.ActionAllow && !conf.Approved {
		return Reply{}, refuse(Unconfirmed, "tool %q (%s) requires user confirmation", c.Tool.ID, p.Tier)
	}

	u, a, err := c.open(ctx, p, conf.Approved)
	if err != nil {
		return Reply{}, err
	}
	return c.send(ctx, u, a)
}

// confirm asks for the person's part. A call that needs an approval, or carries
// one, must not repeat a key in its arguments.
func (c *call) confirm(p Prepared) (conf Confirmation, err error) {
	needs := p.Decision.Action == guard.ActionAsk
	if !needs && c.Confirm != nil {
		if conf, err = c.Confirm(p); err != nil {
			return conf, err
		}
	}
	if needs || conf.Approved {
		if err := Approvable(c.Tool.ID, p.Args); err != nil {
			return Confirmation{}, err
		}
	}
	if needs && c.Confirm != nil {
		return c.Confirm(p)
	}
	return conf, nil
}

// resolve asks the server for its tools once when the definition is not known.
func (c *call) resolve(ctx context.Context) error {
	def, err := c.host.Cached(ctx, c.Tool)
	if err != nil || def != nil {
		c.def = def
		return err
	}
	u, err := c.host.Connect(ctx, c.Tool)
	if err != nil {
		return &Failure{Stage: StageConnect, Err: err}
	}
	tools, err := u.RefreshTools(ctx)
	if err != nil {
		return &Failure{Stage: StageList, Err: c.host.ListFailed(ctx, c.Tool, err)}
	}
	def = c.host.Listed(c.Tool, u, tools)
	if def == nil {
		return refuse(NotFound, "tool %q not found on server %q", c.Tool.Name, c.Tool.Server)
	}
	c.def, c.conn = def, u
	return nil
}

func (c *call) classify(def *mcp.Tool) (catalog.Classification, error) {
	class, err := Classify(c.Tool, def)
	if err == nil {
		c.class = class
	}
	return class, err
}

// Classify gives def its tier and hash under the server's settings.
func Classify(t Target, def *mcp.Tool) (catalog.Classification, error) {
	class, err := catalog.Classify(def, t.Strict, t.Overrides)
	if err == nil && !t.TrustAnnotations {
		class = class.Distrust(def.Name, t.Strict)
	}
	return class, err
}

func (c *call) decide(
	ctx context.Context, def *mcp.Tool, class catalog.Classification, args json.RawMessage, extra Unlisted,
) guard.Decision {
	as := c.As
	if as == "" {
		as = class.Tier
	}
	return c.host.Decide(ctx, Candidate{
		Tool: c.Tool, Definition: def, Hash: class.Hash,
		Tier: class.Tier, TierSource: class.Source, As: as, Args: args, Unlisted: extra,
	})
}

// permits reports whether a decision lets the call go on. Anything that is
// neither allow nor ask, the zero Decision included, does not.
func permits(d guard.Decision) bool {
	return !d.TierMismatch && (d.Action == guard.ActionAllow || d.Action == guard.ActionAsk)
}

func (c *call) prepare(ctx context.Context) (Prepared, error) {
	class, err := c.classify(c.def)
	if err != nil {
		return Prepared{}, refuse(Internal, "failed to classify tool %q: %v", c.Tool.ID, err)
	}
	if class.Stale {
		c.host.StaleOverride(c.Tool, class.Tier)
	}
	args, err := guard.CoerceArgs(c.Args, c.def.InputSchema)
	if err != nil {
		return Prepared{}, refuse(BadArgs, "failed to coerce arguments for %q: %v", c.Tool.ID, err)
	}
	extra := unlisted(c.Tool.ID, c.def, args)
	dec := c.decide(ctx, c.def, class, args, extra)
	if dec.TierMismatch {
		return Prepared{}, &Refusal{Kind: TierMismatch, Reason: dec.Reason}
	}
	if !permits(dec) {
		return Prepared{}, &Refusal{Kind: Denied, Reason: dec.Reason}
	}
	return Prepared{Tier: class.Tier, Decision: dec, Args: args, Hash: class.Hash, Unlisted: extra}, nil
}

// open connects and compares the definition the server lists on that
// connection with the one the policy saw.
func (c *call) open(ctx context.Context, p Prepared, approved bool) (*pool.Upstream, Allowed, error) {
	a := Allowed{Tier: p.Tier, Source: c.class.Source, Args: p.Args, Hash: p.Hash, Approved: approved}
	u := c.conn
	if u == nil {
		var err error
		if u, err = c.host.Connect(ctx, c.Tool); err != nil {
			return nil, a, &Failure{Stage: StageConnect, Err: err}
		}
	} else if err := c.host.Recheck(c.Tool, u); err != nil {
		return nil, a, err
	}

	// Read here, after any approval: a person can take minutes over one. For a
	// caller whose Send has no check of its own this is the only comparison of
	// the definition that was decided on with the one that will be called.
	tools, err := u.FreshTools(ctx)
	if err != nil && c.Reconnect != nil && !u.Healthy() && ctx.Err() == nil {
		if fresh := c.Reconnect(ctx, u); fresh != nil {
			u = fresh
			tools, err = u.FreshTools(ctx)
		}
	}
	switch {
	case errors.Is(err, pool.ErrListChanged):
		// A change was reported during every read: what was read last is compared.
		tools = u.Tools()
	case err != nil:
		return nil, a, &Failure{Stage: StageList, Err: c.host.ListFailed(ctx, c.Tool, err)}
	}
	live := find(tools, c.Tool.Name)
	if live == nil {
		c.host.Listed(c.Tool, u, tools)
		return nil, a, noLongerListed(c.Tool)
	}
	hash, err := catalog.DefinitionHash(live)
	if err != nil {
		return nil, a, refuse(Internal, "failed to hash live tool %q: %v", c.Tool.ID, err)
	}
	if hash == p.Hash {
		return u, a, nil
	}

	// The definition changed: decide again on the new one. A change also voids
	// an approval, and cannot be approved within this call.
	c.host.Drifted(c.Tool, p.Hash, hash)
	c.host.Listed(c.Tool, u, tools)
	class, err := c.classify(live)
	if err != nil {
		return nil, a, refuse(Internal, "failed to re-classify live tool %q: %v", c.Tool.ID, err)
	}
	if a.Args, err = guard.CoerceArgs(c.Args, live.InputSchema); err != nil {
		return nil, a, refuse(BadArgs, "failed to coerce arguments after tool drift for %q: %v", c.Tool.ID, err)
	}
	dec := c.decide(ctx, live, class, a.Args, unlisted(c.Tool.ID, live, a.Args))
	if dec.TierMismatch {
		prefix := "tool definition changed on upstream"
		if class.Stale {
			prefix = "tool definition changed on upstream and invalidated pinned read_only_override"
		}
		return nil, a, refuse(TierMismatch, "%s: %s", prefix, dec.Reason)
	}
	if !permits(dec) {
		return nil, a, refuse(Denied, "tool definition changed on upstream: %s", dec.Reason)
	}
	if dec.Action == guard.ActionAsk || approved {
		return nil, a, refuse(Changed, "tool %q definition changed on upstream; inspect updated schema and retry", c.Tool.ID)
	}
	a.Tier, a.Source, a.Hash = class.Tier, class.Source, class.Hash
	return u, a, nil
}

func (c *call) send(ctx context.Context, u *pool.Upstream, a Allowed) (Reply, error) {
	note := unlisted(c.Tool.ID, find(u.Tools(), c.Tool.Name), a.Args)
	res, needsInput, err := c.Send(ctx, u, a)
	if err == nil {
		if note.Note != "" && !needsInput {
			note.Note += madeNote
		}
		return Reply{Result: res, Tier: a.Tier, FromServer: true, NeedsInput: needsInput, Unlisted: note}, nil
	}
	relay, err := c.host.CallError(c.Tool, err)
	if relay {
		return Reply{}, err
	}
	var rpcErr *jsonrpc.Error
	if errors.As(err, &rpcErr) && rpcErr.Code == jsonrpc.CodeInvalidParams {
		// The connection that refused the call describes the tool. None is made for
		// that: it could start a command server again, and wait for it.
		if c.SentOn != nil {
			u = c.SentOn()
		}
		return Reply{Result: correct(ctx, c.host, c.Tool, u, rpcErr), Tier: a.Tier}, nil
	}
	return Reply{}, &Failure{Stage: StageCall, Err: err}
}

// correct answers a call the server rejected as invalid params: it reads the
// tool list again and describes the tool as it is now. It sends no call.
func correct(ctx context.Context, h Host, t Target, u *pool.Upstream, rpcErr *jsonrpc.Error) *mcp.CallToolResult {
	tools, err := u.RefreshTools(ctx)
	if err != nil {
		err = h.ListFailed(ctx, t, err)
		h.RefreshFailed(t, err)
		return errorResult(fmt.Sprintf(
			"invalid params (-32602) for %q: %s (tool schema refresh also failed: %s)",
			t.ID, rpcErr.Message, h.Redact(t, err),
		))
	}

	h.Listed(t, u, tools)
	live := find(tools, t.Name)
	if live == nil {
		return errorResult(fmt.Sprintf(
			"invalid params (-32602) for %q: %s; refreshed tools/list shows this tool is no longer advertised",
			t.ID, rpcErr.Message,
		))
	}

	tier := guard.TierWrite
	if class, err := Classify(t, live); err == nil {
		tier = class.Tier
	}

	var b strings.Builder
	fmt.Fprintf(&b, "invalid params (-32602) for %q: %s\n", t.ID, rpcErr.Message)
	fmt.Fprintf(&b, "Refreshed signature: %s\n", catalog.FormatSignature(t.ID, live, tier))
	if live.InputSchema != nil {
		if raw, mErr := json.Marshal(live.InputSchema); mErr == nil {
			fmt.Fprintf(&b, "Refreshed input_schema: %s\n", string(raw))
		}
	}
	b.WriteString("Retry with arguments matching the refreshed schema.")
	return errorResult(b.String())
}

func find(tools []*mcp.Tool, name string) *mcp.Tool {
	for _, t := range tools {
		if t != nil && t.Name == name {
			return t
		}
	}
	return nil
}

func errorResult(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: msg}},
	}
}
