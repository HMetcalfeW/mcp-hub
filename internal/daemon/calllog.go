package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// The doors a tool call comes in by.
const (
	doorMeta        = "meta"
	doorHTTP        = "http"
	doorPassthrough = "passthrough"
)

// The outcomes of a call, in the words of hub.Outcome.
const (
	outcomeOK          = "ok"
	outcomeToolError   = "tool_error"
	outcomeRefused     = "refused"
	outcomeAsked       = "asked"
	outcomeUnavailable = "unavailable"
	outcomeSignIn      = "sign_in_required"
	outcomeTimeout     = "timeout"
	outcomeCancelled   = "cancelled"
	outcomeFailed      = "failed"
)

// Why a call was refused, in the hub's own words: a refusal's message may quote
// what the caller sent.
const (
	reasonBadRequest   = "the request is not valid"
	reasonContinuation = "the continuation is not valid"
	reasonCannotAsk    = "this client cannot ask the person"
)

var refusalReasons = map[core.Kind]string{
	core.TierMismatch:  "the tool is of another tier than the one called",
	core.Denied:        "the policy denies it",
	core.Unconfirmed:   "it was not confirmed",
	core.Changed:       "the tool's definition changed",
	core.BadArgs:       "the arguments do not fit the tool",
	core.NotFound:      "the server has no such tool",
	core.Hidden:        "the server's settings hide the tool",
	core.ServerChanged: "the server's configuration changed or is no longer trusted",
}

// targetRefusal is why lookupServerForTool refused.
func targetRefusal(err *toolCallError) string {
	if err.status == http.StatusForbidden {
		return "the server is not trusted"
	}
	return "the id names no available server"
}

// whyNotApproved is why a call that needed approval got none.
func whyNotApproved(req *mcp.CallToolRequest, inResp mcp.InputResponseMap) string {
	if !guard.SupportsFormElicitation(req) {
		return reasonCannotAsk
	}
	for _, r := range inResp {
		if e, ok := r.(*mcp.ElicitResult); ok && (e.Action != "accept" || e.Content["confirm"] != true) {
			return "the person declined"
		}
	}
	return "the approval was not accepted"
}

// maxLoggedName bounds a name the caller chose.
const maxLoggedName = 128

// callRecord is the one log line of one tool call. It holds names and the hub's
// own words only: never arguments, results, tokens, addresses or a server's text.
type callRecord struct {
	door, server, tool     string
	outcome, cause         string
	status                 int
	tier, policy           string
	rule, reason           string
	argsBytes, resultBytes int
	started                time.Time

	connect *pool.Trace // of what came before the call
	call    *pool.Trace // of the call; nil until it is handed to the connection
	stdio   bool        // the server has no HTTP requests to trace
}

// newCallRecord starts the line for a call, and returns the context that traces
// its requests. Write it with d.logCall.
func newCallRecord(ctx context.Context, door, toolID string, args json.RawMessage) (context.Context, *callRecord) {
	r := &callRecord{
		door: door, tool: clip(toolID),
		argsBytes: len(args), started: time.Now(),
	}
	ctx, r.connect = pool.WithTrace(ctx)
	return ctx, r
}

// notInName is what no server or tool name has in it.
var notInName = regexp.MustCompile(`[^A-Za-z0-9_./-]`)

// clip is a name as it is logged. A caller chooses it, so other text put in its
// place is not repeated.
func clip(s string) string {
	if notInName.MatchString(s) {
		return "(other)"
	}
	if len(s) > maxLoggedName {
		return s[:maxLoggedName]
	}
	return s
}

func (r *callRecord) named(server, tool string) {
	r.server, r.tool = clip(server), clip(tool)
}

// sending returns the context to hand the call to the connection with.
func (r *callRecord) sending(ctx context.Context) context.Context {
	ctx, r.call = pool.WithTrace(ctx)
	return ctx
}

func (r *callRecord) refuse(reason string) {
	r.outcome, r.reason = outcomeRefused, reason
}

// result records what the server answered.
func (r *callRecord) result(res *mcp.CallToolResult, needsInput bool) {
	switch {
	case needsInput:
		r.outcome, r.reason = outcomeAsked, "the server asks a question"
	case res != nil && res.IsError:
		r.outcome = outcomeToolError
	default:
		r.outcome = outcomeOK
	}
}

// logBadRequest writes the line of a call that is refused as it arrives.
func (d *Daemon) logBadRequest(ctx context.Context, door, toolID string) {
	_, r := newCallRecord(ctx, door, toolID, nil)
	r.refuse(reasonBadRequest)
	d.logCall(r)
}

// logRejectedCall records a tools/call that is refused before its tool runs.
func (d *Daemon) logRejectedCall(ctx context.Context, req mcp.Request) {
	if rec, ok := ctx.Value(callRecordKey{}).(*callRecord); ok { // passthrough's
		rec.refuse(reasonBadRequest)
		return
	}
	call, ok := req.(*mcp.CallToolRequest)
	if !ok || call.Params == nil {
		return
	}
	switch call.Params.Name {
	case metaToolCallRead, metaToolCallWrite, metaToolCallDestructive:
		var in metaCallInput
		_ = json.Unmarshal(call.Params.Arguments, &in) // the line has no id then
		d.logBadRequest(ctx, doorMeta, strings.TrimSpace(in.ID))
	}
}

// failed records a request to the server that did not succeed. ctx is the
// call's, and unready says nothing of the call had been handed over.
func (r *callRecord) failed(ctx context.Context, err error, unready bool) {
	trace := r.connect
	if r.call != nil && !unready {
		trace = r.call
	}
	posted, status, wire := pool.TraceOf(err, trace).Result()
	if errors.Is(err, auth.ErrLater) {
		status = 0 // of a refused token: that it cannot be refreshed now is why
	}
	cause, status := failure.CauseOf(err, wire, status)
	switch {
	case cause == "protocol" && !unready: // the server's own answer to the call
		cause = ""
	case cause == "network" && wire == nil: // no request failed
		cause = ""
	}
	if status < http.StatusMultipleChoices {
		status = 0 // the line has none of a success
	}
	r.cause, r.status = cause, status
	var rpc *mrtrProtocolError
	if errors.As(err, &rpc) && rpc.continuation {
		r.refuse(reasonContinuation)
		return
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		r.outcome, r.cause = outcomeTimeout, "timeout"
	case ctx.Err() != nil:
		r.outcome, r.cause = outcomeCancelled, ""
	case errors.Is(err, auth.ErrAuthRequired):
		r.outcome = outcomeSignIn
	// The server ran nothing. A session that another request found gone says
	// that only of a call which was not sent.
	case unready, errors.Is(err, pool.ErrSessionReset) && !failure.Sent(posted, status, true):
		r.outcome = outcomeUnavailable
	default:
		r.outcome = outcomeFailed
	}
}

// engineError records what core.Run returned. An outcome that is recorded
// already, by what asked for approval, stands.
func (r *callRecord) engineError(ctx context.Context, err error) {
	var (
		failure *core.Failure
		refusal *core.Refusal
		worded  *toolCallError
	)
	if errors.As(err, &refusal) && refusal.Tier != "" {
		r.tier = string(refusal.Tier)
	}
	switch {
	case r.outcome != "":
	case refusal != nil && refusal.Kind == core.Internal:
		r.outcome, r.reason = outcomeFailed, "the definition could not be read"
	case refusal != nil:
		r.refuse(refusalReasons[refusal.Kind])
	case errors.As(err, &failure):
		unready := failure.Stage != core.StageCall
		if unready {
			r.call = nil // it is set where the list is read again as the call is about to go
		}
		r.failed(ctx, failure.Err, unready)
	case errors.As(err, &worded):
		switch worded.status {
		case http.StatusUnauthorized:
			r.outcome, r.cause = outcomeSignIn, "sign_in"
		case http.StatusForbidden:
			r.refuse("the server is not trusted")
		default:
			r.outcome = outcomeUnavailable
		}
	default:
		r.failed(ctx, err, r.call == nil)
	}
}

// decided records an answer of the policy. A host asked outside a call has no
// record.
func (r *callRecord) decided(tier guard.Tier, dec guard.Decision) {
	if r == nil {
		return
	}
	r.tier, r.policy, r.rule = string(tier), string(dec.Action), dec.Rule
}

// wasSent says whether the server may have run the call, by what the call's own
// requests met. It is false until the call is handed to the connection.
func (r *callRecord) wasSent() bool {
	if r.call == nil {
		return false
	}
	posted, status, _ := r.call.Result()
	// The daemon's trace does not say whether the request named a session, so any
	// 404 counts as a session that is gone.
	return r.stdio || failure.Sent(posted, status, true)
}

// logCall writes the line.
func (d *Daemon) logCall(r *callRecord) {
	if r.outcome == "" { // a panic
		r.outcome, r.reason = outcomeFailed, "the call did not finish"
	}
	attrs := []any{
		"door", r.door, "server", r.server, "tool", r.tool,
		"outcome", r.outcome, "sent", r.outcome != outcomeRefused && r.wasSent(),
		"duration_ms", time.Since(r.started).Milliseconds(),
		"args_bytes", r.argsBytes, "result_bytes", r.resultBytes,
	}
	for _, a := range []struct{ key, value string }{
		{"cause", r.cause}, {"tier", r.tier}, {"policy", r.policy}, {"rule", r.rule}, {"reason", r.reason},
	} {
		if a.value != "" {
			attrs = append(attrs, a.key, a.value)
		}
	}
	if r.status != 0 {
		attrs = append(attrs, "http_status", r.status)
	}
	d.logger.Info("tool call", attrs...)
}

func resultSize(res *mcp.CallToolResult) int {
	if res == nil {
		return 0
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return 0
	}
	return len(raw)
}
