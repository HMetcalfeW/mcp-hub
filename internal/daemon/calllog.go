package daemon

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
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

// maxLoggedName bounds a name the caller chose.
const maxLoggedName = 128

// callRecord is the one log line of one tool call. It holds names and the hub's
// own words only: never arguments, results, tokens, addresses or a server's text.
type callRecord struct {
	id, door, server, tool string
	outcome, cause         string
	status                 int
	tier, policy           string
	rule, reason           string
	sent                   bool
	argsBytes, resultBytes int
	started                time.Time

	connect *pool.Trace // of what came before the call
	call    *pool.Trace // of the call; nil until it is handed to the connection
	stdio   bool        // the server has no HTTP requests to trace
}

// newCallRecord starts the line for a call, and returns the context that traces
// its requests. Write it with d.logCall.
func newCallRecord(ctx context.Context, door, toolID string, args json.RawMessage) (context.Context, *callRecord) {
	var id [4]byte
	_, _ = rand.Read(id[:])
	r := &callRecord{
		id: hex.EncodeToString(id[:]), door: door, tool: clip(toolID),
		argsBytes: len(args), started: time.Now(),
	}
	ctx, r.connect = pool.WithTrace(ctx)
	return ctx, r
}

func clip(s string) string {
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
		r.outcome = outcomeAsked
	case res != nil && res.IsError:
		r.outcome = outcomeToolError
	default:
		r.outcome = outcomeOK
	}
}

// failed records a request to the server that did not succeed. ctx is the
// call's, and unready says nothing of the call had been handed over.
func (r *callRecord) failed(ctx context.Context, err error, unready bool) {
	trace := r.connect
	if r.call != nil && !unready {
		trace = r.call
	}
	_, status, wire := trace.Result()
	cause, status := engine.CauseOf(err, wire, status)
	// These two say only that nothing more is known.
	if cause == "protocol" || (cause == "network" && wire == nil) {
		cause = ""
	}
	r.cause, r.status = cause, status
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		r.outcome, r.cause = outcomeTimeout, "timeout"
	case ctx.Err() != nil:
		r.outcome, r.cause = outcomeCancelled, ""
	case errors.Is(err, auth.ErrAuthRequired):
		r.outcome = outcomeSignIn
	case unready:
		r.outcome = outcomeUnavailable
	default:
		r.outcome = outcomeFailed
	}
}

// engineError records what engine.Run returned.
func (r *callRecord) engineError(ctx context.Context, err error) {
	var (
		failure *engine.Failure
		refusal *engine.Refusal
		worded  *toolCallError
	)
	switch {
	case errors.As(err, &refusal):
		r.tier = string(refusal.Tier)
		switch refusal.Kind {
		case engine.BadArgs:
			// The reason may quote the arguments.
			r.refuse("the arguments do not fit the tool")
		case engine.Internal:
			r.outcome, r.reason = outcomeFailed, "the definition could not be read"
		default:
			r.refuse(refusal.Reason)
		}
	case errors.As(err, &failure):
		r.failed(ctx, failure.Err, failure.Stage != engine.StageCall)
	case errors.As(err, &worded):
		switch worded.status {
		case http.StatusUnauthorized:
			r.outcome, r.cause = outcomeSignIn, "sign_in"
		case http.StatusForbidden:
			// An ask that nobody could answer has its reason already.
			if r.outcome == "" {
				r.refuse(worded.msg)
			}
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

// logCall writes the line.
func (d *Daemon) logCall(r *callRecord) {
	if r.call != nil {
		posted, _, _ := r.call.Result()
		// A server that refused the token, the account or the session did not
		// run the call.
		refused := r.status == http.StatusUnauthorized || r.status == http.StatusForbidden || r.status == http.StatusNotFound
		r.sent = r.stdio || (posted && !refused)
	}
	attrs := []any{
		"call", r.id, "door", r.door, "server", r.server, "tool", r.tool,
		"outcome", r.outcome, "sent", r.sent,
		"duration_ms", time.Since(r.started).Milliseconds(),
		"args_bytes", r.argsBytes, "result_bytes", r.resultBytes,
	}
	for _, a := range []struct{ key, value string }{
		{"cause", r.cause}, {"tier", r.tier}, {"policy", r.policy},
	} {
		if a.value != "" {
			attrs = append(attrs, a.key, a.value)
		}
	}
	if r.status != 0 {
		attrs = append(attrs, "http_status", r.status)
	}
	if r.outcome == outcomeRefused || r.outcome == outcomeAsked {
		attrs = append(attrs, "rule", r.rule, "reason", r.reason)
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
