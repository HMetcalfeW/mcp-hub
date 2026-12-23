package hub

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Outcome is how a call ended.
type Outcome string

// The outcomes.
const (
	OutcomeOK             Outcome = "ok"
	OutcomeToolError      Outcome = "tool_error" // the server ran it and reported an error
	OutcomeRefused        Outcome = "refused"
	OutcomeAsked          Outcome = "asked"
	OutcomeUnavailable    Outcome = "unavailable"
	OutcomeSignInRequired Outcome = "sign_in_required"
	OutcomeTimeout        Outcome = "timeout"
	OutcomeCancelled      Outcome = "cancelled"
	OutcomeFailed         Outcome = "failed"
)

// CallRecord describes one finished call. It holds no arguments, no result
// text, no URL and no error text. Server and Tool are empty when the call named
// none that the hub knows.
type CallRecord struct {
	Caller, Server, Tool, Hash string
	Tier                       Tier
	TierSource                 TierSource
	Action                     Action // Refuse also when the policy was not reached
	Rule                       string // the Verdict's
	Reason                     string // the Verdict's, or why the policy gave none
	Approved                   bool   // a person approved this call
	Outcome                    Outcome
	Sent                       bool   // the request may have reached the server
	Cause                      Cause  // why the server could not be used
	HTTPStatus                 int    // of the failing answer, where there was one
	ProtocolVersion            string // agreed with the server
	Started                    time.Time
	Duration                   time.Duration
	ArgsBytes, ResultBytes     int64
}

// observe finishes the record and gives it to the program.
func (h *Hub) observe(ctx context.Context, r CallRecord, res *mcp.CallToolResult, err error) {
	if h.opts.Observe == nil {
		return
	}
	r.Duration = time.Since(r.Started)
	r.Outcome = outcome(res, err)
	var failure *ServerError
	if errors.As(err, &failure) {
		r.Cause, r.HTTPStatus = failure.Cause, failure.HTTPStatus
	}
	if res != nil {
		if raw, mErr := json.Marshal(res); mErr == nil {
			r.ResultBytes = int64(len(raw))
		}
	}
	if h.background.add("observer") {
		defer h.background.done("observer")
	}
	defer h.recovered("observer")
	h.opts.Observe(ctx, r)
}

func outcome(res *mcp.CallToolResult, err error) Outcome {
	var (
		refused *RefusedError
		ask     *ApprovalError
	)
	switch {
	case err == nil && res != nil && res.IsError:
		return OutcomeToolError
	case err == nil:
		return OutcomeOK
	case errors.As(err, &refused):
		return OutcomeRefused
	case errors.As(err, &ask):
		return OutcomeAsked
	case errors.Is(err, context.DeadlineExceeded):
		return OutcomeTimeout
	case errors.Is(err, context.Canceled), errors.Is(err, ErrClosed):
		return OutcomeCancelled
	case errors.Is(err, ErrSignInRequired):
		return OutcomeSignInRequired
	case errors.Is(err, ErrUnavailable):
		return OutcomeUnavailable
	default:
		return OutcomeFailed
	}
}
