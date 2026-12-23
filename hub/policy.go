package hub

import (
	"context"
	"encoding/json"
)

// Tier is what a tool can do, as far as the hub knows.
type Tier string

// The tiers.
const (
	TierRead        Tier = "read"
	TierWrite       Tier = "write"
	TierDestructive Tier = "destructive"
)

// TierSource is what decided a Tier.
type TierSource string

// What can decide a tier.
const (
	FromAccepted   TierSource = "accepted"   // Server.Accepted holds this definition
	FromAnnotation TierSource = "annotation" // the server's claim
	FromName       TierSource = "name"       // a destructive verb in the tool's name
	FromDefault    TierSource = "default"    // nothing believed; treated as a write
)

// Action is a policy's answer. The zero value refuses.
type Action int

// The answers.
const (
	Refuse Action = iota
	Ask
	Allow
)

// PolicyCall is what a policy sees.
type PolicyCall struct {
	Caller string
	Tool   Tool
	Args   json.RawMessage // a JSON object, as it will be sent
	// Unlisted are the names in Args that the tool's schema does not list. The
	// call is not refused for them: many servers take names they do not declare.
	Unlisted []string
}

// Verdict is a policy's answer to one call.
type Verdict struct {
	Action Action
	Reason string // one sentence, shown to the caller
	Rule   string // the policy's own label, copied to the record
}

// Policy decides one call. It runs once for every call before anything of the
// call is sent, and it must be safe for concurrent use. A panic, an answer later
// than Limits.Decide and an unknown Action all refuse.
type Policy func(ctx context.Context, c PolicyCall) Verdict

// DefaultPolicy allows TierRead and asks for everything else.
func DefaultPolicy(_ context.Context, c PolicyCall) Verdict {
	if c.Tool.Tier == TierRead {
		return Verdict{Action: Allow}
	}
	return Verdict{Action: Ask, Reason: "the tool is not known to be read-only"}
}

// ask runs the policy. It does not wait for one that outlasts its context.
func (h *Hub) ask(ctx context.Context, c PolicyCall, limits Limits) Verdict {
	ctx, cancel := context.WithTimeout(ctx, limits.Decide)
	defer cancel()
	answer := make(chan Verdict, 1)
	started := h.spawn("policy", func() {
		v := Verdict{Reason: "the policy failed"}
		// Sends the refusal when the policy panics; spawn recovers.
		defer func() { answer <- v }()
		v = h.opts.Policy(ctx, c)
	})
	if !started {
		return Verdict{Reason: "the hub is closing"}
	}
	select {
	case v := <-answer:
		return inTime(ctx, v)
	case <-ctx.Done():
		return inTime(ctx, Verdict{})
	}
}

// inTime is what an answer counts for: a refusal once its time is up.
func inTime(ctx context.Context, v Verdict) Verdict {
	if ctx.Err() != nil {
		return Verdict{Reason: "the policy did not answer in time"}
	}
	return v
}
