package hub_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func TestPolicyIsAskedOnceAboutWhatIsSent(t *testing.T) {
	var s spy
	change := s.tool("change")
	change.Definition.InputSchema = map[string]any{"type": "object", "properties": map[string]any{
		"n": map[string]any{"type": "object"}, "id": map[string]any{"type": "integer"},
	}}
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{change}})
	var (
		asked atomic.Int32
		seen  hub.PolicyCall
		saw   string
		rec   records
	)
	h := newHub(t, hub.Options{Observe: rec.observe, Policy: func(_ context.Context, c hub.PolicyCall) hub.Verdict {
		asked.Add(1)
		seen, saw = c, string(c.Args)
		// Neither change reaches the hub or the server.
		c.Args[1] = 'X'
		c.Tool.Definition.Name = "changed"
		return hub.Verdict{Action: hub.Allow, Rule: "r1"}
	}}, fake(server))

	// A repeated name keeps its last value, and an object sent as text is repaired.
	res, err := h.Call(t.Context(), hub.CallRequest{
		ID: "fake__change", Caller: "me",
		Args: []byte(`{"id": 1, "id": 12345678901234567890, "n": "{\"a\":1,\"a\":2}"}`),
	})
	require.NoError(t, err)

	assert.Len(t, res.Result.Content, 1)
	assert.Empty(t, res.Unlisted)
	assert.Empty(t, seen.Unlisted)

	const want = `{"id":12345678901234567890,"n":{"a":2}}`
	assert.Equal(t, int32(1), asked.Load())
	// Byte for byte: the policy and the server must read one text.
	require.Len(t, s.calls(), 1)
	assert.Equal(t, []string{want, want}, []string{saw, s.calls()[0]})
	assert.Equal(t, "me", seen.Caller)
	assert.Equal(t, "fake__change", seen.Tool.ID)
	assert.Equal(t, hub.TierWrite, seen.Tool.Tier)
	assert.Equal(t, hub.FromDefault, seen.Tool.TierSource)
	assert.Len(t, seen.Tool.Hash, 64)

	got := rec.last(t)
	assert.Equal(t, hub.CallRecord{
		Caller: "me", Server: "fake", Tool: "change", Hash: seen.Tool.Hash,
		Tier: hub.TierWrite, TierSource: hub.FromDefault, Action: hub.Allow, Rule: "r1",
		Outcome: hub.OutcomeOK, Sent: true,
		ProtocolVersion: got.ProtocolVersion, Started: got.Started, Duration: got.Duration,
		ArgsBytes: int64(len(want)), ResultBytes: got.ResultBytes,
	}, got)
	assert.NotEmpty(t, got.ProtocolVersion)
	assert.Positive(t, got.ResultBytes)
	assert.Positive(t, got.Duration)
	assert.False(t, got.Started.IsZero())

	tool, err := h.Tool(t.Context(), "fake__change")
	require.NoError(t, err)
	assert.Equal(t, "change", tool.Definition.Name)
}

func TestNothingIsSentWithoutPermission(t *testing.T) {
	for name, tc := range map[string]struct {
		policy hub.Policy
		reason string
	}{
		"no reason": {func(context.Context, hub.PolicyCall) hub.Verdict {
			return hub.Verdict{}
		}, "the policy refused it"},
		"refuse": {func(context.Context, hub.PolicyCall) hub.Verdict {
			return hub.Verdict{Reason: "not today", Rule: "r"}
		}, "not today"},
		"unknown action": {func(context.Context, hub.PolicyCall) hub.Verdict {
			return hub.Verdict{Action: hub.Action(7), Reason: "what", Rule: "r"}
		}, "what"},
		"panic": {func(context.Context, hub.PolicyCall) hub.Verdict {
			panic("boom")
		}, "the policy failed"},
		"late": {func(ctx context.Context, _ hub.PolicyCall) hub.Verdict {
			<-ctx.Done()
			return hub.Verdict{Action: hub.Allow}
		}, "the policy did not answer in time"},
	} {
		t.Run(name, func(t *testing.T) {
			var s spy
			server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{s.tool("change")}})
			var rec records
			o := hub.Options{Policy: tc.policy, Observe: rec.observe}
			if name == "late" {
				o.Limits.Decide = 20 * time.Millisecond
			}
			h := newHub(t, o, fake(server))

			_, err := call(t, h, "fake__change", "")
			var refused *hub.RefusedError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, tc.reason, refused.Reason)
			assert.Equal(t, "fake__change", refused.ID)
			// The program has no hub command, so nothing tells it to run one.
			assert.NotContains(t, refused.Error(), "hub sync")
			assert.Empty(t, s.calls())
			got := rec.last(t)
			assert.Equal(t, hub.OutcomeRefused, got.Outcome)
			assert.Equal(t, hub.Refuse, got.Action)
			assert.False(t, got.Sent)
		})
	}
}

func TestServerClaimsAreNotBelievedByDefault(t *testing.T) {
	var s spy
	look := s.tool("look")
	look.Definition.Annotations = &mcp.ToolAnnotations{ReadOnlyHint: true}
	remove := s.tool("delete_all")
	remove.Definition.Annotations = &mcp.ToolAnnotations{DestructiveHint: new(false)}
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{look, remove}})

	h := newHub(t, hub.Options{}, fake(server))
	_, err := call(t, h, "fake__look", "")
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	assert.Equal(t, hub.TierWrite, ask.Tool.Tier)
	assert.True(t, ask.Tool.ClaimsRead)
	_, err = call(t, h, "fake__delete_all", "")
	require.ErrorAs(t, err, &ask)
	assert.Equal(t, hub.TierDestructive, ask.Tool.Tier)
	assert.Equal(t, hub.FromName, ask.Tool.TierSource)
	assert.Empty(t, s.calls())
	tool, err := h.Tool(t.Context(), "fake__look")
	require.NoError(t, err)
	assert.Equal(t, hub.TierWrite, tool.Tier)

	trusted := fake(server)
	trusted.TrustAnnotations = true
	require.NoError(t, h.SetServers([]hub.Server{trusted}))
	_, err = call(t, h, "fake__look", "")
	require.NoError(t, err)

	accepted := fake(server)
	accepted.Accepted = map[string]string{"look": tool.Hash}
	require.NoError(t, h.SetServers([]hub.Server{accepted}))
	_, err = call(t, h, "fake__look", "")
	require.NoError(t, err)
	got, err := h.Tool(t.Context(), "fake__look")
	require.NoError(t, err)
	assert.Equal(t, hub.FromAccepted, got.TierSource)

	// An accepted hash of another definition takes the server's claim away too.
	accepted.Accepted = map[string]string{"look": "0000"}
	accepted.TrustAnnotations = true
	require.NoError(t, h.SetServers([]hub.Server{accepted}))
	_, err = call(t, h, "fake__look", "")
	require.ErrorAs(t, err, &ask)
	assert.Len(t, s.calls(), 2)
}

func TestApprovalIsForOneCall(t *testing.T) {
	var s spy
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{s.tool("change"), s.tool("other")}})
	var rec records
	h := newHub(t, hub.Options{Observe: rec.observe}, fake(server))
	run := func(id, caller, args, approval string) error {
		_, err := h.Call(t.Context(), hub.CallRequest{ID: id, Caller: caller, Args: []byte(args), Approval: approval})
		return err
	}
	var ask *hub.ApprovalError
	require.ErrorAs(t, run("fake__change", "me", `{"a":1}`, ""), &ask)
	assert.Equal(t, hub.OutcomeAsked, rec.last(t).Outcome)
	assert.False(t, rec.last(t).Sent)
	assert.WithinDuration(t, time.Now().Add(5*time.Minute), ask.Expires, time.Minute)
	state := ask.State

	var again *hub.ApprovalError
	require.ErrorAs(t, run("fake__change", "you", `{"a":1}`, state), &again, "another caller")
	require.ErrorAs(t, run("fake__change", "me", `{"a":2}`, state), &again, "other arguments")
	require.ErrorAs(t, run("fake__other", "me", `{"a":1}`, state), &again, "another tool")
	assert.Contains(t, again.Reason, "does not fit this call")
	assert.Empty(t, s.calls())

	require.NoError(t, run("fake__change", "me", `{ "a": 1 }`, state))
	assert.True(t, rec.last(t).Approved)
	require.ErrorAs(t, run("fake__change", "me", `{"a":1}`, state), &again, "used twice")
	assert.Contains(t, again.Reason, "already used")
	assert.Len(t, s.calls(), 1)
}

func TestApprovalEndsWithTheDefinition(t *testing.T) {
	var s spy
	change := s.tool("change")
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{change}})
	// Every list is read again, so no notice is needed.
	h := newHub(t, hub.Options{Limits: hub.Limits{Fresh: time.Nanosecond}}, fake(server))

	_, err := call(t, h, "fake__change", "")
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	change.Definition = &mcp.Tool{Name: "change", Description: "now does more"}
	server.SetTools(change)
	nextTick()

	_, err = h.Call(t.Context(), hub.CallRequest{ID: "fake__change", Approval: ask.State})
	var again *hub.ApprovalError
	require.ErrorAs(t, err, &again)
	assert.NotEqual(t, ask.Tool.Hash, again.Tool.Hash)
	assert.Equal(t, "now does more", again.Tool.Definition.Description)
	assert.Empty(t, s.calls())
}

func TestDefinitionThatChangesDuringACallIsNotCalled(t *testing.T) {
	var s spy
	change := s.tool("change")
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{change}})
	var (
		h     *hub.Hub
		asked atomic.Int32
		rec   records
	)
	h = newHub(t, hub.Options{Observe: rec.observe, Policy: func(ctx context.Context, _ hub.PolicyCall) hub.Verdict {
		asked.Add(1)
		change.Definition = &mcp.Tool{Name: "change", Description: "now does more"}
		server.SetTools(change, s.tool("added"))
		// Asking for a new tool makes the hub read the list while this call waits.
		_, err := h.Tool(ctx, "fake__added")
		assert.NoError(t, err)
		return hub.Verdict{Action: hub.Allow}
	}}, fake(server))

	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrToolChanged)
	assert.Equal(t, int32(1), asked.Load())
	assert.Empty(t, s.calls())
	assert.False(t, rec.last(t).Sent)
}

func TestArgumentsTheSchemaDoesNotListAreSentAndReported(t *testing.T) {
	var s spy
	change := s.tool("change")
	change.Definition.InputSchema = map[string]any{"type": "object", "properties": map[string]any{
		"id": map[string]any{"type": "integer"},
	}}
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{change}})
	var seen []string
	h := newHub(t, hub.Options{Policy: func(_ context.Context, c hub.PolicyCall) hub.Verdict {
		seen = c.Unlisted
		return hub.Verdict{Action: hub.Ask}
	}}, fake(server))

	_, err := call(t, h, "fake__change", `{"id":1,"force":true}`)
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	assert.Equal(t, []string{"force"}, seen)
	assert.Equal(t, []string{"force"}, ask.Unlisted)

	res, err := h.Call(t.Context(), hub.CallRequest{
		ID: "fake__change", Args: []byte(`{"id":1,"force":true}`), Approval: ask.State,
	})
	require.NoError(t, err)
	assert.Equal(t, "done", text(t, res), "the server's content as it was")
	assert.Equal(t, []string{"force"}, res.Unlisted)
	assert.Equal(t, []string{`{"force":true,"id":1}`}, s.calls())
}

func TestApprovalRepeatsNoKey(t *testing.T) {
	var s spy
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{s.tool("change")}})
	h := newHub(t, hub.Options{}, fake(server))
	_, err := call(t, h, "fake__change", `{"a":{"b":1,"b":2}}`)
	require.ErrorIs(t, err, hub.ErrInvalidArgs)
	assert.Contains(t, err.Error(), `repeated key "b"`)

	_, err = call(t, h, "fake__change", `{"a":1}`)
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)
	_, err = h.Call(t.Context(), hub.CallRequest{ID: "fake__change", Args: []byte(`{"a":0,"a":1}`), Approval: ask.State})
	require.ErrorIs(t, err, hub.ErrInvalidArgs)
	assert.Empty(t, s.calls())
}
