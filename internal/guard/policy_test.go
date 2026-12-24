package guard

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCallerForTier(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tier Tier
		want string
	}{
		{name: "read", tier: TierRead, want: "call_read"},
		{name: "write", tier: TierWrite, want: "call_write"},
		{name: "destructive", tier: TierDestructive, want: "call_destructive"},
		{name: "unknown", tier: Tier("other"), want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, CallerForTier(tc.tier))
		})
	}
}

func TestPolicyEvaluate(t *testing.T) {
	t.Parallel()

	fullPolicy := Policy{
		DefaultWrite:       ActionAsk,
		DefaultDestructive: ActionDeny,
		Servers: map[string]ServerRule{
			"gh": {
				DefaultWrite:       ActionAllow,
				DefaultDestructive: ActionAsk,
			},
			"db": {
				DefaultWrite:       ActionDeny,
				DefaultDestructive: ActionDeny,
			},
		},
		Tools: map[string]Action{
			"gh__delete_repo": ActionDeny,
			"db__drop_temp":   ActionAllow,
			"gh__list_issues": ActionAsk,
			"bad__tool":       Action("invalid"),
		},
	}

	tests := []struct {
		name         string
		policy       Policy
		toolID       string
		serverName   string
		actualTier   Tier
		calledTier   Tier
		wantAllowed  bool
		wantAction   Action
		wantMismatch bool
		wantCaller   string
	}{
		{
			name:        "zero policy read defaults to allow",
			policy:      Policy{},
			toolID:      "fs__read",
			serverName:  "fs",
			actualTier:  TierRead,
			calledTier:  TierRead,
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "zero policy write defaults to allow",
			policy:      Policy{},
			toolID:      "fs__write",
			serverName:  "fs",
			actualTier:  TierWrite,
			calledTier:  TierWrite,
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "zero policy destructive defaults to deny",
			policy:      Policy{},
			toolID:      "fs__rm",
			serverName:  "fs",
			actualTier:  TierDestructive,
			calledTier:  TierDestructive,
			wantAllowed: false,
			wantAction:  ActionDeny,
		},
		{
			name:        "tool rule overrides read default",
			policy:      fullPolicy,
			toolID:      "gh__list_issues",
			serverName:  "gh",
			actualTier:  TierRead,
			calledTier:  TierRead,
			wantAllowed: false,
			wantAction:  ActionAsk,
		},
		{
			name:        "tool rule overrides server destructive ask with deny",
			policy:      fullPolicy,
			toolID:      "gh__delete_repo",
			serverName:  "gh",
			actualTier:  TierDestructive,
			calledTier:  TierDestructive,
			wantAllowed: false,
			wantAction:  ActionDeny,
		},
		{
			name:        "tool rule overrides server destructive deny with allow",
			policy:      fullPolicy,
			toolID:      "db__drop_temp",
			serverName:  "db",
			actualTier:  TierDestructive,
			calledTier:  TierDestructive,
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "server write rule overrides global default",
			policy:      fullPolicy,
			toolID:      "gh__create_issue",
			serverName:  "gh",
			actualTier:  TierWrite,
			calledTier:  TierWrite,
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "server destructive rule overrides global default",
			policy:      fullPolicy,
			toolID:      "gh__close_pr",
			serverName:  "gh",
			actualTier:  TierDestructive,
			calledTier:  TierDestructive,
			wantAllowed: false,
			wantAction:  ActionAsk,
		},
		{
			name:        "global write default applies when server has no rule",
			policy:      fullPolicy,
			toolID:      "slack__post",
			serverName:  "slack",
			actualTier:  TierWrite,
			calledTier:  TierWrite,
			wantAllowed: false,
			wantAction:  ActionAsk,
		},
		{
			name:        "global destructive default applies when server has no rule",
			policy:      Policy{DefaultDestructive: ActionAsk},
			toolID:      "slack__delete",
			serverName:  "slack",
			actualTier:  TierDestructive,
			calledTier:  TierDestructive,
			wantAllowed: false,
			wantAction:  ActionAsk,
		},
		{
			name:         "cross tier call_read on write rejected",
			policy:       Policy{},
			toolID:       "fs__write",
			serverName:   "fs",
			actualTier:   TierWrite,
			calledTier:   TierRead,
			wantAllowed:  false,
			wantAction:   ActionDeny,
			wantMismatch: true,
			wantCaller:   "call_write",
		},
		{
			name:         "cross tier call_write on destructive rejected",
			policy:       Policy{},
			toolID:       "db__drop",
			serverName:   "db",
			actualTier:   TierDestructive,
			calledTier:   TierWrite,
			wantAllowed:  false,
			wantAction:   ActionDeny,
			wantMismatch: true,
			wantCaller:   "call_destructive",
		},
		{
			name:         "cross tier call_destructive on read rejected",
			policy:       Policy{},
			toolID:       "fs__read",
			serverName:   "fs",
			actualTier:   TierRead,
			calledTier:   TierDestructive,
			wantAllowed:  false,
			wantAction:   ActionDeny,
			wantMismatch: true,
			wantCaller:   "call_read",
		},
		{
			name:         "cross tier with unknown called tier falls back to tier string",
			policy:       Policy{},
			toolID:       "fs__read",
			serverName:   "fs",
			actualTier:   TierRead,
			calledTier:   Tier("custom"),
			wantAllowed:  false,
			wantAction:   ActionDeny,
			wantMismatch: true,
			wantCaller:   "call_read",
		},
		{
			name:        "unrecognized action fails closed",
			policy:      fullPolicy,
			toolID:      "bad__tool",
			serverName:  "bad",
			actualTier:  TierWrite,
			calledTier:  TierWrite,
			wantAllowed: false,
			wantAction:  ActionDeny,
		},
		{
			name:        "unrecognized actual tier fails closed",
			policy:      Policy{},
			toolID:      "x__y",
			serverName:  "x",
			actualTier:  Tier("weird"),
			calledTier:  Tier("weird"),
			wantAllowed: false,
			wantAction:  ActionDeny,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dec := tc.policy.Evaluate(tc.toolID, tc.serverName, tc.actualTier, tc.calledTier)
			assert.Equal(t, tc.wantAllowed, dec.Allowed)
			assert.Equal(t, tc.wantAction, dec.Action)
			assert.Equal(t, tc.wantMismatch, dec.TierMismatch)
			assert.Equal(t, tc.wantCaller, dec.RequiredCaller)
			if !tc.wantAllowed {
				assert.NotEmpty(t, dec.Reason)
			}
			if tc.wantMismatch {
				assert.Contains(t, dec.Reason, tc.wantCaller)
			}
		})
	}
}

func TestSupportsFormElicitation(t *testing.T) {
	t.Parallel()

	assert.False(t, SupportsFormElicitation(nil))
	assert.False(t, SupportsFormElicitation(&mcp.CallToolRequest{}))

	protocols := []string{"2025-11-25", "2026-07-28"}
	for _, proto := range protocols {
		t.Run(proto, func(t *testing.T) {
			t.Parallel()

			cases := []struct {
				name       string
				clientOpts *mcp.ClientOptions
				want       bool
			}{
				{
					name:       "no elicitation capability",
					clientOpts: &mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}},
					want:       false,
				},
				{
					name: "default elicitation via handler implies form",
					clientOpts: &mcp.ClientOptions{
						ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "decline"}, nil
						},
					},
					want: true,
				},
				{
					name: "explicit form elicitation capability",
					clientOpts: &mcp.ClientOptions{
						Capabilities: &mcp.ClientCapabilities{
							Elicitation: &mcp.ElicitationCapabilities{
								Form: &mcp.FormElicitationCapabilities{},
							},
						},
						ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "decline"}, nil
						},
					},
					want: true,
				},
				{
					name: "form and url elicitation capability",
					clientOpts: &mcp.ClientOptions{
						Capabilities: &mcp.ClientCapabilities{
							Elicitation: &mcp.ElicitationCapabilities{
								Form: &mcp.FormElicitationCapabilities{},
								URL:  &mcp.URLElicitationCapabilities{},
							},
						},
						ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "decline"}, nil
						},
					},
					want: true,
				},
				{
					name: "url-only elicitation capability disables form",
					clientOpts: &mcp.ClientOptions{
						Capabilities: &mcp.ClientCapabilities{
							Elicitation: &mcp.ElicitationCapabilities{
								URL: &mcp.URLElicitationCapabilities{},
							},
						},
						ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "decline"}, nil
						},
					},
					want: false,
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					var got atomic.Bool
					cs := connectConfirmServer(t, proto, tc.clientOpts, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
						got.Store(SupportsFormElicitation(req))
						return &mcp.CallToolResult{
							Content: []mcp.Content{&mcp.TextContent{Text: "ok"}},
						}, nil
					})
					_, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
						Name:      "probe",
						Arguments: map[string]any{},
					})
					require.NoError(t, err)
					assert.Equal(t, tc.want, got.Load())
				})
			}
		})
	}
}

func TestConfirmerRoundTripBothProtocols(t *testing.T) {
	t.Parallel()

	protocols := []string{"2025-11-25", "2026-07-28"}
	for _, proto := range protocols {
		t.Run(proto, func(t *testing.T) {
			t.Parallel()

			tests := []struct {
				name       string
				clientOpts func(captured **mcp.ElicitParams) *mcp.ClientOptions
				wantErr    bool
				wantExec   int32
				wantText   string
			}{
				{
					name: "accept with confirm true approves and executes once",
					clientOpts: func(captured **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{
							ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
								*captured = req.Params
								return &mcp.ElicitResult{
									Action:  "accept",
									Content: map[string]any{"confirm": true},
								}, nil
							},
						}
					},
					wantErr:  false,
					wantExec: 1,
					wantText: "executed",
				},
				{
					name: "accept with confirm false denies without executing",
					clientOpts: func(_ **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{
							ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
								return &mcp.ElicitResult{
									Action:  "accept",
									Content: map[string]any{"confirm": false},
								}, nil
							},
						}
					},
					wantErr:  true,
					wantExec: 0,
					wantText: "not confirmed",
				},
				{
					name: "decline denies without executing",
					clientOpts: func(_ **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{
							ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
								return &mcp.ElicitResult{Action: "decline"}, nil
							},
						}
					},
					wantErr:  true,
					wantExec: 0,
					wantText: "decline",
				},
				{
					name: "cancel denies without executing",
					clientOpts: func(_ **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{
							ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
								return &mcp.ElicitResult{Action: "cancel"}, nil
							},
						}
					},
					wantErr:  true,
					wantExec: 0,
					wantText: "cancel",
				},
				{
					name: "client without elicitation capability fails closed",
					clientOpts: func(_ **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}}
					},
					wantErr:  true,
					wantExec: 0,
					wantText: "[policy.tools]",
				},
				{
					name: "client with url-only elicitation fails closed",
					clientOpts: func(_ **mcp.ElicitParams) *mcp.ClientOptions {
						return &mcp.ClientOptions{
							Capabilities: &mcp.ClientCapabilities{
								Elicitation: &mcp.ElicitationCapabilities{
									URL: &mcp.URLElicitationCapabilities{},
								},
							},
							ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
								return &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}}, nil
							},
						}
					},
					wantErr:  true,
					wantExec: 0,
					wantText: "does not support",
				},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					confirmer := NewConfirmer(ConfirmerOptions{})
					var execCount atomic.Int32
					var captured *mcp.ElicitParams

					cs := connectConfirmServer(t, proto, tc.clientOpts(&captured), func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
						dec := Policy{DefaultDestructive: ActionAsk}.Evaluate("db__drop_table", "db", TierDestructive, TierDestructive)
						outcome := confirmer.CheckOrPrompt(req, Subject{Tier: TierDestructive, Tool: "db__drop_table", Args: req.Params.Arguments, Override: dec.Override})
						switch outcome.Status {
						case ConfirmNeedsInput:
							// Verify critical MRTR invariant before returning to SDK.
							assert.Empty(t, outcome.Result.Content)
							assert.Nil(t, outcome.Result.StructuredContent)
							assert.False(t, outcome.Result.IsError)
							return outcome.Result, nil
						case ConfirmDenied:
							return outcome.Result, nil
						case ConfirmApproved:
							execCount.Add(1)
							return &mcp.CallToolResult{
								Content: []mcp.Content{&mcp.TextContent{Text: "executed"}},
							}, nil
						default:
							t.Fatalf("unexpected status: %v", outcome.Status)
							return nil, nil
						}
					})

					res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
						Name:      "probe",
						Arguments: map[string]any{"table": "users", "force": true},
					})
					require.NoError(t, err)
					assert.Equal(t, tc.wantErr, res.IsError)
					assert.Equal(t, tc.wantExec, execCount.Load())
					require.Len(t, res.Content, 1)
					txt, ok := res.Content[0].(*mcp.TextContent)
					require.True(t, ok)
					assert.Contains(t, txt.Text, tc.wantText)

					if captured != nil {
						assert.Equal(t, "form", captured.Mode)
						assert.Contains(t, captured.Message, "db__drop_table")
						assert.Contains(t, captured.Message, "destructive")
						schemaMap, ok := captured.RequestedSchema.(map[string]any)
						require.True(t, ok)
						assert.Equal(t, "object", schemaMap["type"])
						props, ok := schemaMap["properties"].(map[string]any)
						require.True(t, ok)
						confirmProp, ok := props["confirm"].(map[string]any)
						require.True(t, ok)
						assert.Equal(t, "boolean", confirmProp["type"])
					}
				})
			}
		})
	}
}

func TestConfirmerSecurityAndEdgeCases(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	t.Run("tolerates whitespace and key-order re-serialization on retry", func(t *testing.T) {
		t.Parallel()
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			TTL:       5 * time.Minute,
			Now:       func() time.Time { return baseTime },
		})

		req1 := syntheticElicitReq(t, "", nil)
		out1 := c.CheckOrPrompt(req1, Subject{Tier: TierWrite, Tool: "gh__create_issue", Args: json.RawMessage("{\n  \"z\": 2,\n  \"a\": [1, 2]\n}")})
		require.Equal(t, ConfirmNeedsInput, out1.Status)
		require.NotEmpty(t, out1.Result.RequestState)

		req2 := syntheticElicitReq(t, out1.Result.RequestState, mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		})
		out2 := c.CheckOrPrompt(req2, Subject{Tier: TierWrite, Tool: "gh__create_issue", Args: json.RawMessage(`{"a":[1,2],"z":2}`)})
		assert.Equal(t, ConfirmApproved, out2.Status)
		assert.Nil(t, out2.Result)
	})

	t.Run("empty args and empty object match canonical digest", func(t *testing.T) {
		t.Parallel()
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			Now:       func() time.Time { return baseTime },
		})

		out1 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierWrite, Tool: "srv__ping", Args: nil})
		require.Equal(t, ConfirmNeedsInput, out1.Status)

		req2 := syntheticElicitReq(t, out1.Result.RequestState, mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		})
		out2 := c.CheckOrPrompt(req2, Subject{Tier: TierWrite, Tool: "srv__ping", Args: json.RawMessage(`{}`)})
		assert.Equal(t, ConfirmApproved, out2.Status)
	})

	t.Run("large arguments preview truncated without breaking hmac", func(t *testing.T) {
		t.Parallel()
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			Now:       func() time.Time { return baseTime },
		})
		bigArgs := json.RawMessage(`{"body":"` + strings.Repeat("é", 400) + `"}`)

		out1 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierWrite, Tool: "srv__post", Args: bigArgs})
		require.Equal(t, ConfirmNeedsInput, out1.Status)
		elicit, ok := out1.Result.InputRequests["confirm"].(*mcp.ElicitParams)
		require.True(t, ok)
		assert.Contains(t, elicit.Message, "...")

		req2 := syntheticElicitReq(t, out1.Result.RequestState, mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		})
		out2 := c.CheckOrPrompt(req2, Subject{Tier: TierWrite, Tool: "srv__post", Args: bigArgs})
		assert.Equal(t, ConfirmApproved, out2.Status)
	})

	t.Run("rejects tampered state, swapped tool/tier, mutated args, expired, replay, missing fields", func(t *testing.T) {
		t.Parallel()

		now := baseTime
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			TTL:       5 * time.Minute,
			Now:       func() time.Time { return now },
		})

		args := json.RawMessage(`{"id":1}`)
		out1 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		require.Equal(t, ConfirmNeedsInput, out1.Status)
		validToken := out1.Result.RequestState

		acceptResp := mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		}

		// Flip last hex char of signature.
		tamperedSig := validToken[:len(validToken)-1] + "0"
		if tamperedSig == validToken {
			tamperedSig = validToken[:len(validToken)-1] + "1"
		}

		negCases := []struct {
			name   string
			req    *mcp.CallToolRequest
			tier   Tier
			toolID string
			args   json.RawMessage
		}{
			{name: "nil request", req: nil, tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "nil params", req: &mcp.CallToolRequest{}, tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "invalid json args", req: syntheticElicitReq(t, "", nil), tier: TierDestructive, toolID: "db__drop", args: json.RawMessage(`{bad`)},
			{name: "trailing json args", req: syntheticElicitReq(t, "", nil), tier: TierDestructive, toolID: "db__drop", args: json.RawMessage(`{"a":1}{}`)},
			{name: "missing requestState on round 2", req: syntheticElicitReq(t, "", acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "missing inputResponses on round 2", req: syntheticElicitReq(t, validToken, nil), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "malformed token format", req: syntheticElicitReq(t, "bad-token", acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "wrong token version", req: syntheticElicitReq(t, "v2.1.2.3", acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "non-numeric exp", req: syntheticElicitReq(t, "v1.notanint."+strings.Repeat("a", 32)+"."+strings.Repeat("b", 64), acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "wrong nonce length", req: syntheticElicitReq(t, "v1.9999999999.abcd."+strings.Repeat("b", 64), acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "non-hex nonce", req: syntheticElicitReq(t, "v1.9999999999."+strings.Repeat("z", 32)+"."+strings.Repeat("b", 64), acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "non-hex signature", req: syntheticElicitReq(t, "v1.9999999999."+strings.Repeat("a", 32)+"."+strings.Repeat("z", 64), acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "tampered signature", req: syntheticElicitReq(t, tamperedSig, acceptResp), tier: TierDestructive, toolID: "db__drop", args: args},
			{name: "swapped toolID", req: syntheticElicitReq(t, validToken, acceptResp), tier: TierDestructive, toolID: "db__other", args: args},
			{name: "swapped tier", req: syntheticElicitReq(t, validToken, acceptResp), tier: TierWrite, toolID: "db__drop", args: args},
			{name: "mutated args", req: syntheticElicitReq(t, validToken, acceptResp), tier: TierDestructive, toolID: "db__drop", args: json.RawMessage(`{"id":2}`)},
		}

		for _, tc := range negCases {
			t.Run(tc.name, func(t *testing.T) {
				out := c.CheckOrPrompt(tc.req, Subject{Tier: tc.tier, Tool: tc.toolID, Args: tc.args})
				assert.Equal(t, ConfirmDenied, out.Status)
				require.NotNil(t, out.Result)
				assert.True(t, out.Result.IsError)
			})
		}

		// Valid token still succeeds (failed tamper attempts did not consume the nonce).
		okOut := c.CheckOrPrompt(syntheticElicitReq(t, validToken, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmApproved, okOut.Status)

		// Replay of the exact same valid token is rejected.
		replayOut := c.CheckOrPrompt(syntheticElicitReq(t, validToken, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, replayOut.Status)
		require.NotNil(t, replayOut.Result)
		assert.True(t, replayOut.Result.IsError)

		// Missing confirm key or wrong response type.
		tok2 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		missKeyOut := c.CheckOrPrompt(syntheticElicitReq(t, tok2, mcp.InputResponseMap{
			"other": &mcp.ElicitResult{Action: "accept"},
		}), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, missKeyOut.Status)

		tok3 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		wrongTypeOut := c.CheckOrPrompt(syntheticElicitReq(t, tok3, mcp.InputResponseMap{
			"confirm": nil,
		}), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, wrongTypeOut.Status)

		tok4 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		nilElicitOut := c.CheckOrPrompt(syntheticElicitReq(t, tok4, mcp.InputResponseMap{
			"confirm": (*mcp.ElicitResult)(nil),
		}), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, nilElicitOut.Status)

		// Expired token rejected after TTL passes.
		tokExp := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		now = baseTime.Add(5*time.Minute + time.Second)
		expOut := c.CheckOrPrompt(syntheticElicitReq(t, tokExp, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, expOut.Status)
	})

	t.Run("sub-second expiry boundary blocks replay before and during expiry second", func(t *testing.T) {
		t.Parallel()
		now := baseTime
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			TTL:       5 * time.Minute,
			Now:       func() time.Time { return now },
		})
		args := json.RawMessage(`{"id":7}`)
		acceptResp := mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		}

		tok1 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		tok2 := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		parts := strings.Split(tok1, ".")
		require.Len(t, parts, 4)
		expUnix, err := strconv.ParseInt(parts[1], 10, 64)
		require.NoError(t, err)

		// One nanosecond before expiry: first use succeeds, immediate replay is rejected.
		now = time.Unix(expUnix-1, 999_999_999)
		first := c.CheckOrPrompt(syntheticElicitReq(t, tok1, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		require.Equal(t, ConfirmApproved, first.Status)

		replayBeforeExp := c.CheckOrPrompt(syntheticElicitReq(t, tok1, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
		assert.Equal(t, ConfirmDenied, replayBeforeExp.Status)
		require.NotNil(t, replayBeforeExp.Result)
		assert.Contains(t, replayBeforeExp.Result.Content[0].(*mcp.TextContent).Text, "already used")

		// Exact expiry second and halfway through the expiry second: both replay and unused token expire.
		for _, ts := range []time.Time{time.Unix(expUnix, 0), time.Unix(expUnix, 500_000_000)} {
			now = ts
			replayAtExp := c.CheckOrPrompt(syntheticElicitReq(t, tok1, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
			assert.Equal(t, ConfirmDenied, replayAtExp.Status)
			require.NotNil(t, replayAtExp.Result)
			assert.Contains(t, replayAtExp.Result.Content[0].(*mcp.TextContent).Text, "expired")

			unusedAtExp := c.CheckOrPrompt(syntheticElicitReq(t, tok2, acceptResp), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args})
			assert.Equal(t, ConfirmDenied, unusedAtExp.Status)
			require.NotNil(t, unusedAtExp.Result)
			assert.Contains(t, unusedAtExp.Result.Content[0].(*mcp.TextContent).Text, "expired")
		}
	})

	t.Run("bounds consumed nonce map and prunes expired entries", func(t *testing.T) {
		t.Parallel()
		now := baseTime
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			TTL:       2 * time.Minute,
			MaxNonces: 2,
			Now:       func() time.Time { return now },
		})
		acceptResp := mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		}
		args := json.RawMessage(`{"x":1}`)

		for i := range 3 {
			now = baseTime.Add(time.Duration(i) * time.Second)
			tok := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierWrite, Tool: "s__t", Args: args}).Result.RequestState
			res := c.CheckOrPrompt(syntheticElicitReq(t, tok, acceptResp), Subject{Tier: TierWrite, Tool: "s__t", Args: args})
			require.Equal(t, ConfirmApproved, res.Status)
		}
		c.mu.Lock()
		assert.LessOrEqual(t, len(c.consumed), 2)
		c.mu.Unlock()

		// Advance past TTL so next consumption prunes expired entries.
		now = baseTime.Add(5 * time.Minute)
		tok := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierWrite, Tool: "s__t", Args: args}).Result.RequestState
		res := c.CheckOrPrompt(syntheticElicitReq(t, tok, acceptResp), Subject{Tier: TierWrite, Tool: "s__t", Args: args})
		require.Equal(t, ConfirmApproved, res.Status)
		c.mu.Lock()
		assert.Len(t, c.consumed, 1)
		c.mu.Unlock()
	})

	t.Run("concurrent replay race approves exactly once", func(t *testing.T) {
		t.Parallel()
		c := NewConfirmer(ConfirmerOptions{
			SecretKey: []byte("0123456789abcdef0123456789abcdef"),
			Now:       func() time.Time { return baseTime },
		})
		args := json.RawMessage(`{"id":42}`)
		tok := c.CheckOrPrompt(syntheticElicitReq(t, "", nil), Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Result.RequestState
		acceptResp := mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		}

		const workers = 12
		var approved atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				req := syntheticElicitReq(t, tok, acceptResp)
				if c.CheckOrPrompt(req, Subject{Tier: TierDestructive, Tool: "db__drop", Args: args}).Status == ConfirmApproved {
					approved.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		assert.Equal(t, int32(1), approved.Load())
	})
}

func connectConfirmServer(
	t *testing.T,
	protocolVersion string,
	clientOpts *mcp.ClientOptions,
	handler mcp.ToolHandler,
) *mcp.ClientSession {
	t.Helper()

	srv := mcp.NewServer(&mcp.Implementation{Name: "test-srv", Version: "1.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "probe",
		Description: "test tool",
		InputSchema: map[string]any{"type": "object"},
	}, handler)

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx := context.Background()

	ss, err := srv.Connect(ctx, serverTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ss.Close() })

	client := mcp.NewClient(&mcp.Implementation{Name: "test-cli", Version: "1.0"}, clientOpts)
	cs, err := client.Connect(ctx, clientTransport, &mcp.ClientSessionOptions{
		ProtocolVersion: protocolVersion,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func syntheticElicitReq(t *testing.T, state string, responses mcp.InputResponseMap) *mcp.CallToolRequest {
	t.Helper()
	return &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{
			Meta: mcp.Meta{
				mcp.MetaKeyClientCapabilities: map[string]any{
					"elicitation": map[string]any{
						"form": map[string]any{},
					},
				},
			},
			Name:           "call_destructive",
			RequestState:   state,
			InputResponses: responses,
		},
	}
}

// The log of a daemon names the setting that gave a decision.
func TestPolicyRule(t *testing.T) {
	t.Parallel()
	p := Policy{
		Tools:   map[string]Action{"s__named": ActionDeny},
		Servers: map[string]ServerRule{"own": {DefaultWrite: ActionAsk, DefaultDestructive: ActionAsk}},
	}
	all := Policy{DefaultWrite: ActionAsk, DefaultDestructive: ActionAsk}
	for _, tc := range []struct {
		policy       Policy
		server, tool string
		tier, as     Tier
		want         string
	}{
		{p, "s", "s__named", TierRead, TierRead, "policy.tools"},
		{p, "s", "s__a", TierRead, TierWrite, "tier"},
		{p, "s", "s__a", TierRead, TierRead, "read"},
		{p, "own", "own__a", TierWrite, TierWrite, "policy.servers.default_write"},
		{p, "own", "own__a", TierDestructive, TierDestructive, "policy.servers.default_destructive"},
		{all, "s", "s__a", TierWrite, TierWrite, "policy.default_write"},
		{all, "s", "s__a", TierDestructive, TierDestructive, "policy.default_destructive"},
		{p, "s", "s__a", TierWrite, TierWrite, "built_in.default_write"},
		{p, "s", "s__a", TierDestructive, TierDestructive, "built_in.default_destructive"},
	} {
		assert.Equal(t, tc.want, tc.policy.Evaluate(tc.tool, tc.server, tc.tier, tc.as).Rule, "%s %s", tc.tool, tc.tier)
	}

	dotted := Policy{Servers: map[string]ServerRule{"my.srv": {DefaultWrite: ActionDeny}}}
	assert.Equal(t, `default_write under [policy.servers."my.srv"] in config.toml`,
		dotted.Evaluate("my.srv__a", "my.srv", TierWrite, TierWrite).Setting)
}
