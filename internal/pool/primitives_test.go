package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func fetchFullStats(ctx context.Context, t *testing.T, u *Upstream) fullStatsPayload {
	t.Helper()
	res, err := u.CallTool(ctx, "stats", nil)
	require.NoError(t, err)
	return decodeTextJSON[fullStatsPayload](t, res)
}

func TestPrimitivesIntrospectPaginationCloneAndRefresh(t *testing.T) {
	tests := []struct {
		name         string
		extraArgs    []string
		wantProtocol string
	}{
		{
			name:         "stdio 2026-07-28",
			wantProtocol: "2026-07-28",
		},
		{
			name:         "stdio 2025-11-25 legacy",
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			ctx := context.Background()
			spec := mockSpec(t, "full-srv", ScopeShared, "full", tc.extraArgs...)

			u, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)

			stats := fetchFullStats(ctx, t, u)
			assert.Equal(t, tc.wantProtocol, stats.ProtocolVersion)

			caps := u.ServerCapabilities()
			require.NotNil(t, caps)
			require.NotNil(t, caps.Tools)
			assert.True(t, caps.Tools.ListChanged)
			require.NotNil(t, caps.Resources)
			assert.True(t, caps.Resources.ListChanged)
			assert.True(t, caps.Resources.Subscribe)
			require.NotNil(t, caps.Prompts)
			assert.True(t, caps.Prompts.ListChanged)
			assert.NotNil(t, caps.Completions)

			// Mutate returned capabilities and verify cached state is unaffected.
			caps.Resources.Subscribe = false
			caps.Tools.ListChanged = false
			freshCaps := u.ServerCapabilities()
			require.NotNil(t, freshCaps)
			assert.True(t, freshCaps.Resources.Subscribe)
			assert.True(t, freshCaps.Tools.ListChanged)

			// PageSize=2 on mock server: 5 resources (3 pages), 3 templates (2 pages), 4 prompts (2 pages).
			resources := u.Resources()
			require.Len(t, resources, 5)
			templates := u.ResourceTemplates()
			require.Len(t, templates, 3)
			prompts := u.Prompts()
			require.Len(t, prompts, 4)

			assertDefensiveClones(t, u, resources, templates, prompts)

			// Dynamically mutate server lists and verify Refresh* picks up changes.
			_, err = u.CallTool(ctx, "mutate_lists", json.RawMessage(`{
				"add_resource": "file:///doc-4.md",
				"add_template": "file:///extra/{slug}",
				"add_prompt":   "explain"
			}`))
			require.NoError(t, err)

			refRes, err := u.RefreshResources(ctx)
			require.NoError(t, err)
			assert.Len(t, refRes, 6)
			assert.Len(t, u.Resources(), 6)
			refRes[0].Name = "mutated-after-refresh"
			assert.NotEqual(t, "mutated-after-refresh", u.Resources()[0].Name)

			refTmpl, err := u.RefreshResourceTemplates(ctx)
			require.NoError(t, err)
			assert.Len(t, refTmpl, 4)
			assert.Len(t, u.ResourceTemplates(), 4)
			refTmpl[0].Name = "mutated-tmpl-after-refresh"
			assert.NotEqual(t, "mutated-tmpl-after-refresh", u.ResourceTemplates()[0].Name)

			refPrompts, err := u.RefreshPrompts(ctx)
			require.NoError(t, err)
			assert.Len(t, refPrompts, 5)
			assert.Len(t, u.Prompts(), 5)
			refPrompts[0].Name = "mutated-prompt-after-refresh"
			assert.NotEqual(t, "mutated-prompt-after-refresh", u.Prompts()[0].Name)
		})
	}
}

func assertDefensiveClones(
	t *testing.T,
	u *Upstream,
	resources []*mcp.Resource,
	templates []*mcp.ResourceTemplate,
	prompts []*mcp.Prompt,
) {
	t.Helper()

	var doc1 *mcp.Resource
	for _, r := range resources {
		if r.URI == "file:///doc-1.md" {
			doc1 = r
			break
		}
	}
	require.NotNil(t, doc1)
	require.NotNil(t, doc1.Annotations)
	assert.True(t, doc1.Annotations.HasPriority(), "explicit 0 priority must be preserved")
	doc1.Name = "tampered"
	doc1.Annotations.Audience[0] = "tampered"
	doc1.Icons[0].Sizes[0] = "999x999"
	doc1.Meta["nested"].(map[string]any)["owner"] = "tampered"
	doc1.Meta["tags"].([]any)[0] = "tampered"

	for _, r := range u.Resources() {
		if r.URI == "file:///doc-1.md" {
			assert.Equal(t, "doc-1", r.Name)
			assert.Equal(t, []mcp.Role{"user"}, r.Annotations.Audience)
			assert.True(t, r.Annotations.HasPriority())
			assert.Equal(t, []string{"any"}, r.Icons[0].Sizes)
			assert.Equal(t, "team-a", r.Meta["nested"].(map[string]any)["owner"])
			assert.Equal(t, "alpha", r.Meta["tags"].([]any)[0])
		}
	}

	var itemTmpl *mcp.ResourceTemplate
	for _, tmpl := range templates {
		if tmpl.URITemplate == "file:///items/{id}" {
			itemTmpl = tmpl
			break
		}
	}
	require.NotNil(t, itemTmpl)
	itemTmpl.Name = "tampered-tmpl"
	itemTmpl.Annotations.Audience[0] = "tampered"
	itemTmpl.Icons[0].Sizes[0] = "0x0"
	itemTmpl.Meta["nested"].(map[string]any)["kind"] = "tampered"

	for _, tmpl := range u.ResourceTemplates() {
		if tmpl.URITemplate == "file:///items/{id}" {
			assert.Equal(t, "items", tmpl.Name)
			assert.Equal(t, []mcp.Role{"assistant"}, tmpl.Annotations.Audience)
			assert.Equal(t, []string{"32x32"}, tmpl.Icons[0].Sizes)
			assert.Equal(t, "item", tmpl.Meta["nested"].(map[string]any)["kind"])
		}
	}

	var sumPrompt *mcp.Prompt
	for _, pr := range prompts {
		if pr.Name == "summarize" {
			sumPrompt = pr
			break
		}
	}
	require.NotNil(t, sumPrompt)
	sumPrompt.Description = "tampered"
	sumPrompt.Arguments[0].Name = "tampered-arg"
	sumPrompt.Icons[0].Sizes[0] = "0x0"
	sumPrompt.Meta["nested"].(map[string]any)["category"] = "tampered"

	for _, pr := range u.Prompts() {
		if pr.Name == "summarize" {
			assert.Equal(t, "summarize a topic", pr.Description)
			assert.Equal(t, "topic", pr.Arguments[0].Name)
			assert.Equal(t, []string{"16x16"}, pr.Icons[0].Sizes)
			assert.Equal(t, "writing", pr.Meta["nested"].(map[string]any)["category"])
		}
	}
}

func TestPrimitivesServerWithoutCapabilitiesReturnsEmpty(t *testing.T) {
	p := newTestPool(t, Options{})
	ctx := context.Background()
	spec := mockSpec(t, "minimal", ScopeShared, "no-tools")

	u, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)

	caps := u.ServerCapabilities()
	require.NotNil(t, caps)
	assert.Nil(t, caps.Tools)
	assert.Nil(t, caps.Resources)
	assert.Nil(t, caps.Prompts)
	assert.Nil(t, caps.Completions)

	assert.Empty(t, u.Tools())
	assert.NotNil(t, u.Resources())
	assert.Empty(t, u.Resources())
	assert.NotNil(t, u.ResourceTemplates())
	assert.Empty(t, u.ResourceTemplates())
	assert.NotNil(t, u.Prompts())
	assert.Empty(t, u.Prompts())

	res, err := u.RefreshResources(ctx)
	require.NoError(t, err)
	assert.Empty(t, res)

	tmpls, err := u.RefreshResourceTemplates(ctx)
	require.NoError(t, err)
	assert.Empty(t, tmpls)

	prompts, err := u.RefreshPrompts(ctx)
	require.NoError(t, err)
	assert.Empty(t, prompts)
}

func TestPrimitivesMethodNotFoundToleranceAndRealErrors(t *testing.T) {
	tests := []struct {
		name           string
		flag           string
		code           int
		wantErrSubstr  string
		wantResCount   int
		wantTmplCount  int
		wantPromptCnt  int
		wantLogMethod  string
		refreshConfirm func(ctx context.Context, u *Upstream) (int, error)
	}{
		{
			name:          "resources/templates/list -32601 tolerated",
			flag:          "--templates-err-code",
			code:          int(jsonrpc.CodeMethodNotFound),
			wantResCount:  5,
			wantTmplCount: 0,
			wantPromptCnt: 4,
			wantLogMethod: "resources/templates/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshResourceTemplates(ctx)
				return len(v), err
			},
		},
		{
			name:          "resources/templates/list -31001 tolerated",
			flag:          "--templates-err-code",
			code:          codeUnsupportedMethod,
			wantResCount:  5,
			wantTmplCount: 0,
			wantPromptCnt: 4,
			wantLogMethod: "resources/templates/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshResourceTemplates(ctx)
				return len(v), err
			},
		},
		{
			name:          "resources/list -32601 tolerated",
			flag:          "--resources-err-code",
			code:          int(jsonrpc.CodeMethodNotFound),
			wantResCount:  0,
			wantTmplCount: 3,
			wantPromptCnt: 4,
			wantLogMethod: "resources/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshResources(ctx)
				return len(v), err
			},
		},
		{
			name:          "resources/list -31001 tolerated",
			flag:          "--resources-err-code",
			code:          codeUnsupportedMethod,
			wantResCount:  0,
			wantTmplCount: 3,
			wantPromptCnt: 4,
			wantLogMethod: "resources/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshResources(ctx)
				return len(v), err
			},
		},
		{
			name:          "prompts/list -32601 tolerated",
			flag:          "--prompts-err-code",
			code:          int(jsonrpc.CodeMethodNotFound),
			wantResCount:  5,
			wantTmplCount: 3,
			wantPromptCnt: 0,
			wantLogMethod: "prompts/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshPrompts(ctx)
				return len(v), err
			},
		},
		{
			name:          "prompts/list -31001 tolerated",
			flag:          "--prompts-err-code",
			code:          codeUnsupportedMethod,
			wantResCount:  5,
			wantTmplCount: 3,
			wantPromptCnt: 0,
			wantLogMethod: "prompts/list",
			refreshConfirm: func(ctx context.Context, u *Upstream) (int, error) {
				v, err := u.RefreshPrompts(ctx)
				return len(v), err
			},
		},
		{
			name:          "resources/list internal error -32603 fails connect",
			flag:          "--resources-err-code",
			code:          int(jsonrpc.CodeInternalError),
			wantErrSubstr: "list resources for upstream",
		},
		{
			name:          "resources/templates/list internal error -32603 fails connect",
			flag:          "--templates-err-code",
			code:          int(jsonrpc.CodeInternalError),
			wantErrSubstr: "list resource templates for upstream",
		},
		{
			name:          "prompts/list internal error -32603 fails connect",
			flag:          "--prompts-err-code",
			code:          int(jsonrpc.CodeInternalError),
			wantErrSubstr: "list prompts for upstream",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf syncBuffer
			logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			p := newTestPool(t, Options{Logger: logger})

			spec := mockSpec(t, "tolerate-srv", ScopeShared, "full", tc.flag, strconv.Itoa(tc.code))
			u, err := p.Acquire(context.Background(), "s1", "", spec)
			if tc.wantErrSubstr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErrSubstr)
				return
			}

			require.NoError(t, err)
			assert.Len(t, u.Resources(), tc.wantResCount)
			assert.Len(t, u.ResourceTemplates(), tc.wantTmplCount)
			assert.Len(t, u.Prompts(), tc.wantPromptCnt)
			assert.Contains(t, logBuf.String(), tc.wantLogMethod)

			cnt, err := tc.refreshConfirm(context.Background(), u)
			require.NoError(t, err)
			assert.Equal(t, 0, cnt)
		})
	}
}

func TestPrimitivesReadResourceGetPromptAndComplete(t *testing.T) {
	p := newTestPool(t, Options{})
	ctx := context.Background()
	u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "prim-srv", ScopeShared, "full"))
	require.NoError(t, err)

	t.Run("ReadResource table", func(t *testing.T) {
		tests := []struct {
			name         string
			uri          string
			withProgress bool
			wantText     string
			wantSteps    []string
			wantErr      bool
		}{
			{
				name:     "static resource",
				uri:      "file:///doc-1.md",
				wantText: "doc-1 content",
			},
			{
				name:     "template expanded resource",
				uri:      "file:///items/42",
				wantText: "item:file:///items/42",
			},
			{
				name:         "resource with progress notifications",
				uri:          "file:///progress",
				withProgress: true,
				wantText:     "progress-resource-done",
				wantSteps:    []string{"res-step-1", "res-step-2", "res-step-3"},
			},
			{
				name:    "unknown resource returns error",
				uri:     "file:///missing.txt",
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				var (
					mu      sync.Mutex
					updates []ProgressUpdate
					sink    ProgressSink
				)
				if tc.withProgress {
					sink = func(_ context.Context, upd ProgressUpdate) {
						mu.Lock()
						updates = append(updates, upd)
						mu.Unlock()
					}
				}
				res, err := u.ReadResource(ctx, tc.uri, sink)
				if tc.wantErr {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Len(t, res.Contents, 1)
				assert.Equal(t, tc.wantText, res.Contents[0].Text)
				if tc.withProgress {
					mu.Lock()
					gotMsgs := make([]string, len(updates))
					for i, upd := range updates {
						gotMsgs[i] = upd.Message
					}
					mu.Unlock()
					assert.Equal(t, tc.wantSteps, gotMsgs)
				}
			})
		}
	})

	t.Run("GetPrompt table", func(t *testing.T) {
		tests := []struct {
			name         string
			promptName   string
			args         map[string]string
			withProgress bool
			wantText     string
			wantSteps    []string
			wantErr      bool
		}{
			{
				name:       "prompt with arguments",
				promptName: "summarize",
				args:       map[string]string{"topic": "mcp", "tone": "brief"},
				wantText:   "Summarize mcp (brief)",
			},
			{
				name:         "prompt with progress notifications",
				promptName:   "progress_prompt",
				withProgress: true,
				wantText:     "progress-prompt-done",
				wantSteps:    []string{"prompt-step-1", "prompt-step-2", "prompt-step-3"},
			},
			{
				name:       "unknown prompt returns error",
				promptName: "nonexistent",
				wantErr:    true,
			},
			{
				name:       "missing required argument returns error",
				promptName: "summarize",
				args:       map[string]string{"tone": "brief"},
				wantErr:    true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				var (
					mu      sync.Mutex
					updates []ProgressUpdate
					sink    ProgressSink
				)
				if tc.withProgress {
					sink = func(_ context.Context, upd ProgressUpdate) {
						mu.Lock()
						updates = append(updates, upd)
						mu.Unlock()
					}
				}
				res, err := u.GetPrompt(ctx, tc.promptName, tc.args, sink)
				if tc.wantErr {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Len(t, res.Messages, 1)
				txt, ok := res.Messages[0].Content.(*mcp.TextContent)
				require.True(t, ok)
				assert.Equal(t, tc.wantText, txt.Text)
				if tc.withProgress {
					mu.Lock()
					gotMsgs := make([]string, len(updates))
					for i, upd := range updates {
						gotMsgs[i] = upd.Message
					}
					mu.Unlock()
					assert.Equal(t, tc.wantSteps, gotMsgs)
				}
			})
		}
	})

	t.Run("Complete table", func(t *testing.T) {
		tests := []struct {
			name        string
			params      *mcp.CompleteParams
			wantValues  []string
			wantHasMore bool
			wantErr     bool
		}{
			{
				name: "prompt completion by prefix",
				params: &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "alp"},
				},
				wantValues: []string{"alpha", "alpine"},
			},
			{
				name: "prompt completion with context arguments",
				params: &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "alp"},
					Context:  &mcp.CompleteContext{Arguments: map[string]string{"scope": "short"}},
				},
				wantValues: []string{"alpha"},
			},
			{
				name: "resource template completion",
				params: &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: "file:///items/{id}"},
					Argument: mcp.CompleteParamsArgument{Name: "id", Value: "item-1"},
				},
				wantValues:  []string{"item-1", "item-10"},
				wantHasMore: true,
			},
			{
				name:    "nil params rejected by server",
				params:  nil,
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				res, err := u.Complete(ctx, tc.params)
				if tc.wantErr {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tc.wantValues, res.Completion.Values)
				assert.Equal(t, tc.wantHasMore, res.Completion.HasMore)
			})
		}
	})
}

func TestPrimitivesEventsSubscriptionsAndListChanged(t *testing.T) {
	type updatedEvent struct {
		poolKey   string
		sessionID string
		rawURI    string
	}
	type listEvent struct {
		poolKey   string
		sessionID string
	}

	tests := []struct {
		name          string
		scope         string
		legacy        bool
		wantProtocol  string
		wantSessionID string
	}{
		{
			name:          "2026-07-28 shared scope",
			scope:         ScopeShared,
			legacy:        false,
			wantProtocol:  "2026-07-28",
			wantSessionID: "",
		},
		{
			name:          "2026-07-28 session scope",
			scope:         ScopeSession,
			legacy:        false,
			wantProtocol:  "2026-07-28",
			wantSessionID: "sess-1",
		},
		{
			name:          "2025-11-25 shared scope",
			scope:         ScopeShared,
			legacy:        true,
			wantProtocol:  LegacyProtocolVersion,
			wantSessionID: "",
		},
		{
			name:          "2025-11-25 session scope",
			scope:         ScopeSession,
			legacy:        true,
			wantProtocol:  LegacyProtocolVersion,
			wantSessionID: "sess-1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			updatedCh := make(chan updatedEvent, 8)
			resChangedCh := make(chan listEvent, 8)
			promptChangedCh := make(chan listEvent, 8)
			toolChangedCh := make(chan listEvent, 8)

			p := newTestPool(t, Options{
				Events: &UpstreamEventCallbacks{
					OnResourceUpdated: func(poolKey, sessionID, rawURI string) {
						updatedCh <- updatedEvent{poolKey: poolKey, sessionID: sessionID, rawURI: rawURI}
					},
					OnResourceListChanged: func(poolKey, sessionID string) {
						resChangedCh <- listEvent{poolKey: poolKey, sessionID: sessionID}
					},
					OnPromptListChanged: func(poolKey, sessionID string) {
						promptChangedCh <- listEvent{poolKey: poolKey, sessionID: sessionID}
					},
					OnToolListChanged: func(poolKey, sessionID string) {
						toolChangedCh <- listEvent{poolKey: poolKey, sessionID: sessionID}
					},
				},
			})

			ctx := context.Background()
			var extraArgs []string
			if tc.legacy {
				extraArgs = append(extraArgs, "--legacy")
			}
			spec := mockSpec(t, "ev-srv", tc.scope, "full", extraArgs...)
			u, err := p.Acquire(ctx, "sess-1", "", spec)
			require.NoError(t, err)

			stats := fetchFullStats(ctx, t, u)
			assert.Equal(t, tc.wantProtocol, stats.ProtocolVersion)

			if !tc.legacy {
				// On 2026-07-28, wait for the connect-time list_changed listen stream to register.
				require.Eventually(t, func() bool {
					return fetchFullStats(ctx, t, u).ListenCount >= 1
				}, 2*time.Second, 10*time.Millisecond)
			}

			// Subscribe -> wait for registration -> trigger update -> verify callback.
			const targetURI = "file:///doc-1.md"
			require.NoError(t, u.Subscribe(ctx, targetURI))
			require.Eventually(t, func() bool {
				return slices.Contains(fetchFullStats(ctx, t, u).SubscribedURIs, targetURI)
			}, 2*time.Second, 10*time.Millisecond)

			_, err = u.CallTool(ctx, "trigger_resource_update", json.RawMessage(`{"uri":"file:///doc-1.md"}`))
			require.NoError(t, err)

			select {
			case ev := <-updatedCh:
				assert.Equal(t, updatedEvent{
					poolKey:   "ev-srv",
					sessionID: tc.wantSessionID,
					rawURI:    targetURI,
				}, ev)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for OnResourceUpdated")
			}

			// Unsubscribe -> wait for server removal -> trigger update -> no callback arrives.
			require.NoError(t, u.Unsubscribe(ctx, targetURI))
			require.Eventually(t, func() bool {
				st := fetchFullStats(ctx, t, u)
				return st.UnsubscribeCalls >= 1 && !slices.Contains(st.SubscribedURIs, targetURI)
			}, 2*time.Second, 10*time.Millisecond)

			_, err = u.CallTool(ctx, "trigger_resource_update", json.RawMessage(`{"uri":"file:///doc-1.md"}`))
			require.NoError(t, err)
			select {
			case ev := <-updatedCh:
				t.Fatalf("unexpected OnResourceUpdated after Unsubscribe: %+v", ev)
			case <-time.After(100 * time.Millisecond):
			}

			// Trigger resource, prompt, and tool list_changed notifications.
			_, err = u.CallTool(ctx, "mutate_lists", json.RawMessage(`{
				"add_resource": "file:///dyn.md",
				"add_prompt":   "dyn_prompt",
				"add_tool":     "dyn_tool"
			}`))
			require.NoError(t, err)

			wantListEv := listEvent{poolKey: "ev-srv", sessionID: tc.wantSessionID}
			for _, pair := range []struct {
				label string
				ch    <-chan listEvent
			}{
				{label: "OnResourceListChanged", ch: resChangedCh},
				{label: "OnPromptListChanged", ch: promptChangedCh},
				{label: "OnToolListChanged", ch: toolChangedCh},
			} {
				select {
				case ev := <-pair.ch:
					assert.Equal(t, wantListEv, ev, pair.label)
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for %s", pair.label)
				}
			}
		})
	}
}

func TestPrimitivesEventsNilOpensZeroBackgroundListenStreams(t *testing.T) {
	tests := []struct {
		name           string
		events         *UpstreamEventCallbacks
		wantListenZero bool
	}{
		{
			name:           "Events nil opens zero listen streams",
			events:         nil,
			wantListenZero: true,
		},
		{
			name:           "Events with all nil callbacks opens zero listen streams",
			events:         &UpstreamEventCallbacks{},
			wantListenZero: true,
		},
		{
			name: "Events with only OnResourceUpdated opens zero connect-time listen streams",
			events: &UpstreamEventCallbacks{
				OnResourceUpdated: func(string, string, string) {},
			},
			wantListenZero: true,
		},
		{
			name: "Events with only OnResourceSubscriptionEnded opens zero connect-time listen streams",
			events: &UpstreamEventCallbacks{
				OnResourceSubscriptionEnded: func(string, string, string) {},
			},
			wantListenZero: true,
		},
		{
			name: "Events with OnResourceListChanged opens listen stream",
			events: &UpstreamEventCallbacks{
				OnResourceListChanged: func(string, string) {},
			},
			wantListenZero: false,
		},
		{
			name: "Events with OnPromptListChanged opens listen stream",
			events: &UpstreamEventCallbacks{
				OnPromptListChanged: func(string, string) {},
			},
			wantListenZero: false,
		},
		{
			name: "Events with OnToolListChanged opens listen stream",
			events: &UpstreamEventCallbacks{
				OnToolListChanged: func(string, string) {},
			},
			wantListenZero: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// A negative Fresh, so that only the callbacks ask for a stream.
			p := newTestPool(t, Options{Events: tc.events, Fresh: -1})
			ctx := context.Background()
			u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "listen-check", ScopeShared, "full"))
			require.NoError(t, err)

			if tc.wantListenZero {
				// Perform a round-trip after connect so any async connect-time goroutine would have run.
				_, err = u.ReadResource(ctx, "file:///doc-1.md", nil)
				require.NoError(t, err)
				time.Sleep(50 * time.Millisecond)
				stats := fetchFullStats(ctx, t, u)
				assert.Equal(t, "2026-07-28", stats.ProtocolVersion)
				assert.Equal(t, int32(0), stats.ListenCount)
				return
			}

			require.Eventually(t, func() bool {
				return fetchFullStats(ctx, t, u).ListenCount >= 1
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

func TestPrimitivesCallbackReentrantUpstreamCallDoesNotDeadlock(t *testing.T) {
	var (
		mu       sync.Mutex
		upstream *Upstream
		doneCh   = make(chan error, 1)
	)
	p := newTestPool(t, Options{
		Events: &UpstreamEventCallbacks{
			OnResourceListChanged: func(_, _ string) {
				mu.Lock()
				u := upstream
				mu.Unlock()
				if u == nil {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				res, err := u.RefreshResources(ctx)
				if err == nil && len(res) < 6 {
					err = errors.New("expected refreshed resources to include newly added item")
				}
				if err == nil {
					_, err = u.ReadResource(ctx, "file:///reentrant.md", nil)
				}
				select {
				case doneCh <- err:
				default:
				}
			},
		},
	})

	ctx := context.Background()
	u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "reentrant-srv", ScopeShared, "full", "--legacy"))
	require.NoError(t, err)
	mu.Lock()
	upstream = u
	mu.Unlock()

	_, err = u.CallTool(ctx, "mutate_lists", json.RawMessage(`{"add_resource":"file:///reentrant.md"}`))
	require.NoError(t, err)

	select {
	case cbErr := <-doneCh:
		require.NoError(t, cbErr)
	case <-time.After(3 * time.Second):
		t.Fatal("re-entrant upstream call inside event callback timed out / deadlocked")
	}
}

func TestPrimitivesSemaphoreAndCancelBehavior(t *testing.T) {
	startedFile := filepath.Join(t.TempDir(), "slow-started")
	p := newTestPool(t, Options{})
	ctx := context.Background()

	spec := mockSpec(t, "sem-srv", ScopeShared, "full", "--legacy", "--slow-started-file", startedFile)
	spec.MaxInflight = 1

	u, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)

	slowCtx, cancelSlow := context.WithCancel(ctx)
	slowErrCh := make(chan error, 1)
	go func() {
		_, callErr := u.ReadResource(slowCtx, "file:///slow", nil)
		slowErrCh <- callErr
	}()

	require.Eventually(t, func() bool {
		_, statErr := os.Stat(startedFile)
		return statErr == nil && u.Inflight() == 1
	}, 2*time.Second, 10*time.Millisecond)

	// While the single semaphore slot is occupied, ReadResource/GetPrompt/Complete block and honor ctx deadline.
	t.Run("bounded concurrency blocks ReadResource GetPrompt Complete", func(t *testing.T) {
		blockedCases := []struct {
			name string
			fn   func(context.Context) error
		}{
			{
				name: "ReadResource blocked on u.sem",
				fn: func(c context.Context) error {
					_, e := u.ReadResource(c, "file:///doc-1.md", nil)
					return e
				},
			},
			{
				name: "GetPrompt blocked on u.sem",
				fn: func(c context.Context) error {
					_, e := u.GetPrompt(c, "summarize", map[string]string{"topic": "x"}, nil)
					return e
				},
			},
			{
				name: "Complete blocked on u.sem",
				fn: func(c context.Context) error {
					_, e := u.Complete(c, &mcp.CompleteParams{
						Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
						Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "a"},
					})
					return e
				},
			},
		}

		for _, tc := range blockedCases {
			t.Run(tc.name, func(t *testing.T) {
				shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
				defer cancel()
				assert.ErrorIs(t, tc.fn(shortCtx), context.DeadlineExceeded)
			})
		}
	})

	// Subscribe and Unsubscribe MUST NOT block on u.sem.
	subCtx, cancelSub := context.WithTimeout(ctx, 1*time.Second)
	defer cancelSub()
	assert.NoError(t, u.Subscribe(subCtx, "file:///doc-1.md"))
	assert.NoError(t, u.Unsubscribe(subCtx, "file:///doc-1.md"))

	// Cancel in-flight slow ReadResource and verify slot releases cleanly.
	cancelSlow()
	require.ErrorIs(t, <-slowErrCh, context.Canceled)
	assert.Equal(t, 0, u.Inflight())
	assert.True(t, u.Healthy())

	// Also verify in-flight cancellation on GetPrompt and Complete keeps upstream healthy.
	inFlightCancelCases := []struct {
		name string
		fn   func(context.Context) error
	}{
		{
			name: "in-flight GetPrompt cancel",
			fn: func(c context.Context) error {
				_, e := u.GetPrompt(c, "slow_prompt", nil, nil)
				return e
			},
		},
		{
			name: "in-flight Complete cancel",
			fn: func(c context.Context) error {
				_, e := u.Complete(c, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "slow"},
				})
				return e
			},
		},
	}

	for _, tc := range inFlightCancelCases {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(startedFile)
			callCtx, cancelCall := context.WithCancel(ctx)
			errCh := make(chan error, 1)
			go func() { errCh <- tc.fn(callCtx) }()

			require.Eventually(t, func() bool {
				_, statErr := os.Stat(startedFile)
				return statErr == nil
			}, 2*time.Second, 10*time.Millisecond)

			cancelCall()
			require.ErrorIs(t, <-errCh, context.Canceled)
			assert.Equal(t, 0, u.Inflight())
			assert.True(t, u.Healthy())
		})
	}
}

func TestPrimitivesClosedAndCancelledNegativeCases(t *testing.T) {
	p := newTestPool(t, Options{TerminateDuration: time.Second}) // the server ends only on the signal after the first of these
	ctx := context.Background()
	u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "neg-srv", ScopeShared, "full", "--legacy"))
	require.NoError(t, err)

	completeParams := &mcp.CompleteParams{
		Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
		Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "a"},
	}

	methods := []struct {
		name string
		call func(context.Context) error
	}{
		{name: "RefreshResources", call: func(c context.Context) error { _, e := u.RefreshResources(c); return e }},
		{name: "RefreshResourceTemplates", call: func(c context.Context) error { _, e := u.RefreshResourceTemplates(c); return e }},
		{name: "RefreshPrompts", call: func(c context.Context) error { _, e := u.RefreshPrompts(c); return e }},
		{name: "ReadResource", call: func(c context.Context) error { _, e := u.ReadResource(c, "file:///doc-1.md", nil); return e }},
		{name: "GetPrompt", call: func(c context.Context) error {
			_, e := u.GetPrompt(c, "summarize", map[string]string{"topic": "x"}, nil)
			return e
		}},
		{name: "Complete", call: func(c context.Context) error { _, e := u.Complete(c, completeParams); return e }},
		{name: "Subscribe", call: func(c context.Context) error { return u.Subscribe(c, "file:///doc-1.md") }},
		{name: "Unsubscribe", call: func(c context.Context) error { return u.Unsubscribe(c, "file:///doc-1.md") }},
	}

	t.Run("pre-cancelled context on healthy upstream", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		for _, m := range methods {
			t.Run(m.name, func(t *testing.T) {
				require.ErrorIs(t, m.call(cancelledCtx), context.Canceled)
				assert.True(t, u.Healthy())
			})
		}
	})

	require.NoError(t, u.Close())
	t.Run("closed upstream returns ErrUpstreamClosed", func(t *testing.T) {
		for _, m := range methods {
			t.Run(m.name, func(t *testing.T) {
				assert.ErrorIs(t, m.call(ctx), ErrUpstreamClosed)
			})
		}
	})

	t.Run("subscribe and unsubscribe return error on server without subscription support", func(t *testing.T) {
		uLegacy, err := p.Acquire(ctx, "s1", "", mockSpec(t, "legacy-no-sub", ScopeShared, "legacy"))
		require.NoError(t, err)
		require.Error(t, uLegacy.Subscribe(ctx, "file:///doc-1.md"))
		assert.Error(t, uLegacy.Unsubscribe(ctx, "file:///doc-1.md"))
	})
}

func TestPrimitivesUnitHelpers(t *testing.T) {
	t.Run("clone helpers handle nil and logging capability", func(t *testing.T) {
		assert.Nil(t, cloneServerCapabilities(nil))
		assert.Nil(t, cloneResource(nil))
		assert.Nil(t, cloneResourceTemplate(nil))
		assert.Nil(t, clonePrompt(nil))
		assert.Nil(t, cloneAnnotations(nil))
		assert.Nil(t, cloneIcons(nil))
		assert.Nil(t, deepCloneMap(nil))
		assert.Empty(t, cloneResources(nil))
		assert.Empty(t, cloneResourceTemplates(nil))
		assert.Empty(t, clonePrompts(nil))

		//nolint:staticcheck // SA1019: verify deprecated Logging capability field is preserved by clone
		caps := &mcp.ServerCapabilities{
			Experimental: map[string]any{"flag": map[string]any{"v": true}},
			Extensions:   map[string]any{"ext/a": []any{"x"}},
			Completions:  &mcp.CompletionCapabilities{},
			Logging:      &mcp.LoggingCapabilities{},
			Prompts:      &mcp.PromptCapabilities{ListChanged: true},
			Resources:    &mcp.ResourceCapabilities{ListChanged: true, Subscribe: true},
			Tools:        &mcp.ToolCapabilities{ListChanged: true},
		}
		cloned := cloneServerCapabilities(caps)
		require.NotNil(t, cloned)
		//nolint:staticcheck // SA1019: verify deprecated Logging capability field is preserved by clone
		assert.NotNil(t, cloned.Logging)
		cloned.Experimental["flag"].(map[string]any)["v"] = false
		cloned.Extensions["ext/a"].([]any)[0] = "y"
		assert.Equal(t, true, caps.Experimental["flag"].(map[string]any)["v"])
		assert.Equal(t, "x", caps.Extensions["ext/a"].([]any)[0])
	})

	t.Run("isMethodUnsupportedError", func(t *testing.T) {
		assert.Nil(t, sessionCapabilities(nil))
		logUnsupportedList(nil, "test", "srv", "resources/list", errors.New("ignored"))
		assert.False(t, isMethodUnsupportedError(nil))
		assert.False(t, isMethodUnsupportedError(errors.New("plain")))
		assert.True(t, isMethodUnsupportedError(&jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound}))
		assert.True(t, isMethodUnsupportedError(&jsonrpc.Error{Code: codeUnsupportedMethod}))
		assert.False(t, isMethodUnsupportedError(&jsonrpc.Error{Code: jsonrpc.CodeInternalError}))
	})

	t.Run("eventDispatcher overflow, nil guards, and blocked callback close", func(t *testing.T) {
		var nilDisp *eventDispatcher
		nilDisp.configureClientOptions(&mcp.ClientOptions{})
		nilDisp.enqueue(upstreamEvent{kind: eventToolListChanged})
		nilDisp.close()
		assert.Nil(t, newEventDispatcher("s", "", nil, nil))
		assert.Nil(t, newEventDispatcher("s", "", &UpstreamEventCallbacks{}, nil))

		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		blockCh := make(chan struct{})
		startedCh := make(chan struct{}, 1)
		d := newEventDispatcher("overflow-srv", "s1", &UpstreamEventCallbacks{
			OnResourceUpdated: func(_, _, _ string) {
				select {
				case startedCh <- struct{}{}:
				default:
				}
				<-blockCh
			},
		}, logger)
		require.NotNil(t, d)

		// Nil / empty params are safely ignored.
		d.handleResourceUpdated(context.Background(), nil)
		d.handleResourceUpdated(context.Background(), &mcp.ResourceUpdatedNotificationRequest{})
		d.handleResourceUpdated(context.Background(), &mcp.ResourceUpdatedNotificationRequest{
			Params: &mcp.ResourceUpdatedNotificationParams{URI: ""},
		})

		// First event blocks worker; next eventQueueSize+10 overflow the queue without blocking.
		d.handleResourceUpdated(context.Background(), &mcp.ResourceUpdatedNotificationRequest{
			Params: &mcp.ResourceUpdatedNotificationParams{URI: "file:///0"},
		})
		<-startedCh

		for i := range eventQueueSize + 10 {
			d.enqueue(upstreamEvent{kind: eventResourceUpdated, rawURI: "file:///" + strconv.Itoa(i+1)})
		}
		assert.Contains(t, logBuf.String(), "dropped upstream event notification")

		// Close must return promptly (bounded by eventCloseGrace) even while callback is blocked.
		start := time.Now()
		d.close()
		assert.Less(t, time.Since(start), time.Second)
		close(blockCh)
		<-d.done

		// Enqueue after close is a clean no-op.
		d.enqueue(upstreamEvent{kind: eventResourceUpdated, rawURI: "file:///after-close"})
	})

	t.Run("acquireSlot returns ErrUpstreamClosed when upstream closes while waiting", func(t *testing.T) {
		u := &Upstream{
			sem:  make(chan struct{}, 1),
			done: make(chan struct{}),
			gate: newWorkGate(),
		}
		u.healthy.Store(true)
		u.sem <- struct{}{} // occupy single slot

		errCh := make(chan error, 1)
		go func() {
			_, _, err := u.acquireSlot(context.Background())
			errCh <- err
		}()
		time.Sleep(15 * time.Millisecond)
		u.healthy.Store(false)
		u.closeDone()

		assert.ErrorIs(t, <-errCh, ErrUpstreamClosed)
	})
}

type flushSignalResponseWriter struct {
	http.ResponseWriter
	onFlush func()
}

func (w *flushSignalResponseWriter) Flush() {
	if fl, ok := w.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
	if w.onFlush != nil {
		w.onFlush()
	}
}

func (w *flushSignalResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func TestPrimitivesHTTPFullAndEvents(t *testing.T) {
	tests := []struct {
		name        string
		useSSE      bool
		serverName  string
		wantVersion string
	}{
		{
			name:        "streamable HTTP upstream",
			useSSE:      false,
			serverName:  "http-full",
			wantVersion: LegacyProtocolVersion,
		},
		{
			name:        "legacy SSE upstream",
			useSSE:      true,
			serverName:  "sse-full",
			wantVersion: LegacyProtocolVersion,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mcpSrv, state := newFullMCPServer(fullMockConfig{})

			getReady := make(chan struct{})
			var getOnce sync.Once
			var baseHandler http.Handler
			if tc.useSSE {
				sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
				baseHandler = testutil.LegacySSEHandler(sseHandler, http.StatusMethodNotAllowed)
			} else {
				baseHandler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
			}

			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					w = &flushSignalResponseWriter{
						ResponseWriter: w,
						onFlush: func() {
							getOnce.Do(func() { close(getReady) })
						},
					}
				}
				baseHandler.ServeHTTP(w, r)
			}))

			updatedCh := make(chan string, 4)
			resChangedCh := make(chan string, 4)
			promptChangedCh := make(chan string, 4)

			p := newTestPool(t, Options{
				Events: &UpstreamEventCallbacks{
					OnResourceUpdated: func(poolKey, sessionID, rawURI string) {
						updatedCh <- poolKey + "|" + sessionID + "|" + rawURI
					},
					OnResourceListChanged: func(poolKey, sessionID string) {
						resChangedCh <- poolKey + "|" + sessionID
					},
					OnPromptListChanged: func(poolKey, sessionID string) {
						promptChangedCh <- poolKey + "|" + sessionID
					},
				},
			})

			ctx := context.Background()
			u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
				Name:      tc.serverName,
				Transport: TransportHTTP,
				URL:       ts.URL,
			})
			require.NoError(t, err)

			assert.Equal(t, tc.wantVersion, fetchFullStats(ctx, t, u).ProtocolVersion)
			assert.Len(t, u.Resources(), 5)
			assert.Len(t, u.ResourceTemplates(), 3)
			assert.Len(t, u.Prompts(), 4)
			require.NotNil(t, u.ServerCapabilities())
			assert.True(t, u.ServerCapabilities().Resources.Subscribe)

			// ReadResource + progress.
			var resUpdates []string
			var mu sync.Mutex
			readRes, err := u.ReadResource(ctx, "file:///progress", func(_ context.Context, upd ProgressUpdate) {
				mu.Lock()
				resUpdates = append(resUpdates, upd.Message)
				mu.Unlock()
			})
			require.NoError(t, err)
			require.Len(t, readRes.Contents, 1)
			assert.Equal(t, "progress-resource-done", readRes.Contents[0].Text)
			mu.Lock()
			gotResUpdates := slices.Clone(resUpdates)
			mu.Unlock()
			assert.Equal(t, []string{"res-step-1", "res-step-2", "res-step-3"}, gotResUpdates)

			// GetPrompt + progress.
			var promptUpdates []string
			promptRes, err := u.GetPrompt(ctx, "progress_prompt", nil, func(_ context.Context, upd ProgressUpdate) {
				mu.Lock()
				promptUpdates = append(promptUpdates, upd.Message)
				mu.Unlock()
			})
			require.NoError(t, err)
			require.Len(t, promptRes.Messages, 1)
			mu.Lock()
			gotPromptUpdates := slices.Clone(promptUpdates)
			mu.Unlock()
			assert.Equal(t, []string{"prompt-step-1", "prompt-step-2", "prompt-step-3"}, gotPromptUpdates)

			// Complete.
			compRes, err := u.Complete(ctx, &mcp.CompleteParams{
				Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: "file:///items/{id}"},
				Argument: mcp.CompleteParamsArgument{Name: "id", Value: "item-2"},
			})
			require.NoError(t, err)
			assert.Equal(t, []string{"item-2"}, compRes.Completion.Values)

			// Ensure the standalone GET SSE stream has flushed headers and registered before notifications.
			select {
			case <-getReady:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for HTTP SSE stream")
			}

			// Subscribe -> trigger update -> verify callback -> Unsubscribe.
			require.NoError(t, u.Subscribe(ctx, "file:///doc-1.md"))
			assert.Equal(t, int32(1), state.subscribeCalls.Load())
			_, err = u.CallTool(ctx, "trigger_resource_update", json.RawMessage(`{"uri":"file:///doc-1.md"}`))
			require.NoError(t, err)
			select {
			case got := <-updatedCh:
				assert.Equal(t, tc.serverName+"||file:///doc-1.md", got)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for HTTP OnResourceUpdated")
			}

			require.NoError(t, u.Unsubscribe(ctx, "file:///doc-1.md"))
			assert.Equal(t, int32(1), state.unsubscribeCalls.Load())

			// list_changed notifications over HTTP.
			_, err = u.CallTool(ctx, "mutate_lists", json.RawMessage(`{
				"add_resource": "file:///http-dyn.md",
				"add_prompt":   "http_dyn_prompt"
			}`))
			require.NoError(t, err)
			select {
			case got := <-resChangedCh:
				assert.Equal(t, tc.serverName+"|", got)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for HTTP OnResourceListChanged")
			}
			select {
			case got := <-promptChangedCh:
				assert.Equal(t, tc.serverName+"|", got)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for HTTP OnPromptListChanged")
			}
		})
	}
}

func TestPrimitivesHTTPSession404Reset(t *testing.T) {
	tests := []struct {
		name        string
		jsonRPCBody bool
		op          func(context.Context, *Upstream) error
	}{
		{
			name:        "plain 404 on ReadResource resets session",
			jsonRPCBody: false,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.ReadResource(ctx, "file:///doc-1.md", nil)
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on ReadResource resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.ReadResource(ctx, "file:///doc-1.md", nil)
				return err
			},
		},
		{
			name:        "plain 404 on GetPrompt resets session",
			jsonRPCBody: false,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.GetPrompt(ctx, "summarize", map[string]string{"topic": "x"}, nil)
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on GetPrompt resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.GetPrompt(ctx, "summarize", map[string]string{"topic": "x"}, nil)
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on Complete resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.Complete(ctx, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "summarize"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "a"},
				})
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on RefreshResources resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.RefreshResources(ctx)
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on RefreshResourceTemplates resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.RefreshResourceTemplates(ctx)
				return err
			},
		},
		{
			name:        "JSON-RPC 404 on RefreshPrompts resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				_, err := u.RefreshPrompts(ctx)
				return err
			},
		},
		{
			name:        "plain 404 on Subscribe resets session",
			jsonRPCBody: false,
			op: func(ctx context.Context, u *Upstream) error {
				return u.Subscribe(ctx, "file:///doc-1.md")
			},
		},
		{
			name:        "JSON-RPC 404 on Subscribe resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				return u.Subscribe(ctx, "file:///doc-1.md")
			},
		},
		{
			name:        "plain 404 on Unsubscribe resets session",
			jsonRPCBody: false,
			op: func(ctx context.Context, u *Upstream) error {
				return u.Unsubscribe(ctx, "file:///doc-1.md")
			},
		},
		{
			name:        "JSON-RPC 404 on Unsubscribe resets session",
			jsonRPCBody: true,
			op: func(ctx context.Context, u *Upstream) error {
				return u.Unsubscribe(ctx, "file:///doc-1.md")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu             sync.Mutex
				expiredSession string
			)
			mcpSrv, _ := newFullMCPServer(fullMockConfig{})
			streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)

			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sid := r.Header.Get(mcpSessionIDHeader)
				var rawBody []byte
				if r.Method == http.MethodPost && r.Body != nil {
					rawBody, _ = io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(rawBody))
				}

				mu.Lock()
				isExpired := sid != "" && sid == expiredSession
				mu.Unlock()

				if isExpired && r.Method == http.MethodPost {
					if tc.jsonRPCBody {
						var rpc struct {
							ID json.RawMessage `json:"id"`
						}
						_ = json.Unmarshal(rawBody, &rpc)
						id := rpc.ID
						if len(id) == 0 {
							id = json.RawMessage("1")
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusNotFound)
						_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"session expired"}}`, string(id))
						return
					}
					http.Error(w, "session not found", http.StatusNotFound)
					return
				}
				streamHandler.ServeHTTP(w, r)
			}))

			p := newTestPool(t, Options{})
			ctx := context.Background()
			spec := UpstreamSpec{
				Name:      "prim-reset-srv",
				Transport: TransportHTTP,
				URL:       ts.URL,
			}

			u1, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			firstSID := u1.session.ID()
			require.NotEmpty(t, firstSID)

			mu.Lock()
			expiredSession = firstSID
			mu.Unlock()

			err = tc.op(ctx, u1)
			require.ErrorIs(t, err, ErrSessionReset)
			assert.False(t, u1.Healthy())
			assert.Equal(t, ErrSessionReset.Error(), u1.lastError())
			require.ErrorIs(t, tc.op(ctx, u1), ErrUpstreamClosed)

			// Re-acquire establishes a brand new healthy session.
			u2, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			assert.NotSame(t, u1, u2)
			assert.True(t, u2.Healthy())

			readRes, err := u2.ReadResource(ctx, "file:///doc-1.md", nil)
			require.NoError(t, err)
			require.Len(t, readRes.Contents, 1)
			assert.Equal(t, "doc-1 content", readRes.Contents[0].Text)
		})
	}
}

func TestPrimitivesHTTPIntrospectAuthAndSessionErrors(t *testing.T) {
	tests := []struct {
		name       string
		failMethod string
		statusCode int
		wantErr    error
	}{
		{
			name:       "resources/list HTTP 401 returns ErrAuthRequired",
			failMethod: "resources/list",
			statusCode: http.StatusUnauthorized,
			wantErr:    auth.ErrAuthRequired,
		},
		{
			name:       "prompts/list HTTP 404 returns ErrSessionReset",
			failMethod: "prompts/list",
			statusCode: http.StatusNotFound,
			wantErr:    ErrSessionReset,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mcpSrv, _ := newFullMCPServer(fullMockConfig{})
			streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.Body != nil {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					if strings.Contains(string(body), `"`+tc.failMethod+`"`) {
						http.Error(w, http.StatusText(tc.statusCode), tc.statusCode)
						return
					}
				}
				streamHandler.ServeHTTP(w, r)
			}))

			p := newTestPool(t, Options{})
			_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
				Name:      "introspect-fail",
				Transport: TransportHTTP,
				URL:       ts.URL,
			})
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}
}

type sep2575SubHarness struct {
	srv            *mcp.Server
	url            string
	listenCount    atomic.Int32
	subscribeCount atomic.Int32

	mu               sync.Mutex
	rejectNextErr    error
	holdAck          <-chan struct{}
	listenStartedCh  chan string
	activeStreamDrop map[string]context.CancelFunc
	streamReturnErr  error
}

func newSEP2575SubHarness(t *testing.T, withSubscribe bool) *sep2575SubHarness {
	t.Helper()
	h := &sep2575SubHarness{
		listenStartedCh:  make(chan string, 16),
		activeStreamDrop: make(map[string]context.CancelFunc),
	}
	opts := &mcp.ServerOptions{}
	if withSubscribe {
		opts.SubscribeHandler = func(_ context.Context, _ *mcp.SubscribeRequest) error {
			h.subscribeCount.Add(1)
			h.mu.Lock()
			err := h.rejectNextErr
			h.mu.Unlock()
			return err
		}
		opts.UnsubscribeHandler = func(_ context.Context, _ *mcp.UnsubscribeRequest) error {
			return nil
		}
	}
	h.srv = mcp.NewServer(&mcp.Implementation{Name: "sep2575-sub-mock", Version: "1.0.0"}, opts)
	h.srv.AddResource(&mcp.Resource{
		URI:      "file:///doc-1.md",
		Name:     "doc-1",
		MIMEType: "text/plain",
	}, staticTextResourceHandler("doc-1"))

	h.srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != methodSubscriptionsListen {
				return next(ctx, method, req)
			}
			h.listenCount.Add(1)
			var uri string
			if mcp.HasParams(req) {
				if p, ok := req.GetParams().(*mcp.SubscriptionsListenParams); ok &&
					p != nil && p.Notifications != nil && len(p.Notifications.ResourceSubscriptions) > 0 {
					uri = p.Notifications.ResourceSubscriptions[0]
				}
			}

			h.mu.Lock()
			hold := h.holdAck
			h.mu.Unlock()
			if uri != "" {
				select {
				case h.listenStartedCh <- uri:
				default:
				}
			}
			if hold != nil {
				select {
				case <-hold:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}

			streamCtx, cancelStream := context.WithCancel(ctx)
			defer cancelStream()
			if uri != "" {
				h.mu.Lock()
				h.activeStreamDrop[uri] = cancelStream
				h.mu.Unlock()
			}

			res, err := next(streamCtx, method, req)
			if err == nil && ctx.Err() == nil && streamCtx.Err() != nil {
				h.mu.Lock()
				retErr := h.streamReturnErr
				h.mu.Unlock()
				if retErr != nil {
					return nil, retErr
				}
			}
			return res, err
		}
	})

	handler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return h.srv },
		&mcp.StreamableHTTPOptions{Stateless: true},
	)
	ts := newTestHTTPServer(t, handler)
	h.url = ts.URL
	return h
}

func (h *sep2575SubHarness) setHoldAck(ch <-chan struct{}) {
	h.mu.Lock()
	h.holdAck = ch
	h.mu.Unlock()
}

func (h *sep2575SubHarness) setRejectErr(err error) {
	h.mu.Lock()
	h.rejectNextErr = err
	h.mu.Unlock()
}

func (h *sep2575SubHarness) terminateStream(uri string, retErr error) bool {
	h.mu.Lock()
	h.streamReturnErr = retErr
	cancel := h.activeStreamDrop[uri]
	delete(h.activeStreamDrop, uri)
	h.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

func TestPrimitivesSEP2575ResourceSubscriptionLifecycle(t *testing.T) {
	type subEvent struct {
		serverName string
		sessionID  string
		rawURI     string
	}

	tests := []struct {
		name          string
		scope         string
		wantSessionID string
		terminateErr  error
	}{
		{
			name:          "shared scope graceful server termination",
			scope:         ScopeShared,
			wantSessionID: "",
			terminateErr:  nil,
		},
		{
			name:          "session scope error server termination",
			scope:         ScopeSession,
			wantSessionID: "sess-1",
			terminateErr:  &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "stream dropped"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newSEP2575SubHarness(t, true)
			updatedCh := make(chan subEvent, 8)
			endedCh := make(chan subEvent, 8)

			p := newTestPool(t, Options{
				Events: &UpstreamEventCallbacks{
					OnResourceUpdated: func(poolKey, sessionID, rawURI string) {
						updatedCh <- subEvent{serverName: poolKey, sessionID: sessionID, rawURI: rawURI}
					},
					OnResourceSubscriptionEnded: func(serverName, ownerSessionID, rawURI string) {
						endedCh <- subEvent{serverName: serverName, sessionID: ownerSessionID, rawURI: rawURI}
					},
				},
			})

			ctx := context.Background()
			u, err := p.Acquire(ctx, "sess-1", "", UpstreamSpec{
				Name:      "sep2575-srv",
				Transport: TransportHTTP,
				URL:       h.url,
				Scope:     tc.scope,
			})
			require.NoError(t, err)
			require.True(t, u.usesSEP2575())

			const targetURI = "file:///doc-1.md"

			// Hold the server before acknowledging and verify Subscribe blocks until acknowledged.
			releaseAck := make(chan struct{})
			h.setHoldAck(releaseAck)

			subErrCh := make(chan error, 1)
			go func() {
				subErrCh <- u.Subscribe(ctx, targetURI)
			}()

			select {
			case gotURI := <-h.listenStartedCh:
				require.Equal(t, targetURI, gotURI)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for server to receive subscriptions/listen")
			}

			select {
			case err := <-subErrCh:
				t.Fatalf("Subscribe returned before subscriptions/acknowledged: %v", err)
			case <-time.After(40 * time.Millisecond):
			}

			close(releaseAck)
			h.setHoldAck(nil)
			select {
			case err := <-subErrCh:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for Subscribe to complete after acknowledgement")
			}

			assert.Equal(t, int32(1), h.listenCount.Load())
			assert.Equal(t, int32(1), h.subscribeCount.Load())

			// Duplicate Subscribe fast-returns nil without opening another listen stream.
			require.NoError(t, u.Subscribe(ctx, targetURI))
			assert.Equal(t, int32(1), h.listenCount.Load())
			assert.Equal(t, int32(1), h.subscribeCount.Load())

			// Verify notifications arrive and OnResourceSubscriptionEnded has not fired.
			require.NoError(t, h.srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: targetURI}))
			select {
			case ev := <-updatedCh:
				assert.Equal(t, subEvent{serverName: "sep2575-srv", sessionID: tc.wantSessionID, rawURI: targetURI}, ev)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for OnResourceUpdated")
			}
			assert.Empty(t, endedCh)

			// Server unexpectedly terminates the listen stream -> callback fires and re-Subscribe opens fresh stream.
			require.True(t, h.terminateStream(targetURI, tc.terminateErr))
			select {
			case ev := <-endedCh:
				assert.Equal(t, subEvent{serverName: "sep2575-srv", sessionID: tc.wantSessionID, rawURI: targetURI}, ev)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for OnResourceSubscriptionEnded")
			}

			// Immediately re-subscribing must open a fresh listen stream instead of short-circuiting.
			require.NoError(t, u.Subscribe(ctx, targetURI))
			assert.Equal(t, int32(2), h.listenCount.Load())
			assert.Equal(t, int32(2), h.subscribeCount.Load())

			require.NoError(t, h.srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: targetURI}))
			select {
			case ev := <-updatedCh:
				assert.Equal(t, subEvent{serverName: "sep2575-srv", sessionID: tc.wantSessionID, rawURI: targetURI}, ev)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for OnResourceUpdated after re-subscribe")
			}

			// Client-initiated Unsubscribe must NOT trigger OnResourceSubscriptionEnded.
			require.NoError(t, u.Unsubscribe(ctx, targetURI))
			select {
			case ev := <-endedCh:
				t.Fatalf("unexpected OnResourceSubscriptionEnded after client Unsubscribe: %+v", ev)
			case <-time.After(80 * time.Millisecond):
			}
		})
	}
}

func TestPrimitivesSEP2575ResourceSubscriptionRejectionAndErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("SubscribeHandler rejection returns error synchronously and allows retry", func(t *testing.T) {
		h := newSEP2575SubHarness(t, true)
		h.setRejectErr(&jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "subscription forbidden"})
		endedCh := make(chan string, 4)

		p := newTestPool(t, Options{
			Events: &UpstreamEventCallbacks{
				OnResourceSubscriptionEnded: func(_, _, rawURI string) {
					endedCh <- rawURI
				},
			},
		})
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "reject-srv",
			Transport: TransportHTTP,
			URL:       h.url,
		})
		require.NoError(t, err)

		err = u.Subscribe(ctx, "file:///doc-1.md")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "subscription forbidden")

		select {
		case uri := <-endedCh:
			assert.Equal(t, "file:///doc-1.md", uri)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for OnResourceSubscriptionEnded on rejection")
		}

		// Clearing the rejection allows a subsequent Subscribe to open a fresh stream and succeed.
		h.setRejectErr(nil)
		require.NoError(t, u.Subscribe(ctx, "file:///doc-1.md"))
		assert.Equal(t, int32(2), h.listenCount.Load())
	})

	t.Run("server without subscribe capability returns ErrSubscriptionEnded", func(t *testing.T) {
		tests := []struct {
			name string
			spec func(t *testing.T) UpstreamSpec
		}{
			{
				name: "stateless HTTP 2026-07-28 without SubscribeHandler",
				spec: func(t *testing.T) UpstreamSpec {
					t.Helper()
					h := newSEP2575SubHarness(t, false)
					return UpstreamSpec{Name: "nosub-http", Transport: TransportHTTP, URL: h.url}
				},
			},
			{
				name: "stdio 2026-07-28 without Subscribe capability",
				spec: func(t *testing.T) UpstreamSpec {
					t.Helper()
					return mockSpec(t, "nosub-stdio", ScopeShared, "no-tools")
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				p := newTestPool(t, Options{})
				u, err := p.Acquire(ctx, "s1", "", tc.spec(t))
				require.NoError(t, err)
				require.True(t, u.usesSEP2575())

				err = u.Subscribe(ctx, "file:///doc-1.md")
				assert.ErrorIs(t, err, ErrSubscriptionEnded)
			})
		}
	})

	t.Run("caller cancellation while waiting cancels unacknowledged stream without ended callback", func(t *testing.T) {
		h := newSEP2575SubHarness(t, true)
		hold := make(chan struct{})
		defer close(hold)
		h.setHoldAck(hold)

		endedCh := make(chan string, 4)
		p := newTestPool(t, Options{
			Events: &UpstreamEventCallbacks{
				OnResourceSubscriptionEnded: func(_, _, rawURI string) {
					endedCh <- rawURI
				},
			},
		})
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "cancel-wait-srv",
			Transport: TransportHTTP,
			URL:       h.url,
		})
		require.NoError(t, err)

		subCtx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			errCh <- u.Subscribe(subCtx, "file:///doc-1.md")
		}()

		select {
		case <-h.listenStartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for subscriptions/listen")
		}

		cancel()
		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for cancelled Subscribe to return")
		}

		select {
		case uri := <-endedCh:
			t.Fatalf("unexpected OnResourceSubscriptionEnded on caller cancel: %s", uri)
		case <-time.After(80 * time.Millisecond):
		}
	})

	t.Run("concurrent Subscribe coalescing keeps stream alive when one waiter cancels", func(t *testing.T) {
		h := newSEP2575SubHarness(t, true)
		hold := make(chan struct{})
		h.setHoldAck(hold)

		p := newTestPool(t, Options{})
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "coalesce-srv",
			Transport: TransportHTTP,
			URL:       h.url,
		})
		require.NoError(t, err)

		ctx1, cancel1 := context.WithCancel(ctx)
		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)
		go func() { err1Ch <- u.Subscribe(ctx1, "file:///doc-1.md") }()

		select {
		case <-h.listenStartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for first Subscribe listen stream")
		}

		go func() { err2Ch <- u.Subscribe(ctx, "file:///doc-1.md") }()
		time.Sleep(30 * time.Millisecond)

		// Cancelling waiter 1 leaves waiter 2 attached to the single listen stream.
		cancel1()
		require.ErrorIs(t, <-err1Ch, context.Canceled)

		close(hold)
		h.setHoldAck(nil)
		require.NoError(t, <-err2Ch)
		assert.Equal(t, int32(1), h.listenCount.Load())
	})

	t.Run("Unsubscribe while Subscribe is waiting wakes waiter with context.Canceled", func(t *testing.T) {
		h := newSEP2575SubHarness(t, true)
		hold := make(chan struct{})
		defer close(hold)
		h.setHoldAck(hold)

		endedCh := make(chan string, 4)
		p := newTestPool(t, Options{
			Events: &UpstreamEventCallbacks{
				OnResourceSubscriptionEnded: func(_, _, rawURI string) {
					endedCh <- rawURI
				},
			},
		})
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "unsub-wait-srv",
			Transport: TransportHTTP,
			URL:       h.url,
		})
		require.NoError(t, err)

		errCh := make(chan error, 1)
		go func() { errCh <- u.Subscribe(ctx, "file:///doc-1.md") }()

		select {
		case <-h.listenStartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for subscriptions/listen")
		}

		require.NoError(t, u.Unsubscribe(ctx, "file:///doc-1.md"))
		require.ErrorIs(t, <-errCh, context.Canceled)

		select {
		case uri := <-endedCh:
			t.Fatalf("unexpected OnResourceSubscriptionEnded on Unsubscribe: %s", uri)
		case <-time.After(80 * time.Millisecond):
		}
	})

	t.Run("Upstream.Close while Subscribe is waiting returns ErrUpstreamClosed", func(t *testing.T) {
		h := newSEP2575SubHarness(t, true)
		hold := make(chan struct{})
		defer close(hold)
		h.setHoldAck(hold)

		endedCh := make(chan string, 4)
		p := newTestPool(t, Options{
			Events: &UpstreamEventCallbacks{
				OnResourceSubscriptionEnded: func(_, _, rawURI string) {
					endedCh <- rawURI
				},
			},
		})
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "close-wait-srv",
			Transport: TransportHTTP,
			URL:       h.url,
		})
		require.NoError(t, err)

		errCh := make(chan error, 1)
		go func() { errCh <- u.Subscribe(ctx, "file:///doc-1.md") }()

		select {
		case <-h.listenStartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for subscriptions/listen")
		}

		require.NoError(t, u.Close())
		select {
		case err := <-errCh:
			require.ErrorIs(t, err, ErrUpstreamClosed)
		case <-time.After(2 * time.Second):
			t.Fatal("Subscribe hung after Upstream.Close")
		}

		select {
		case uri := <-endedCh:
			t.Fatalf("unexpected OnResourceSubscriptionEnded on Close: %s", uri)
		case <-time.After(80 * time.Millisecond):
		}
	})

	t.Run("empty URI rejected on 2026-07-28 Subscribe and Unsubscribe", func(t *testing.T) {
		p := newTestPool(t, Options{})
		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "empty-uri-srv", ScopeShared, "full"))
		require.NoError(t, err)
		require.True(t, u.usesSEP2575())

		require.Error(t, u.Subscribe(ctx, ""))
		require.Error(t, u.Unsubscribe(ctx, ""))

		// Duplicate Subscribe on stdio 2026-07-28 fast-returns nil without re-subscribing.
		require.NoError(t, u.Subscribe(ctx, "file:///doc-1.md"))
		require.NoError(t, u.Subscribe(ctx, "file:///doc-1.md"))
		assert.Equal(t, int32(1), fetchFullStats(ctx, t, u).SubscribeCalls)
	})
}

func TestPrimitivesSEP2575HTTP404OnSubscribeResetsSession(t *testing.T) {
	tests := []struct {
		name        string
		jsonRPCBody bool
	}{
		{name: "plain 404 on 2026-07-28 subscriptions/listen", jsonRPCBody: false},
		{name: "JSON-RPC 404 on 2026-07-28 subscriptions/listen", jsonRPCBody: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mcpSrv, _ := newFullMCPServer(fullMockConfig{})
			streamHandler := mcp.NewStreamableHTTPHandler(
				func(*http.Request) *mcp.Server { return mcpSrv },
				&mcp.StreamableHTTPOptions{Stateless: true},
			)
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.Body != nil {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					if strings.Contains(string(body), `"subscriptions/listen"`) {
						if tc.jsonRPCBody {
							var rpc struct {
								ID json.RawMessage `json:"id"`
							}
							_ = json.Unmarshal(body, &rpc)
							id := rpc.ID
							if len(id) == 0 {
								id = json.RawMessage("1")
							}
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusNotFound)
							_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"session expired"}}`, string(id))
							return
						}
						http.Error(w, "session not found", http.StatusNotFound)
						return
					}
				}
				streamHandler.ServeHTTP(w, r)
			}))

			p := newTestPool(t, Options{})
			ctx := context.Background()
			u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
				Name:      "sep2575-404-srv",
				Transport: TransportHTTP,
				URL:       ts.URL,
			})
			require.NoError(t, err)
			require.True(t, u.usesSEP2575())

			err = u.Subscribe(ctx, "file:///doc-1.md")
			require.ErrorIs(t, err, ErrSessionReset)
			assert.False(t, u.Healthy())
			assert.Equal(t, ErrSessionReset.Error(), u.lastError())
			assert.ErrorIs(t, u.Subscribe(ctx, "file:///doc-1.md"), ErrUpstreamClosed)
		})
	}
}

func TestResourceSubTrackerUnitEdgeCases(t *testing.T) {
	var nilDisp *eventDispatcher
	nilDisp.notifyResourceSubscriptionEnded("file:///a")

	d := newEventDispatcher("srv", "", &UpstreamEventCallbacks{
		OnResourceUpdated: func(string, string, string) {},
	}, nil)
	require.NotNil(t, d)
	t.Cleanup(d.close)
	d.notifyResourceSubscriptionEnded("")
	d.notifyResourceSubscriptionEnded("file:///ignored-nil-cb")

	uNoSession := &Upstream{}
	assert.False(t, uNoSession.usesSEP2575())

	tr := newResourceSubTracker()
	tr.markAcknowledged(nil)
	tr.markAcknowledged([]string{"file:///untracked"})
	assert.False(t, tr.cancelWaiter(nil, "file:///missing", make(chan error, 1)))

	// failAll(nil) defaults to ErrUpstreamClosed and rejects subsequent beginSubscribe calls.
	tr.failAll(nil)
	_, _, err := tr.beginSubscribe(context.Background(), nil, "file:///after-close")
	assert.ErrorIs(t, err, ErrUpstreamClosed)
}
