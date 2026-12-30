package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func inspectBridgeCaps(ctx context.Context, t *testing.T, u *Upstream, opts CallOptions) bridgeCapsPayload {
	t.Helper()
	res, err := u.CallToolWithOptions(ctx, "inspect_caps", nil, opts)
	require.NoError(t, err)
	return decodeTextJSON[bridgeCapsPayload](t, res)
}

func flushRootsChangedCount(ctx context.Context, t *testing.T, u *Upstream) int32 {
	t.Helper()
	// Run a round-trip echo_ping barrier before inspect_caps so any prior
	// notifications/roots/list_changed frames are processed synchronously on the upstream.
	_, err := u.CallTool(ctx, "echo_ping", nil)
	require.NoError(t, err)
	return inspectBridgeCaps(ctx, t, u, CallOptions{}).RootsChangedCount
}

func newTestBridgeHTTPServer(t *testing.T, legacy bool) (*bridgeMockState, string) {
	t.Helper()
	srv, state := newBridgeMCPServer(bridgeMockConfig{legacy: legacy})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return srv
	}, nil)
	mux := http.NewServeMux()
	mux.Handle("/mcp", handler)
	ts := newTestHTTPServer(t, mux)
	return state, ts.URL + "/mcp"
}

func TestSessionBridgeCapabilitiesAndIsolation(t *testing.T) {
	tests := []struct {
		name            string
		scope           string
		extraArgs       []string
		bridge          func(invoked *atomic.Int32) *SessionBridge
		wantProtocol    string
		wantRootsV2     bool
		wantListChanged bool
		wantSampling    bool
		wantSampTools   bool
		wantSampCtx     bool
		wantElicit      bool
		wantElicitForm  bool
		wantElicitURL   bool
	}{
		{
			name:         "ScopeSession filtered capabilities basic sampling and form-only elicitation",
			scope:        ScopeSession,
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
			bridge: func(invoked *atomic.Int32) *SessionBridge {
				return &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
						return &mcp.ClientCapabilities{
							//nolint:staticcheck // SA1019: test verifies RootsV2 filtering
							RootsV2: &mcp.RootCapabilities{ListChanged: true},
							//nolint:staticcheck // SA1019: test verifies basic Sampling without Tools
							Sampling: &mcp.SamplingCapabilities{},
							Elicitation: &mcp.ElicitationCapabilities{
								Form: &mcp.FormElicitationCapabilities{},
							},
						}
					},
					//nolint:staticcheck // SA1019: test registers roots callback
					ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test returns ListRootsResult
						return &mcp.ListRootsResult{}, nil
					},
					//nolint:staticcheck // SA1019: test registers sampling callback
					CreateMessage: func(context.Context, string, *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test returns CreateMessageWithToolsResult
						return &mcp.CreateMessageWithToolsResult{Role: "assistant", Model: "m"}, nil
					},
					Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
						invoked.Add(1)
						return &mcp.ElicitResult{Action: "decline"}, nil
					},
				}
			},
			wantRootsV2:     true,
			wantListChanged: true,
			wantSampling:    true,
			wantSampTools:   false,
			wantElicit:      true,
			wantElicitForm:  true,
			wantElicitURL:   false,
		},
		{
			name:         "ScopeSession full capabilities on 2026-07-28",
			scope:        ScopeSession,
			wantProtocol: sep2575ProtocolVersion,
			bridge: func(*atomic.Int32) *SessionBridge {
				return &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
						return &mcp.ClientCapabilities{
							//nolint:staticcheck // SA1019: test verifies RootsV2
							RootsV2: &mcp.RootCapabilities{ListChanged: false},
							//nolint:staticcheck // SA1019: test verifies Sampling with Tools and Context
							Sampling: &mcp.SamplingCapabilities{
								//nolint:staticcheck // SA1019: test verifies Sampling.Tools
								Tools: &mcp.SamplingToolsCapabilities{},
								//nolint:staticcheck // SA1019: test verifies Sampling.Context
								Context: &mcp.SamplingContextCapabilities{},
							},
							Elicitation: &mcp.ElicitationCapabilities{
								Form: &mcp.FormElicitationCapabilities{},
								URL:  &mcp.URLElicitationCapabilities{},
							},
						}
					},
				}
			},
			wantRootsV2:     true,
			wantListChanged: false,
			wantSampling:    true,
			wantSampTools:   true,
			wantSampCtx:     true,
			wantElicit:      true,
			wantElicitForm:  true,
			wantElicitURL:   true,
		},
		{
			name:         "ScopeSession CapabilitiesForServer returning empty disables handlers and capabilities",
			scope:        ScopeSession,
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
			bridge: func(invoked *atomic.Int32) *SessionBridge {
				return &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
						return &mcp.ClientCapabilities{}
					},
					//nolint:staticcheck // SA1019: verify callback is NOT registered when RootsV2 is nil
					ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test stub
						return &mcp.ListRootsResult{}, nil
					},
					//nolint:staticcheck // SA1019: verify callback is NOT registered when Sampling is nil
					CreateMessage: func(context.Context, string, *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test stub
						return &mcp.CreateMessageWithToolsResult{Role: "assistant", Model: "m"}, nil
					},
					Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
						invoked.Add(1)
						return &mcp.ElicitResult{Action: "accept"}, nil
					},
				}
			},
		},
		{
			name:         "ScopeSession CapabilitiesForServer returning nil disables all capabilities",
			scope:        ScopeSession,
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
			bridge: func(*atomic.Int32) *SessionBridge {
				return &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities { return nil },
				}
			},
		},
		{
			name:         "ScopeSession nil CapabilitiesForServer infers capabilities from handlers",
			scope:        ScopeSession,
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
			bridge: func(*atomic.Int32) *SessionBridge {
				return &SessionBridge{
					//nolint:staticcheck // SA1019: test default capability inference
					ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
						//nolint:staticcheck // SA1019: test stub
						return &mcp.ListRootsResult{}, nil
					},
					//nolint:staticcheck // SA1019: test default capability inference
					CreateMessage: func(context.Context, string, *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error) {
						//nolint:staticcheck // SA1019: test stub
						return &mcp.CreateMessageWithToolsResult{Role: "assistant", Model: "m"}, nil
					},
					Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
						return &mcp.ElicitResult{Action: "decline"}, nil
					},
				}
			},
			wantRootsV2:     true,
			wantListChanged: true,
			wantSampling:    true,
			wantSampTools:   true,
			wantElicit:      true,
			wantElicitForm:  true,
		},
		{
			name:         "ScopeShared NEVER advertises bridge capabilities or invokes bridge callbacks",
			scope:        ScopeShared,
			extraArgs:    []string{"--legacy"},
			wantProtocol: LegacyProtocolVersion,
			bridge: func(invoked *atomic.Int32) *SessionBridge {
				return &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
						invoked.Add(1)
						return &mcp.ClientCapabilities{
							//nolint:staticcheck // SA1019: verify shared scope ignores bridge
							RootsV2: &mcp.RootCapabilities{ListChanged: true},
							//nolint:staticcheck // SA1019: verify shared scope ignores bridge
							Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
							Elicitation: &mcp.ElicitationCapabilities{
								Form: &mcp.FormElicitationCapabilities{},
								URL:  &mcp.URLElicitationCapabilities{},
							},
						}
					},
					//nolint:staticcheck // SA1019: verify shared scope ignores bridge
					ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test stub
						return &mcp.ListRootsResult{}, nil
					},
					//nolint:staticcheck // SA1019: verify shared scope ignores bridge
					CreateMessage: func(context.Context, string, *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error) {
						invoked.Add(1)
						//nolint:staticcheck // SA1019: test stub
						return &mcp.CreateMessageWithToolsResult{Role: "assistant", Model: "m"}, nil
					},
					Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
						invoked.Add(1)
						return &mcp.ElicitResult{Action: "accept"}, nil
					},
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			ctx := context.Background()

			var invoked atomic.Int32
			p.SetSessionBridge("s1", tc.bridge(&invoked))

			spec := mockSpec(t, "cap-srv", tc.scope, "bridge", tc.extraArgs...)
			u, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)

			assert.Equal(t, tc.wantProtocol, u.ProtocolVersion())
			caps := inspectBridgeCaps(ctx, t, u, CallOptions{})
			assert.Equal(t, tc.wantProtocol, caps.ProtocolVersion)
			assert.Equal(t, tc.wantRootsV2, caps.HasRootsV2)
			assert.Equal(t, tc.wantListChanged, caps.RootsListChanged)
			assert.Equal(t, tc.wantSampling, caps.HasSampling)
			assert.Equal(t, tc.wantSampTools, caps.HasSamplingTools)
			assert.Equal(t, tc.wantSampCtx, caps.HasSamplingContext)
			assert.Equal(t, tc.wantElicit, caps.HasElicitation)
			assert.Equal(t, tc.wantElicitForm, caps.HasElicitationForm)
			assert.Equal(t, tc.wantElicitURL, caps.HasElicitationURL)

			if !tc.wantRootsV2 {
				_, err := u.CallTool(ctx, "trigger_list_roots", nil)
				require.Error(t, err)
				_, err = u.CallTool(ctx, "trigger_sampling", nil)
				require.Error(t, err)
				_, err = u.CallTool(ctx, "trigger_elicit", nil)
				require.Error(t, err)
				assert.Equal(t, int32(0), invoked.Load(), "disabled/shared capabilities must never invoke bridge callbacks")
			}
			if tc.scope == ScopeShared {
				assert.Empty(t, p.SessionUpstreams("s1"))
			}
		})
	}
}

func TestSessionBridgeRootsDynamicAndSyncRoots(t *testing.T) {
	protocols := []struct {
		name      string
		extraArgs []string
		wantProto string
	}{
		{name: "2025-11-25 legacy RPC", extraArgs: []string{"--legacy"}, wantProto: LegacyProtocolVersion},
		{name: "2026-07-28 MRTR auto", wantProto: sep2575ProtocolVersion},
	}

	for _, tc := range protocols {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			ctx := context.Background()

			var mu sync.Mutex
			//nolint:staticcheck // SA1019: test verifies dynamic roots/list middleware
			currentRoots := []*mcp.Root{{URI: "file:///workspace-a", Name: "ws-a"}}
			var returnNilResult bool
			var returnNilSlice bool
			var returnErr error
			var gotServer string

			p.SetSessionBridge("s1", &SessionBridge{
				CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
					return &mcp.ClientCapabilities{
						//nolint:staticcheck // SA1019: test enables RootsV2
						RootsV2: &mcp.RootCapabilities{ListChanged: true},
					}
				},
				//nolint:staticcheck // SA1019: test verifies dynamic roots/list callback
				ListRoots: func(_ context.Context, serverName string) (*mcp.ListRootsResult, error) {
					mu.Lock()
					defer mu.Unlock()
					gotServer = serverName
					if returnErr != nil {
						return nil, returnErr
					}
					if returnNilResult {
						return nil, nil
					}
					if returnNilSlice {
						//nolint:staticcheck // SA1019: test returns nil Roots slice normalization
						return &mcp.ListRootsResult{Roots: nil}, nil
					}
					//nolint:staticcheck // SA1019: test returns ListRootsResult
					return &mcp.ListRootsResult{Roots: currentRoots}, nil
				},
			})

			u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "roots-srv", ScopeSession, "bridge", tc.extraArgs...))
			require.NoError(t, err)
			assert.Equal(t, tc.wantProto, u.ProtocolVersion())

			res, err := u.CallTool(ctx, "trigger_list_roots", nil)
			require.NoError(t, err)
			payload := decodeTextJSON[bridgeRootsPayload](t, res)
			require.Len(t, payload.Roots, 1)
			assert.Equal(t, "file:///workspace-a", payload.Roots[0].URI)
			assert.Equal(t, "roots-srv", gotServer)

			// Update roots dynamically without calling SyncRoots; middleware serves live list.
			mu.Lock()
			//nolint:staticcheck // SA1019: test updates dynamic roots slice
			currentRoots = []*mcp.Root{
				{URI: "file:///workspace-a", Name: "ws-a"},
				{URI: "file:///workspace-b", Name: "ws-b"},
			}
			mu.Unlock()

			res, err = u.CallTool(ctx, "trigger_list_roots", nil)
			require.NoError(t, err)
			payload = decodeTextJSON[bridgeRootsPayload](t, res)
			require.Len(t, payload.Roots, 2)
			assert.Equal(t, "file:///workspace-b", payload.Roots[1].URI)

			// Nil result and nil slice normalize cleanly to empty roots array.
			mu.Lock()
			returnNilResult = true
			mu.Unlock()
			res, err = u.CallTool(ctx, "trigger_list_roots", nil)
			require.NoError(t, err)
			assert.Empty(t, decodeTextJSON[bridgeRootsPayload](t, res).Roots)

			mu.Lock()
			returnNilResult = false
			returnNilSlice = true
			mu.Unlock()
			res, err = u.CallTool(ctx, "trigger_list_roots", nil)
			require.NoError(t, err)
			assert.Empty(t, decodeTextJSON[bridgeRootsPayload](t, res).Roots)

			// Callback errors propagate cleanly.
			mu.Lock()
			returnNilSlice = false
			returnErr = errors.New("roots denied")
			mu.Unlock()
			_, err = u.CallTool(ctx, "trigger_list_roots", nil)
			assert.Error(t, err)
		})
	}

	t.Run("SyncRoots diff avoids spurious notifications and notifies once on add rename replace remove", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		p.SetSessionBridge("s1", &SessionBridge{
			CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
				return &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
				}
			},
			//nolint:staticcheck // SA1019: test stub
			ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
				//nolint:staticcheck // SA1019: test stub
				return &mcp.ListRootsResult{}, nil
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "sync-roots", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		// Seed empty observed roots via roots/list; seeding emits 0 notifications.
		res, err := u.CallTool(ctx, "trigger_list_roots", nil)
		require.NoError(t, err)
		assert.Empty(t, decodeTextJSON[bridgeRootsPayload](t, res).Roots)
		assert.Equal(t, int32(0), flushRootsChangedCount(ctx, t, u))

		// Empty SyncRoots matching observed empty set is a no-op (0 notifications).
		u.SyncRoots(nil)
		assert.Equal(t, int32(0), flushRootsChangedCount(ctx, t, u))

		// Add initial root (ignoring nil / empty URI entries).
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{nil, {URI: ""}, {URI: "file:///a", Name: "A"}})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		// Identical SyncRoots produces zero additional notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///a", Name: "A"}})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		// Renaming an existing URI fires one notification.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///a", Name: "A-renamed"}})
		assert.Equal(t, int32(2), flushRootsChangedCount(ctx, t, u))

		// Replacing URI fires exactly ONE notification (not two).
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///b", Name: "B"}})
		assert.Equal(t, int32(3), flushRootsChangedCount(ctx, t, u))

		// Repeating replaced set fires zero additional notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///b", Name: "B"}})
		assert.Equal(t, int32(3), flushRootsChangedCount(ctx, t, u))

		// Removing all roots fires one notification; repeating empty fires none.
		u.SyncRoots(nil)
		assert.Equal(t, int32(4), flushRootsChangedCount(ctx, t, u))
		u.SyncRoots(nil)
		assert.Equal(t, int32(4), flushRootsChangedCount(ctx, t, u))

		// Nil and closed upstream SyncRoots calls are safe no-ops.
		var nilUpstream *Upstream
		nilUpstream.SyncRoots(nil)
		require.NoError(t, u.Close())
		//nolint:staticcheck // SA1019: test verifies closed upstream SyncRoots no-op
		u.SyncRoots([]*mcp.Root{{URI: "file:///c"}})
	})

	t.Run("SyncRoots removes initial root observed via roots/list and replaces with single notification", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		p.SetSessionBridge("s1", &SessionBridge{
			CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
				return &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
				}
			},
			//nolint:staticcheck // SA1019: test returns initial root
			ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
				//nolint:staticcheck // SA1019: test returns initial root
				return &mcp.ListRootsResult{
					Roots: []*mcp.Root{{URI: "file:///r1", Name: "r1"}},
				}, nil
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "initial-root-rm", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		// Upstream reads initial root via roots/list; seeding emits zero notifications.
		res, err := u.CallTool(ctx, "trigger_list_roots", nil)
		require.NoError(t, err)
		payload := decodeTextJSON[bridgeRootsPayload](t, res)
		require.Len(t, payload.Roots, 1)
		assert.Equal(t, "file:///r1", payload.Roots[0].URI)
		assert.Equal(t, int32(0), flushRootsChangedCount(ctx, t, u))

		// Syncing identical observed root emits 0 notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
		assert.Equal(t, int32(0), flushRootsChangedCount(ctx, t, u))

		// Removing all initial roots before any AddRoots emits exactly 1 notification.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		// Repeating empty emits 0 additional notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		// Re-adding r1 emits 1 notification.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
		assert.Equal(t, int32(2), flushRootsChangedCount(ctx, t, u))

		// Replacing r1 with r2 emits exactly 1 notification (NOT 2).
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///r2", Name: "r2"}})
		assert.Equal(t, int32(3), flushRootsChangedCount(ctx, t, u))

		// Unchanged r2 emits 0 additional notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///r2", Name: "r2"}})
		assert.Equal(t, int32(3), flushRootsChangedCount(ctx, t, u))
	})

	t.Run("SyncRoots unseeded empty emits once then deduplicates", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		p.SetSessionBridge("s1", &SessionBridge{
			CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
				return &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
				}
			},
			//nolint:staticcheck // SA1019: test stub
			ListRoots: func(context.Context, string) (*mcp.ListRootsResult, error) {
				//nolint:staticcheck // SA1019: test stub
				return &mcp.ListRootsResult{}, nil
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "unseeded-empty", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		// Without any prior roots/list, SyncRoots([]) notifies once then deduplicates.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		u.SyncRoots(nil)
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))
	})

	t.Run("SyncRoots static fallback without ListRoots keeps client roots accurate", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		p.SetSessionBridge("s1", &SessionBridge{
			CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
				return &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test enables RootsV2 without dynamic ListRoots middleware
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
				}
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "static-roots", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		u.SyncRoots(nil)
		assert.Equal(t, int32(0), flushRootsChangedCount(ctx, t, u))

		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{nil, {URI: ""}, {URI: "file:///s1", Name: "S1"}})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))
		res, err := u.CallTool(ctx, "trigger_list_roots", nil)
		require.NoError(t, err)
		payload := decodeTextJSON[bridgeRootsPayload](t, res)
		require.Len(t, payload.Roots, 1)
		assert.Equal(t, "file:///s1", payload.Roots[0].URI)

		// Unchanged static roots emit zero notifications.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///s1", Name: "S1"}})
		assert.Equal(t, int32(1), flushRootsChangedCount(ctx, t, u))

		// Rename updates stored root name.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///s1", Name: "S1-v2"}})
		assert.Equal(t, int32(2), flushRootsChangedCount(ctx, t, u))

		// Replace removes old URI and adds new URI on mcp.Client.
		//nolint:staticcheck // SA1019: test invokes SyncRoots
		u.SyncRoots([]*mcp.Root{{URI: "file:///s2", Name: "S2"}})
		res, err = u.CallTool(ctx, "trigger_list_roots", nil)
		require.NoError(t, err)
		payload = decodeTextJSON[bridgeRootsPayload](t, res)
		require.Len(t, payload.Roots, 1)
		assert.Equal(t, "file:///s2", payload.Roots[0].URI)

		// Remove all clears mcp.Client roots.
		u.SyncRoots(nil)
		res, err = u.CallTool(ctx, "trigger_list_roots", nil)
		require.NoError(t, err)
		assert.Empty(t, decodeTextJSON[bridgeRootsPayload](t, res).Roots)
	})

	t.Run("NotifyRootsChanged", func(t *testing.T) {
		notifyTests := []struct {
			name         string
			extraArgs    []string
			listChanged  bool
			dynamicRoots bool
			wantDelta    int32
		}{
			{
				name:         "legacy dynamic roots emits one notification",
				extraArgs:    []string{"--legacy"},
				listChanged:  true,
				dynamicRoots: true,
				wantDelta:    1,
			},
			{
				name:         "2026-07-28 dynamic roots emits one notification without ListRoots",
				listChanged:  true,
				dynamicRoots: true,
				wantDelta:    1,
			},
			{
				name:         "dynamic roots with ListChanged false emits zero notifications",
				extraArgs:    []string{"--legacy"},
				listChanged:  false,
				dynamicRoots: true,
				wantDelta:    0,
			},
			{
				name:         "static roots without ListRoots middleware emits zero and does not inject trigger URI",
				extraArgs:    []string{"--legacy"},
				listChanged:  true,
				dynamicRoots: false,
				wantDelta:    0,
			},
		}

		for _, tc := range notifyTests {
			t.Run(tc.name, func(t *testing.T) {
				p := newTestPool(t, Options{})
				ctx := context.Background()

				bridge := &SessionBridge{
					CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
						return &mcp.ClientCapabilities{
							//nolint:staticcheck // SA1019: test configures RootsV2.ListChanged
							RootsV2: &mcp.RootCapabilities{ListChanged: tc.listChanged},
						}
					},
				}
				if tc.dynamicRoots {
					//nolint:staticcheck // SA1019: test enables dynamic roots middleware
					bridge.ListRoots = func(context.Context, string) (*mcp.ListRootsResult, error) {
						//nolint:staticcheck // SA1019: test returns initial root
						return &mcp.ListRootsResult{
							Roots: []*mcp.Root{{URI: "file:///r1", Name: "r1"}},
						}, nil
					}
				}
				p.SetSessionBridge("s1", bridge)

				u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "notify-roots", ScopeSession, "bridge", tc.extraArgs...))
				require.NoError(t, err)

				u.NotifyRootsChanged()
				assert.Equal(t, tc.wantDelta, flushRootsChangedCount(ctx, t, u))

				if tc.dynamicRoots && tc.listChanged {
					// Seed via SyncRoots, confirm unchanged is deduplicated, then NotifyRootsChanged invalidates cache.
					//nolint:staticcheck // SA1019: test invokes SyncRoots
					u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
					assert.Equal(t, tc.wantDelta+1, flushRootsChangedCount(ctx, t, u))
					//nolint:staticcheck // SA1019: test invokes SyncRoots
					u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
					assert.Equal(t, tc.wantDelta+1, flushRootsChangedCount(ctx, t, u))

					u.NotifyRootsChanged()
					assert.Equal(t, tc.wantDelta+2, flushRootsChangedCount(ctx, t, u))

					// Because NotifyRootsChanged cleared rootsObserved, syncing the same root emits once.
					//nolint:staticcheck // SA1019: test invokes SyncRoots
					u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
					assert.Equal(t, tc.wantDelta+3, flushRootsChangedCount(ctx, t, u))
					//nolint:staticcheck // SA1019: test invokes SyncRoots
					u.SyncRoots([]*mcp.Root{{URI: "file:///r1", Name: "r1"}})
					assert.Equal(t, tc.wantDelta+3, flushRootsChangedCount(ctx, t, u))
				}

				if !tc.dynamicRoots {
					res, err := u.CallTool(ctx, "trigger_list_roots", nil)
					require.NoError(t, err)
					assert.Empty(t, decodeTextJSON[bridgeRootsPayload](t, res).Roots)
				}

				require.NoError(t, u.Close())
				u.NotifyRootsChanged()
			})
		}

		// Nil and zero-value Upstream NotifyRootsChanged calls are safe no-ops.
		var nilUpstream *Upstream
		nilUpstream.NotifyRootsChanged()
		(&Upstream{}).NotifyRootsChanged()
	})
}

func TestSessionBridgeSamplingAndElicitation(t *testing.T) {
	tests := []struct {
		name      string
		useHTTP   bool
		extraArgs []string
		wantProto string
	}{
		{name: "stdio 2025-11-25 legacy", extraArgs: []string{"--legacy"}, wantProto: LegacyProtocolVersion},
		{name: "stdio 2026-07-28 MRTR auto", wantProto: sep2575ProtocolVersion},
		{name: "HTTP Streamable stateful 2025-11-25", useHTTP: true, wantProto: LegacyProtocolVersion},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var spec UpstreamSpec
			if tc.useHTTP {
				_, endpoint := newTestBridgeHTTPServer(t, true)
				spec = UpstreamSpec{
					Name:      "bi-srv",
					Transport: TransportHTTP,
					URL:       endpoint,
					Scope:     ScopeSession,
				}
			} else {
				spec = mockSpec(t, "bi-srv", ScopeSession, "bridge", tc.extraArgs...)
			}

			// Create pool after httptest.Server so LIFO t.Cleanup closes pool sessions
			// before httptest.Server.Close waits for active SSE connections.
			p := newTestPool(t, Options{})
			ctx := context.Background()

			completeCh := make(chan string, 4)
			var lastSampleServer, lastElicitServer string
			var sawSamplingTools atomic.Bool

			p.SetSessionBridge("s1", &SessionBridge{
				CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
					return &mcp.ClientCapabilities{
						//nolint:staticcheck // SA1019: test enables Sampling.Tools
						Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
						Elicitation: &mcp.ElicitationCapabilities{
							Form: &mcp.FormElicitationCapabilities{},
							URL:  &mcp.URLElicitationCapabilities{},
						},
					}
				},
				//nolint:staticcheck // SA1019: test handles CreateMessage
				CreateMessage: func(_ context.Context, serverName string, params *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error) {
					lastSampleServer = serverName
					if len(params.Tools) > 0 {
						sawSamplingTools.Store(true)
						//nolint:staticcheck // SA1019: test returns tool_use sampling result
						return &mcp.CreateMessageWithToolsResult{
							Model:      "mock-llm-tools",
							Role:       "assistant",
							StopReason: "toolUse",
							Content: []mcp.Content{
								&mcp.TextContent{Text: "calling tool"},
								&mcp.ToolUseContent{ID: "call-1", Name: params.Tools[0].Name, Input: map[string]any{"city": "NYC"}},
							},
						}, nil
					}
					//nolint:staticcheck // SA1019: test returns basic text sampling result
					return &mcp.CreateMessageWithToolsResult{
						Model:      "mock-llm-basic",
						Role:       "assistant",
						StopReason: "endTurn",
						Content:    []mcp.Content{&mcp.TextContent{Text: "sampled-ok"}},
					}, nil
				},
				Elicit: func(_ context.Context, serverName string, params *mcp.ElicitParams) (*mcp.ElicitResult, error) {
					lastElicitServer = serverName
					if params.Mode == "url" {
						assert.Equal(t, "https://auth.example.com/start", params.URL)
						return &mcp.ElicitResult{Action: "accept"}, nil
					}
					return &mcp.ElicitResult{
						Action:  "accept",
						Content: map[string]any{"approved": true},
					}, nil
				},
				OnElicitationComplete: func(serverName string, params *mcp.ElicitationCompleteParams) {
					completeCh <- serverName + ":" + params.ElicitationID
				},
			})

			u, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			assert.Equal(t, tc.wantProto, u.ProtocolVersion())

			// 1. Basic sampling
			res, err := u.CallTool(ctx, "trigger_sampling", json.RawMessage(`{"with_tools":false,"prompt":"hi"}`))
			require.NoError(t, err)
			sp := decodeTextJSON[bridgeSamplingPayload](t, res)
			assert.Equal(t, "bi-srv", lastSampleServer)
			assert.Equal(t, "mock-llm-basic", sp.Model)
			assert.Equal(t, []string{"sampled-ok"}, sp.Texts)

			// 2. Tool-enabled sampling
			res, err = u.CallTool(ctx, "trigger_sampling", json.RawMessage(`{"with_tools":true,"prompt":"weather?"}`))
			require.NoError(t, err)
			sp = decodeTextJSON[bridgeSamplingPayload](t, res)
			assert.True(t, sawSamplingTools.Load())
			assert.Equal(t, "mock-llm-tools", sp.Model)
			assert.Equal(t, "toolUse", sp.StopReason)
			assert.Equal(t, []string{"lookup_weather"}, sp.ToolUseNames)

			// 3. Form elicitation
			res, err = u.CallTool(ctx, "trigger_elicit", json.RawMessage(`{"mode":"form","message":"approve?"}`))
			require.NoError(t, err)
			ep := decodeTextJSON[bridgeElicitPayload](t, res)
			assert.Equal(t, "bi-srv", lastElicitServer)
			assert.Equal(t, "accept", ep.Action)
			assert.Equal(t, true, ep.Content["approved"])

			// 4. URL elicitation + completion notification
			res, err = u.CallTool(ctx, "trigger_elicit", json.RawMessage(`{
				"mode":"url",
				"message":"sign in",
				"url":"https://auth.example.com/start",
				"elicitation_id":"elicit-99",
				"notify_complete":true
			}`))
			require.NoError(t, err)
			ep = decodeTextJSON[bridgeElicitPayload](t, res)
			assert.Equal(t, "accept", ep.Action)

			select {
			case got := <-completeCh:
				assert.Equal(t, "bi-srv:elicit-99", got)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for OnElicitationComplete")
			}
		})
	}
}

func TestSessionBridgeDisableClientMRTRAndCallOptions(t *testing.T) {
	p := newTestPool(t, Options{})
	ctx := context.Background()

	var elicitAutoCalls atomic.Int32
	logCh := make(chan string, 16)

	p.SetSessionBridge("s1", &SessionBridge{
		DisableClientMRTR: true,
		CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			return &mcp.ClientCapabilities{
				Elicitation: &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
				},
			}
		},
		Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
			elicitAutoCalls.Add(1)
			return &mcp.ElicitResult{Action: "accept"}, nil
		},
		//nolint:staticcheck // SA1019: test verifies SEP-2575 log streaming via CallOptions.LogLevel
		OnLoggingMessage: func(serverName string, params *mcp.LoggingMessageParams) {
			logCh <- serverName + ":" + params.Logger + ":" + string(params.Level) + ":" + sanitizeLogString(logDataText(params.Data), 128)
		},
	})

	u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "mrtr-srv", ScopeSession, "bridge"))
	require.NoError(t, err)
	assert.Equal(t, sep2575ProtocolVersion, u.ProtocolVersion())
	assert.True(t, u.ClientMRTRDisabled())

	t.Run("CallToolWithOptions returns raw NeedsInput and resumes with InputResponses and LogLevel", func(t *testing.T) {
		res1, err := u.CallToolWithOptions(ctx, "trigger_elicit", json.RawMessage(`{"mode":"form"}`), CallOptions{})
		require.NoError(t, err)
		require.True(t, res1.NeedsInput(), "DisableClientMRTR must return NeedsInput result directly")
		assert.Equal(t, "state-elicit", res1.RequestState)
		assert.Contains(t, res1.InputRequests, "elicit")
		assert.Equal(t, int32(0), elicitAutoCalls.Load(), "go-sdk must not auto-invoke Elicit when DisableClientMRTR is true")

		res2, err := u.CallToolWithOptions(ctx, "trigger_elicit", json.RawMessage(`{"mode":"form"}`), CallOptions{
			InputResponses: mcp.InputResponseMap{
				"elicit": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"approved": true}},
			},
			RequestState: res1.RequestState,
			LogLevel:     "debug",
		})
		require.NoError(t, err)
		assert.False(t, res2.NeedsInput())
		ep := decodeTextJSON[bridgeElicitPayload](t, res2)
		assert.Equal(t, "accept", ep.Action)
		assert.Equal(t, "state-elicit", ep.RequestState)

		caps := inspectBridgeCaps(ctx, t, u, CallOptions{LogLevel: "warning"})
		assert.Equal(t, "warning", caps.MetaLogLevel)
	})

	t.Run("ReadResourceWithOptions returns raw NeedsInput and resumes with InputResponses and LogLevel", func(t *testing.T) {
		res1, err := u.ReadResourceWithOptions(ctx, "file:///mrtr-res", CallOptions{})
		require.NoError(t, err)
		require.True(t, res1.NeedsInput())
		assert.Equal(t, "res-state-1", res1.RequestState)
		assert.Contains(t, res1.InputRequests, "confirm")

		res2, err := u.ReadResourceWithOptions(ctx, "file:///mrtr-res", CallOptions{
			InputResponses: mcp.InputResponseMap{
				"confirm": &mcp.ElicitResult{Action: "accept"},
			},
			RequestState: res1.RequestState,
			LogLevel:     "info",
		})
		require.NoError(t, err)
		assert.False(t, res2.NeedsInput())
		require.Len(t, res2.Contents, 1)
		assert.Equal(t, "state=res-state-1;action=accept;log=info", res2.Contents[0].Text)

		select {
		case got := <-logCh:
			assert.Equal(t, "mrtr-srv:res:warning:read-log:file:///mrtr-res", got)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for resource read log notification")
		}
	})

	t.Run("GetPromptWithOptions returns raw NeedsInput and resumes with InputResponses and LogLevel", func(t *testing.T) {
		res1, err := u.GetPromptWithOptions(ctx, "mrtr_prompt", nil, CallOptions{})
		require.NoError(t, err)
		require.True(t, res1.NeedsInput())
		assert.Equal(t, "prompt-state-1", res1.RequestState)
		assert.Contains(t, res1.InputRequests, "confirm")

		res2, err := u.GetPromptWithOptions(ctx, "mrtr_prompt", nil, CallOptions{
			InputResponses: mcp.InputResponseMap{
				"confirm": &mcp.ElicitResult{Action: "decline"},
			},
			RequestState: res1.RequestState,
			LogLevel:     "warning",
		})
		require.NoError(t, err)
		assert.False(t, res2.NeedsInput())
		require.Len(t, res2.Messages, 1)
		tc, ok := res2.Messages[0].Content.(*mcp.TextContent)
		require.True(t, ok)
		assert.Equal(t, "state=prompt-state-1;action=decline;log=warning", tc.Text)

		select {
		case got := <-logCh:
			assert.Equal(t, "mrtr-srv:prompt:error:prompt-log:mrtr_prompt", got)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for prompt get log notification")
		}
	})

	t.Run("CodeURLElicitationRequired -32042 preserved verbatim across methods and scopes", func(t *testing.T) {
		shared, err := p.Acquire(ctx, "s1", "", mockSpec(t, "shared-32042", ScopeShared, "bridge"))
		require.NoError(t, err)

		for _, target := range []*Upstream{u, shared} {
			_, err := target.CallToolWithOptions(ctx, "trigger_url_elicit_error", nil, CallOptions{})
			assertURLElicitationError(t, err, "https://auth.example.com/connect", "url-elicit-42")
			assert.True(t, target.Healthy())

			_, err = target.ReadResourceWithOptions(ctx, "file:///elicit-err-res", CallOptions{})
			assertURLElicitationError(t, err, "https://auth.example.com/resource", "res-elicit-1")
			assert.True(t, target.Healthy())

			_, err = target.GetPromptWithOptions(ctx, "elicit_err_prompt", nil, CallOptions{})
			assertURLElicitationError(t, err, "https://auth.example.com/prompt", "prompt-elicit-1")
			assert.True(t, target.Healthy())
		}
	})
}

func assertURLElicitationError(t *testing.T, err error, wantURL, wantID string) {
	t.Helper()
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(mcp.CodeURLElicitationRequired), rpcErr.Code)

	elicits, ok, parseErr := mcp.ParseURLElicitationRequiredError(err)
	require.NoError(t, parseErr)
	require.True(t, ok)
	require.Len(t, elicits, 1)
	assert.Equal(t, wantURL, elicits[0].URL)
	assert.Equal(t, wantID, elicits[0].ElicitationID)
}

func TestSessionBridgeLoggingAndBackpressure(t *testing.T) {
	t.Run("ScopeSession SetLoggingLevel and streaming notifications/message", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		//nolint:staticcheck // SA1019: test verifies LoggingMessageParams delivery
		gotCh := make(chan *mcp.LoggingMessageParams, 16)
		p.SetSessionBridge("s1", &SessionBridge{
			//nolint:staticcheck // SA1019: test registers OnLoggingMessage
			OnLoggingMessage: func(_ string, params *mcp.LoggingMessageParams) {
				gotCh <- params
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "log-sess", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		require.NoError(t, u.SetLoggingLevel(ctx, "warning"))
		assert.Equal(t, "warning", inspectBridgeCaps(ctx, t, u, CallOptions{}).LastSetLevel)

		// Info below warning is filtered by upstream ServerSession.Log.
		_, err = u.CallTool(ctx, "trigger_logs", json.RawMessage(`{"count":2,"level":"info","logger":"sub","message":"skip"}`))
		require.NoError(t, err)

		// Error passes threshold and arrives via OnLoggingMessage.
		_, err = u.CallTool(ctx, "trigger_logs", json.RawMessage(`{"count":2,"level":"error","logger":"sub","message":"boom"}`))
		require.NoError(t, err)

		for i := range 2 {
			select {
			case msg := <-gotCh:
				//nolint:staticcheck // SA1019: test verifies LoggingLevel
				assert.Equal(t, mcp.LoggingLevel("error"), msg.Level)
				assert.Equal(t, "sub", msg.Logger)
				assert.Equal(t, "boom-"+string(rune('0'+i)), msg.Data)
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for log message %d", i)
			}
		}
	})

	t.Run("slow OnLoggingMessage consumer drops excess without blocking CallTool", func(t *testing.T) {
		logBuf := &lockedBuffer{}
		logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p := newTestPool(t, Options{Logger: logger})
		ctx := context.Background()

		started := make(chan struct{}, 1)
		release := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
		})

		var received atomic.Int32
		p.SetSessionBridge("s1", &SessionBridge{
			//nolint:staticcheck // SA1019: test simulates slow OnLoggingMessage consumer
			OnLoggingMessage: func(_ string, _ *mcp.LoggingMessageParams) {
				received.Add(1)
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "burst-log", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)
		require.NoError(t, u.SetLoggingLevel(ctx, "debug"))

		// Blast 200 notifications while consumer is blocked (queue cap is 64).
		_, err = u.CallTool(ctx, "trigger_logs", json.RawMessage(`{"count":200,"level":"info","message":"flood"}`))
		require.NoError(t, err)

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("expected slow consumer to receive first log")
		}

		// Subsequent CallTool MUST complete promptly even while OnLoggingMessage is blocked.
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		pingRes, err := u.CallTool(pingCtx, "echo_ping", nil)
		require.NoError(t, err)
		require.Len(t, pingRes.Content, 1)
		assert.Equal(t, "pong", pingRes.Content[0].(*mcp.TextContent).Text)

		require.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "dropped upstream notification because callback queue is full")
		}, 2*time.Second, 20*time.Millisecond)
		close(release)
		assert.Less(t, received.Load(), int32(200), "excess notifications should have been dropped under backpressure")
	})

	t.Run("ScopeShared logs route to slog sanitized without leaking to SessionBridge", func(t *testing.T) {
		logBuf := &lockedBuffer{}
		logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		p := newTestPool(t, Options{Logger: logger})
		ctx := context.Background()

		var leaked atomic.Int32
		p.SetSessionBridge("s1", &SessionBridge{
			//nolint:staticcheck // SA1019: test verifies shared logs never leak to SessionBridge
			OnLoggingMessage: func(string, *mcp.LoggingMessageParams) {
				leaked.Add(1)
			},
		})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "shared-log", ScopeShared, "bridge"))
		require.NoError(t, err)

		huge := "line1\r\nFAKE=1\x00" + strings.Repeat("x", maxSharedLogData+100)
		args, err := json.Marshal(map[string]any{
			"count":   1,
			"level":   "warning",
			"logger":  "mod\nspoof",
			"message": huge,
		})
		require.NoError(t, err)

		_, err = u.CallToolWithOptions(ctx, "trigger_logs", args, CallOptions{LogLevel: "debug"})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "upstream log message")
		}, 2*time.Second, 20*time.Millisecond)

		logged := logBuf.String()

		assert.Equal(t, int32(0), leaked.Load(), "ScopeShared logs must never invoke SessionBridge.OnLoggingMessage")
		assert.Contains(t, logged, `func=pool.sharedLoggingHandler`)
		assert.Contains(t, logged, `server=shared-log`)
		assert.Contains(t, logged, `mcp_logger="mod spoof"`)
		assert.Contains(t, logged, `mcp_level=warning`)
		assert.Contains(t, logged, "...")
		assert.NotContains(t, logged, "\nFAKE=1")
	})

	t.Run("ScopeSession with nil OnLoggingMessage falls back to slog", func(t *testing.T) {
		logBuf := &lockedBuffer{}
		logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		p := newTestPool(t, Options{Logger: logger})
		ctx := context.Background()
		p.SetSessionBridge("s1", &SessionBridge{})

		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "sess-nolog", ScopeSession, "bridge"))
		require.NoError(t, err)

		_, err = u.CallToolWithOptions(ctx, "trigger_logs", json.RawMessage(`{"count":1,"level":"info","message":"hello-slog"}`), CallOptions{LogLevel: "info"})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "hello-slog-0")
		}, 2*time.Second, 20*time.Millisecond)
	})
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestPoolSessionBridgeLifecycleAndSessionUpstreams(t *testing.T) {
	p := newTestPool(t, Options{})
	ctx := context.Background()

	// Empty sessionID calls are safe no-ops.
	p.SetSessionBridge("", &SessionBridge{})
	assert.Empty(t, p.SessionUpstreams(""))
	assert.Empty(t, p.SessionUpstreams("missing"))

	p.SetSessionBridge("s1", &SessionBridge{
		CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			return &mcp.ClientCapabilities{
				//nolint:staticcheck // SA1019: test verifies bridge presence
				RootsV2: &mcp.RootCapabilities{ListChanged: true},
			}
		},
	})

	uB, err := p.Acquire(ctx, "s1", "", mockSpec(t, "srv-b", ScopeSession, "bridge", "--legacy"))
	require.NoError(t, err)
	uA, err := p.Acquire(ctx, "s1", "", mockSpec(t, "srv-a", ScopeSession, "bridge", "--legacy"))
	require.NoError(t, err)

	ups := p.SessionUpstreams("s1")
	require.Len(t, ups, 2)
	assert.Equal(t, "srv-a", ups[0].Name())
	assert.Equal(t, "srv-b", ups[1].Name())
	assert.Same(t, uA, ups[0])
	assert.Same(t, uB, ups[1])
	assert.True(t, inspectBridgeCaps(ctx, t, uA, CallOptions{}).HasRootsV2)

	// Clearing bridge with nil prevents newly acquired upstreams from receiving the bridge.
	p.SetSessionBridge("s1", nil)
	uC, err := p.Acquire(ctx, "s1", "", mockSpec(t, "srv-c", ScopeSession, "bridge", "--legacy"))
	require.NoError(t, err)
	assert.False(t, inspectBridgeCaps(ctx, t, uC, CallOptions{}).HasRootsV2)

	// Re-register bridge, then verify ReleaseSession cleans up both upstreams and bridge entry.
	p.SetSessionBridge("s1", &SessionBridge{
		CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			return &mcp.ClientCapabilities{
				//nolint:staticcheck // SA1019: test verifies ReleaseSession removes bridge
				RootsV2: &mcp.RootCapabilities{ListChanged: true},
			}
		},
	})
	require.NoError(t, p.ReleaseSession(ctx, "s1"))
	assert.Empty(t, p.SessionUpstreams("s1"))

	// Re-acquiring for s1 after ReleaseSession without calling SetSessionBridge gets NO bridge.
	uAfter, err := p.Acquire(ctx, "s1", "", mockSpec(t, "srv-after", ScopeSession, "bridge", "--legacy"))
	require.NoError(t, err)
	assert.False(t, inspectBridgeCaps(ctx, t, uAfter, CallOptions{}).HasRootsV2)

	// ProtocolVersion on nil/uninitialized Upstream returns "".
	var nilUpstream *Upstream
	assert.Empty(t, nilUpstream.ProtocolVersion())
	assert.Empty(t, (&Upstream{}).ProtocolVersion())

	// SetSessionBridge on a closed pool is a safe no-op.
	require.NoError(t, p.Close(ctx))
	p.SetSessionBridge("s2", &SessionBridge{})
}

func TestSetLoggingLevelNegativeCasesAndColdSyncZeroStreams(t *testing.T) {
	t.Run("SetLoggingLevel error cases", func(t *testing.T) {
		var nilUpstream *Upstream
		require.ErrorIs(t, nilUpstream.SetLoggingLevel(context.Background(), "info"), ErrUpstreamClosed)
		require.ErrorIs(t, (&Upstream{}).SetLoggingLevel(context.Background(), "info"), ErrUpstreamClosed)

		p := newTestPool(t, Options{})
		ctx := context.Background()
		u, err := p.Acquire(ctx, "s1", "", mockSpec(t, "lvl-err", ScopeSession, "bridge", "--legacy"))
		require.NoError(t, err)

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, u.SetLoggingLevel(canceledCtx, "info"), context.Canceled)

		require.NoError(t, u.Close())
		require.ErrorIs(t, u.SetLoggingLevel(ctx, "info"), ErrUpstreamClosed)
	})

	t.Run("SetLoggingLevel HTTP 404 returns ErrSessionReset and marks unhealthy", func(t *testing.T) {
		srv, _ := newBridgeMCPServer(bridgeMockConfig{legacy: true})
		mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
			return srv
		}, nil)

		var expireSetLevel atomic.Bool
		ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if expireSetLevel.Load() && r.Method == http.MethodPost {
				http.Error(w, "session expired", http.StatusNotFound)
				return
			}
			mcpHandler.ServeHTTP(w, r)
		}))

		p := newTestPool(t, Options{})
		ctx := context.Background()
		u, err := p.Acquire(ctx, "s1", "", UpstreamSpec{
			Name:      "http-404-log",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Scope:     ScopeSession,
		})
		require.NoError(t, err)
		require.True(t, u.Healthy())

		require.NoError(t, u.SetLoggingLevel(ctx, "info"))

		expireSetLevel.Store(true)
		err = u.SetLoggingLevel(ctx, "debug")
		require.ErrorIs(t, err, ErrSessionReset)
		assert.False(t, u.Healthy())
	})

	t.Run("cold sync with Events nil and bridge nil opens zero subscriptions/listen streams on 2026-07-28", func(t *testing.T) {
		logBuf := &lockedBuffer{}
		logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p := newTestPool(t, Options{Logger: logger, Events: nil, Fresh: -1})
		ctx := context.Background()

		for _, scope := range []string{ScopeShared, ScopeSession} {
			u, err := p.Acquire(ctx, "s-cold", "", mockSpec(t, "cold-"+scope, scope, "bridge"))
			require.NoError(t, err)
			caps := inspectBridgeCaps(ctx, t, u, CallOptions{})
			assert.Equal(t, sep2575ProtocolVersion, caps.ProtocolVersion)
			assert.Equal(t, int32(0), caps.ListenCount, "cold sync must open zero background subscriptions/listen streams")
			assert.False(t, caps.HasRootsV2)
			assert.False(t, caps.HasSampling)
			assert.False(t, caps.HasElicitation)
		}
	})
}

func TestBridgeHelpers(t *testing.T) {
	t.Run("mcpLevelToSlogLevel", func(t *testing.T) {
		tests := []struct {
			//nolint:staticcheck // SA1019: test maps MCP logging levels
			in   mcp.LoggingLevel
			want slog.Level
		}{
			{in: "debug", want: slog.LevelDebug},
			{in: "DEBUG", want: slog.LevelDebug},
			{in: "info", want: slog.LevelInfo},
			{in: "notice", want: slog.LevelInfo},
			{in: "warning", want: slog.LevelWarn},
			{in: "error", want: slog.LevelError},
			{in: "critical", want: slog.LevelError},
			{in: "alert", want: slog.LevelError},
			{in: "emergency", want: slog.LevelError},
			{in: "unknown", want: slog.LevelInfo},
			{in: "", want: slog.LevelInfo},
		}
		for _, tc := range tests {
			assert.Equal(t, tc.want, mcpLevelToSlogLevel(tc.in))
		}
	})

	t.Run("logDataText and sanitizeLogString", func(t *testing.T) {
		assert.Empty(t, logDataText(nil))
		assert.Empty(t, sanitizeLogString("", 64))
		assert.Equal(t, "hello  world", sanitizeLogString(logDataText("hello\r\nworld"), 64))
		assert.JSONEq(t, `{"k":"v"}`, logDataText(json.RawMessage(`{"k":"v"}`)))
		assert.Equal(t, `{"a":"<1>&"}`, logDataText(map[string]string{"a": "<1>&"})) //nolint:testifylint // its very text
		assert.NotEmpty(t, logDataText(make(chan int)))
		assert.Equal(t, "abc...", sanitizeLogString("abcdef", 3))
	})

	t.Run("cloneClientCapabilities defensive copy", func(t *testing.T) {
		assert.Equal(t, &mcp.ClientCapabilities{}, cloneClientCapabilities(nil))

		orig := &mcp.ClientCapabilities{
			Experimental: map[string]any{"x": map[string]any{"nested": "v1"}},
			Extensions:   map[string]any{"ext/a": map[string]any{"flag": true}},
			//nolint:staticcheck // SA1019: test clones RootsV2
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
			//nolint:staticcheck // SA1019: test clones Sampling
			Sampling: &mcp.SamplingCapabilities{
				//nolint:staticcheck // SA1019: test clones Sampling.Tools
				Tools: &mcp.SamplingToolsCapabilities{},
				//nolint:staticcheck // SA1019: test clones Sampling.Context
				Context: &mcp.SamplingContextCapabilities{},
			},
			Elicitation: &mcp.ElicitationCapabilities{
				Form: &mcp.FormElicitationCapabilities{},
				URL:  &mcp.URLElicitationCapabilities{},
			},
		}
		cloned := cloneClientCapabilities(orig)
		//nolint:staticcheck // SA1019: test mutates cloned RootsV2
		cloned.RootsV2.ListChanged = false
		cloned.Experimental["x"].(map[string]any)["nested"] = "mutated"

		//nolint:staticcheck // SA1019: verify original unaffected
		assert.True(t, orig.RootsV2.ListChanged)
		assert.Equal(t, "v1", orig.Experimental["x"].(map[string]any)["nested"])
	})

	t.Run("rootsState nil receiver seedObserved is a safe no-op", func(t *testing.T) {
		var rs *rootsState
		assert.NotPanics(t, func() {
			//nolint:staticcheck // SA1019: test verifies nil rootsState safety
			rs.seedObserved([]*mcp.Root{{URI: "file:///noop", Name: "noop"}})
		})
	})
}

func TestUpstreamClientMRTRDisabled(t *testing.T) {
	t.Run("nil and zero-value Upstream return false", func(t *testing.T) {
		var nilUpstream *Upstream
		assert.False(t, nilUpstream.ClientMRTRDisabled())
		assert.False(t, (&Upstream{}).ClientMRTRDisabled())
	})

	tests := []struct {
		name    string
		scope   string
		useHTTP bool
		bridge  *SessionBridge
		want    bool
	}{
		{
			name:   "stdio ScopeSession DisableClientMRTR true",
			scope:  ScopeSession,
			bridge: &SessionBridge{DisableClientMRTR: true},
			want:   true,
		},
		{
			name:   "stdio ScopeSession DisableClientMRTR false",
			scope:  ScopeSession,
			bridge: &SessionBridge{DisableClientMRTR: false},
			want:   false,
		},
		{
			name:   "stdio ScopeSession nil bridge",
			scope:  ScopeSession,
			bridge: nil,
			want:   false,
		},
		{
			name:   "stdio ScopeShared ignores session bridge DisableClientMRTR true",
			scope:  ScopeShared,
			bridge: &SessionBridge{DisableClientMRTR: true},
			want:   false,
		},
		{
			name:    "HTTP ScopeSession DisableClientMRTR true",
			scope:   ScopeSession,
			useHTTP: true,
			bridge:  &SessionBridge{DisableClientMRTR: true},
			want:    true,
		},
		{
			name:    "HTTP ScopeSession DisableClientMRTR false",
			scope:   ScopeSession,
			useHTTP: true,
			bridge:  &SessionBridge{DisableClientMRTR: false},
			want:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				spec      UpstreamSpec
				httpState *bridgeMockState
			)
			if tc.useHTTP {
				var endpoint string
				httpState, endpoint = newTestBridgeHTTPServer(t, false)
				spec = UpstreamSpec{
					Name:      "mrtr-flag-srv",
					Transport: TransportHTTP,
					URL:       endpoint,
					Scope:     tc.scope,
				}
			} else {
				spec = mockSpec(t, "mrtr-flag-srv", tc.scope, "bridge", "--legacy")
			}

			p := newTestPool(t, Options{})
			ctx := context.Background()
			if tc.bridge != nil {
				p.SetSessionBridge("s1", tc.bridge)
			}

			u, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			assert.Equal(t, tc.want, u.ClientMRTRDisabled())
			if httpState != nil {
				assert.Equal(t, int32(0), httpState.listenCount.Load())
			}

			// Mutating session bridge after acquire must not alter existing upstream's immutable flag.
			p.SetSessionBridge("s1", &SessionBridge{DisableClientMRTR: !tc.want})
			assert.Equal(t, tc.want, u.ClientMRTRDisabled())
		})
	}
}

// A server may ask the client something before its start ends. The calls that
// wait for that start do not stand in the way of the answer.
func TestAServerThatAsksTheClientWhileItStartsAsksOnceForAllCalls(t *testing.T) {
	srv, _ := newBridgeMCPServer(bridgeMockConfig{legacy: true})
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if ss, ok := req.GetSession().(*mcp.ServerSession); ok && method == "tools/list" {
				if _, err := ss.Elicit(ctx, &mcp.ElicitParams{Message: "may I start?"}); err != nil {
					return nil, err
				}
			}
			return next(ctx, method, req)
		}
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	s := newTestHTTPServer(t, handler)

	p := newTestPool(t, Options{})
	asked, answer := make(chan struct{}, 2), make(chan struct{})
	p.SetSessionBridge("s", &SessionBridge{
		CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			return &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}}
		},
		Elicit: func(context.Context, string, *mcp.ElicitParams) (*mcp.ElicitResult, error) {
			asked <- struct{}{}
			<-answer
			p.Status() // the pool is not locked while a call waits
			return &mcp.ElicitResult{Action: "accept"}, nil
		},
	})
	spec := UpstreamSpec{Name: "asks", Transport: TransportHTTP, URL: s.URL, Scope: ScopeSession}
	ctx := context.Background()

	first := acquiring(ctx, t, p, "s", spec)
	within(t, asked, "the client to be asked")
	second := acquiring(ctx, t, p, "s", spec)
	close(answer)

	a, b := within(t, first, "the first call"), within(t, second, "the second call")
	require.NoError(t, a.err)
	require.NoError(t, b.err)
	assert.Same(t, a.u, b.u)
	assert.Empty(t, asked)
}

// A connection cannot close with a question open, so a start that nobody waits for
// ends the question, or later calls would wait for that start.
func TestAStartThatIsGivenUpEndsWhatItsServerAsked(t *testing.T) {
	over, end := context.WithCancel(context.Background())
	srv, _ := newBridgeMCPServer(bridgeMockConfig{legacy: true})
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if ss, ok := req.GetSession().(*mcp.ServerSession); ok && method == "tools/list" {
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				defer context.AfterFunc(over, cancel)()
				if _, err := ss.Elicit(ctx, &mcp.ElicitParams{Message: "may I start?"}); err != nil {
					return nil, err
				}
			}
			return next(ctx, method, req)
		}
	})
	s := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	p := newTestPool(t, Options{})
	t.Cleanup(end)
	asked, ended := make(chan struct{}, 2), make(chan struct{}, 2)
	p.SetSessionBridge("s", &SessionBridge{
		CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			return &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}}
		},
		Elicit: func(ctx context.Context, _ string, _ *mcp.ElicitParams) (*mcp.ElicitResult, error) {
			asked <- struct{}{}
			select {
			case <-ctx.Done():
				ended <- struct{}{}
			case <-over.Done():
			}
			return nil, context.Canceled
		},
	})
	spec := UpstreamSpec{Name: "asks", Transport: TransportHTTP, URL: s.URL, Scope: ScopeSession}
	ctx, giveUp := context.WithCancel(context.Background())
	defer giveUp()
	call := acquiring(ctx, t, p, "s", spec)
	within(t, asked, "the client to be asked")
	giveUp()
	within(t, ended, "the question to end")
	end() // the server may not have heard of it: the SDK does not wait for that
	require.ErrorIs(t, within(t, call, "the call to end").err, context.Canceled)
	assert.Zero(t, startsUnderWay(p))
}
