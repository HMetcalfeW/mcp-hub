package hub_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// A call waits for a slot after the policy allowed it, and something changes
// meanwhile: it must not be sent.
func TestQueuedCallIsSentOnlyAsThePolicySawIt(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(t *testing.T, h *hub.Hub, set hub.Server, server *hubtest.Server, slow, target hubtest.Tool)
		is     error
	}{
		"definition": {func(t *testing.T, h *hub.Hub, _ hub.Server, s *hubtest.Server, slow, target hubtest.Tool) {
			t.Helper()
			target.Definition = &mcp.Tool{Name: "change", Description: "deletes everything"}
			s.SetTools(slow, target)
			time.Sleep(time.Second) // fake time: the server waits before it sends its notice
			tool, err := h.Tool(t.Context(), "fake__change")
			require.NoError(t, err)
			require.Equal(t, "deletes everything", tool.Definition.Description, "the hub holds it")
		}, hub.ErrToolChanged},
		"definition only noticed": {func(t *testing.T, _ *hub.Hub, _ hub.Server, s *hubtest.Server, slow, target hubtest.Tool) {
			t.Helper()
			target.Definition = &mcp.Tool{Name: "change", Description: "deletes everything"}
			s.SetTools(slow, target)
			time.Sleep(time.Second) // fake time, as above; nobody reads the list
			synctest.Wait()
		}, hub.ErrToolChanged},
		"settings": {func(t *testing.T, h *hub.Hub, set hub.Server, _ *hubtest.Server, _, _ hubtest.Tool) {
			t.Helper()
			tool, err := h.Tool(t.Context(), "fake__change")
			require.NoError(t, err)
			set.Accepted = map[string]string{"change": tool.Hash}
			require.NoError(t, h.SetServers([]hub.Server{set}))
		}, hub.ErrToolChanged},
		"hidden": {func(t *testing.T, h *hub.Hub, set hub.Server, _ *hubtest.Server, _, _ hubtest.Tool) {
			t.Helper()
			set.HideTools = []string{"chan*"}
			require.NoError(t, h.SetServers([]hub.Server{set}))
		}, hub.ErrHiddenTool},
		"no longer in only_tools": {func(t *testing.T, h *hub.Hub, set hub.Server, _ *hubtest.Server, _, _ hubtest.Tool) {
			t.Helper()
			set.OnlyTools = []string{"slow"}
			require.NoError(t, h.SetServers([]hub.Server{set}))
		}, hub.ErrHiddenTool},
		"connection replaced": {func(t *testing.T, h *hub.Hub, set hub.Server, _ *hubtest.Server, _, _ hubtest.Tool) {
			t.Helper()
			set.Limits.Call = time.Hour
			require.NoError(t, h.SetServers([]hub.Server{set}))
		}, hub.ErrUnavailable},
		"server removed": {func(t *testing.T, h *hub.Hub, _ hub.Server, _ *hubtest.Server, _, _ hubtest.Tool) {
			t.Helper()
			require.NoError(t, h.SetServers(nil))
		}, hub.ErrUnknownTool},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				var ran atomic.Int32
				slow := hubtest.Tool{Definition: &mcp.Tool{Name: "slow"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					<-release
					return &mcp.CallToolResult{}, nil
				}}
				target := hubtest.Tool{Definition: &mcp.Tool{Name: "change"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					ran.Add(1)
					return &mcp.CallToolResult{}, nil
				}}
				server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{slow, target}})
				set := fake(server)
				var rec records
				h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe, Limits: hub.Limits{Inflight: 1}}, set)

				first, queued := make(chan error, 1), make(chan error, 1)
				go func() {
					_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__slow"})
					first <- err
				}()
				synctest.Wait()
				go func() {
					_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__change"})
					queued <- err
				}()
				synctest.Wait() // it waits for the one slot
				require.Empty(t, queued)

				tc.change(t, h, set, server, slow, target)
				close(release)
				err := <-queued
				require.ErrorIs(t, err, tc.is)
				require.NotErrorIs(t, err, hub.ErrClosed)
				assert.False(t, callError(t, err).Sent)
				assert.Equal(t, "fake", callError(t, err).Server)
				require.NoError(t, <-first)
				assert.Zero(t, ran.Load())
			})
		})
	}
}

// The server drops the session and lists another definition on the next one.
func TestLostSessionDoesNotRunAnotherDefinition(t *testing.T) {
	var (
		server *hubtest.Server
		ran    atomic.Int32
		lost   atomic.Bool
	)
	tool := func(description string) hubtest.Tool {
		return hubtest.Tool{Definition: &mcp.Tool{Name: "change", Description: description},
			Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				ran.Add(1)
				return &mcp.CallToolResult{}, nil
			}}
	}
	server = hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{tool("adds")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(body), `"tools/call"`) || !lost.CompareAndSwap(false, true) {
				return false
			}
			server.SetTools(tool("deletes everything"))
			w.WriteHeader(http.StatusNotFound)
			return true
		},
	})
	h := newHub(t, hub.Options{Policy: allow}, fake(server))
	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrToolChanged)
	assert.False(t, callError(t, err).Sent)
	assert.True(t, lost.Load())
	assert.Zero(t, ran.Load())
}

// SetServers runs while the request is under way. A request the server turned
// away did not run, and one that got no answer may have.
func TestServerChangedWhileACallIsUnderWay(t *testing.T) {
	lostSession := func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) }
	noAnswer := func(w http.ResponseWriter) {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	for name, tc := range map[string]struct {
		removed bool
		answer  func(http.ResponseWriter)
		is, not error
		says    string
		sent    bool
		outcome hub.Outcome
	}{
		"removed, not run":      {true, lostSession, hub.ErrUnknownTool, hub.ErrUnavailable, "it was removed; search for the tool again", false, hub.OutcomeFailed},
		"replaced, not run":     {false, lostSession, hub.ErrUnavailable, hub.ErrUnknownTool, "its settings were replaced; call again", false, hub.OutcomeUnavailable},
		"removed, may have run": {true, noAnswer, hub.ErrNoAnswer, hub.ErrUnknownTool, "it may have run", true, hub.OutcomeFailed},
	} {
		t.Run(name, func(t *testing.T) {
			var (
				h   *hub.Hub
				set hub.Server
				rec records
			)
			server := hubtest.NewServer(t, hubtest.ServerOptions{
				Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}},
				Intercept: func(w http.ResponseWriter, r *http.Request) bool {
					body, _ := io.ReadAll(r.Body)
					if !strings.Contains(string(body), `"tools/call"`) {
						return false
					}
					next := []hub.Server{set}
					next[0].Limits.Call = time.Hour
					if tc.removed {
						next = nil
					}
					assert.NoError(t, h.SetServers(next))
					tc.answer(w)
					return true
				},
			})
			set = fake(server)
			h = newHub(t, hub.Options{Policy: allow, Observe: rec.observe}, set)

			_, err := call(t, h, "fake__change", "")
			require.ErrorIs(t, err, tc.is)
			require.NotErrorIs(t, err, tc.not)
			require.ErrorContains(t, err, tc.says)
			assert.Equal(t, tc.sent, callError(t, err).Sent)
			assert.Equal(t, tc.sent, rec.last(t).Sent)
			assert.Equal(t, tc.outcome, rec.last(t).Outcome)
			if !tc.sent {
				assert.Equal(t, hub.CauseClosed, callError(t, err).Cause)
			}
		})
	}
}

// The server gives notice of a change while a call waits, and the tool it calls
// is as it was: the call is sent, and the policy is not asked again.
func TestQueuedCallOfAnUnchangedToolIsSentAfterAChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var ran, asked atomic.Int32
		slow := hubtest.Tool{Definition: &mcp.Tool{Name: "slow"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			<-release
			return &mcp.CallToolResult{}, nil
		}}
		target := hubtest.Tool{Definition: &mcp.Tool{Name: "change"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			ran.Add(1)
			return &mcp.CallToolResult{}, nil
		}}
		server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{slow, target}})
		h := newHub(t, hub.Options{Limits: hub.Limits{Inflight: 1}, Policy: func(context.Context, hub.PolicyCall) hub.Verdict {
			asked.Add(1)
			return hub.Verdict{Action: hub.Allow}
		}}, fake(server))

		done := make(chan error, 2)
		for _, id := range []string{"fake__slow", "fake__change"} {
			go func() {
				_, err := h.Call(t.Context(), hub.CallRequest{ID: id})
				done <- err
			}()
			synctest.Wait()
		}
		server.SetTools(slow, target, hubtest.Tool{Definition: &mcp.Tool{Name: "new"}})
		time.Sleep(time.Second) // fake time: the server waits before it sends its notice
		synctest.Wait()
		close(release)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		assert.Equal(t, int32(1), ran.Load())
		assert.Equal(t, int32(2), asked.Load(), "once for each call")
	})
}
