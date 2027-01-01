package daemon

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// A call that still waits for the server when an answer to another ends the
// connection has not left, so it is sent on a new one. The one that was sent is
// not. It runs alone: see awaitQueued.
func TestAWaitingCallIsSentOnANewConnection(t *testing.T) {
	for name, answer := range map[string]*lostAnswer{
		"404": nil, // go-sdk's own
		"400": {http.StatusBadRequest, "no valid session ID"},
	} {
		for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
			for door, request := range upRequests() {
				if !request.tool || scope == config.ScopeSession && request.mode == "" {
					continue
				}
				t.Run(name+"/"+scope+"/"+door, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					up := startForgetfulServer(t)
					up.lost.Store(answer)
					sock, _ := forgetfulDaemon(t, oneAtATime(up, scope), time.Now)
					send := request.dial(t, sock, "read")
					require.NoError(t, send(ctx))

					connects, calls := up.connects.Load(), up.calls.Load()
					sent, waiting, release := holdOneWaiting(ctx, t, up, send)
					release()

					assert.NotEmpty(t, <-sent, "the call that was sent")
					assert.Empty(t, <-waiting, "the call that waited")
					assert.Equal(t, calls+2, up.calls.Load(), "calls sent")
					assert.Equal(t, connects+1, up.connects.Load(), "connects")
				})
			}
		}
	}
}

// oneAtATime is up with one call at a time, so that a second one waits.
func oneAtATime(up *forgetfulServer, scope string) config.ServerConfig {
	return config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: scope, MaxInflight: 1}
}

// holdOneWaiting makes a call of a server that has forgotten the session, and
// another that waits its turn behind it. Both go on at release.
func holdOneWaiting(ctx context.Context, t *testing.T, up *forgetfulServer, send func(context.Context) error) (
	sent, waiting <-chan string, release func(),
) {
	t.Helper()
	start := func() <-chan string {
		out := make(chan string, 1)
		go func() {
			text := ""
			if err := send(ctx); err != nil {
				text = err.Error()
			}
			out <- text
		}()
		return out
	}
	up.forget()
	release = up.holdLostCalls(t)
	calls := up.calls.Load()
	sent = start()
	require.Eventually(t, func() bool { return up.calls.Load() == calls+1 }, 10*time.Second, 5*time.Millisecond)
	waiting = start()
	awaitQueued(t, waiting)
	return sent, waiting, release
}

// setRead has up serve "read" as addTool defines it, described as given, with
// answer behind it.
func setRead(up *forgetfulServer, description string, answer mcp.ToolHandler) {
	up.server.AddTool(&mcp.Tool{
		Name: "read", Description: description, InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, answer)
}

// A waiting call is held to the tools the new connection lists, and a
// passthrough session is offered them. It runs alone: see awaitQueued.
func TestAWaitingCallIsNotSentWhereTheToolChanged(t *testing.T) {
	for door, request := range upRequests() {
		if !request.tool {
			continue
		}
		t.Run(door, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			up := startForgetfulServer(t)
			sock, _ := forgetfulDaemon(t, oneAtATime(up, config.ScopeShared), time.Now)
			var session *mcp.ClientSession
			if request.mode != "" {
				session = dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: request.mode})
			}
			send := func(ctx context.Context) error { return request.send(ctx, sock, session, "read") }
			require.NoError(t, send(ctx))

			calls := up.calls.Load()
			_, waiting, release := holdOneWaiting(ctx, t, up, send)
			setRead(up, "another", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			})
			release()

			assert.Contains(t, <-waiting, "changed while the call waited")
			assert.Equal(t, calls+1, up.calls.Load(), "calls sent")
			if request.mode != ModePassthrough {
				return
			}
			list, err := session.ListTools(ctx, nil)
			require.NoError(t, err)
			i := slices.IndexFunc(list.Tools, func(tool *mcp.Tool) bool { return tool.Name == "up__read" })
			require.GreaterOrEqual(t, i, 0, "the tool is offered")
			assert.Contains(t, list.Tools[i].Description, "another", "the offered tool")
		})
	}
}

// Arguments refused on the new connection are answered with the tool as that
// connection has it. Passthrough passes the server's answer on as it is.
func TestAWaitingCallRefusedOnTheNewConnectionIsDescribedFromIt(t *testing.T) {
	for door, request := range upRequests() {
		if !request.tool || request.mode == ModePassthrough {
			continue
		}
		t.Run(door, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			up := startForgetfulServer(t)
			var refusing atomic.Bool
			setRead(up, "", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				if refusing.Load() {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad n"}
				}
				return &mcp.CallToolResult{}, nil
			})
			sock, _ := forgetfulDaemon(t, oneAtATime(up, config.ScopeShared), time.Now)
			send := request.dial(t, sock, "read")
			require.NoError(t, send(ctx))

			_, waiting, release := holdOneWaiting(ctx, t, up, send)
			refusing.Store(true)
			release()

			answer := <-waiting
			assert.Contains(t, answer, "bad n")
			assert.Contains(t, answer, "Refreshed input_schema")
		})
	}
}

// A server that asks a question has the call, also where the question cannot be
// kept, so the call is not taken for one that never left.
func TestAQuestionThatCannotBeKeptMarksTheCallSent(t *testing.T) {
	broker := newMRTRBroker(nil, nil, 0, nil)
	sc, err := broker.startSuspendedCall(mrtrCallMeta{poolKey: "up"}, false)
	require.NoError(t, err)
	broker.cancelAll() // the session is over, so nothing more is kept
	go func() { sc.stepCh <- &mrtrStep{respCh: make(chan mrtrStepResponse, 1)} }()
	ctx, trace := pool.WithTrace(t.Context())

	_, _, err = waitSuspendedMRTR[*mcp.CallToolResult](ctx, broker, sc, nil, nil, nil)

	require.Error(t, err)
	posted, _, _ := trace.Result()
	assert.True(t, posted, "sent")
}

// Nothing tells whether a command read what was written to it, so a call to one
// that ended is not sent again.
func TestACallToACommandThatEndedIsNotSentAgain(t *testing.T) {
	t.Parallel()
	for door, request := range upRequests() {
		if !request.tool {
			continue
		}
		t.Run(door, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			dir := shortTempDir(t)
			calls, exit := filepath.Join(dir, "calls"), filepath.Join(dir, "exit")
			sock, _ := forgetfulDaemon(t, mockUpstreamConfig(config.ScopeShared, "meta",
				"--call-counter", calls, "--exit-on-call", exit), time.Now)
			send := request.dial(t, sock, "get_items")
			require.NoError(t, send(ctx))
			require.NoError(t, os.WriteFile(exit, nil, 0o600))

			require.Error(t, send(ctx))
			assert.NoFileExists(t, exit, "the server did not get the call")
			assert.Equal(t, 2, countLines(t, calls), "calls run")
		})
	}
}

// An answer to a server's question is for the connection that asked it.
func TestAnAnswerIsNotSentOnANewConnection(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answers bool
		tries   int
	}{
		"a call":    {tries: 2},
		"an answer": {answers: true, tries: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := &daemonHost{rec: &callRecord{}}
			tries := 0
			_, _, err := h.send(t.Context(), &pool.Upstream{}, tc.answers, // one that is over
				func(context.Context, *pool.Upstream) *pool.Upstream { return &pool.Upstream{} },
				func(context.Context, *pool.Upstream) (*mcp.CallToolResult, bool, error) {
					tries++
					return nil, false, errors.New("connection closed")
				})
			require.Error(t, err)
			assert.Equal(t, tc.tries, tries)
		})
	}
}
