package daemon

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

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
					sock, _ := forgetfulDaemon(t, config.ServerConfig{
						Transport: config.TransportHTTP, URL: up.url, Scope: scope, MaxInflight: 1,
					}, time.Now)
					send := request.dial(t, sock, "read")
					require.NoError(t, send(ctx))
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
					release := up.holdLostCalls(t)
					connects, calls := up.connects.Load(), up.calls.Load()
					sent := start()
					require.Eventually(t, func() bool { return up.calls.Load() == calls+1 }, 10*time.Second, 5*time.Millisecond)
					waiting := start()
					awaitQueued(t, waiting)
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
