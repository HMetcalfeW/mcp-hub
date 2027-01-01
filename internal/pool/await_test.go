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
)

// With another call on the connection, go-sdk reports the end of it only after
// the server has answered the DELETE of the session.
func TestAListReadThatEndsTheConnectionReturnsWithItEnded(t *testing.T) {
	server := newTestHTTPMCPServer(nil)
	entered, release := make(chan struct{}), make(chan struct{})
	server.AddTool(&mcp.Tool{Name: "slow", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(entered)
			<-release
			return &mcp.CallToolResult{}, nil
		})
	sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	var forgotten atomic.Bool
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !forgotten.Load() {
			sessions.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete {
			time.Sleep(400 * time.Millisecond)
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	p := newTestPool(t, Options{})
	answer := sync.OnceFunc(func() { close(release) })
	t.Cleanup(answer)
	u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{Name: "up", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
	called := make(chan error, 1)
	go func() {
		_, err := u.CallTool(context.Background(), "slow", nil)
		called <- err
	}()
	<-entered
	forgotten.Store(true)

	_, err = u.RefreshTools(context.Background())
	require.ErrorContains(t, err, "Bad Request")
	assert.False(t, u.Healthy())
	answer()
	require.Error(t, <-called)
}

// Nothing is waited for where the connection stays.
func TestAwaitEndReturnsAtOnceWhereTheConnectionStays(t *testing.T) {
	u := &Upstream{done: make(chan struct{})} // which never ends
	for name, err := range map[string]error{
		"an answer with an error": &jsonrpc.Error{Code: -32603},
		"a 403 on legacy SSE":     keptError{auth.ErrForbidden},
		"a list that timed out":   fmt.Errorf("calling: %w", context.DeadlineExceeded),
	} {
		start := time.Now()
		u.awaitEnd(t.Context(), err)
		assert.Less(t, time.Since(start), endWait, name)
	}
}

// lostBefore makes connections that go-sdk has ended by the time a tool call is
// written: the call gets the failure go-sdk kept. The reader then takes a while
// to end, as it does while the session is being deleted.
type lostBefore struct {
	mcp.Transport
	sent bool // the call is recorded as sent before it fails
}

func (t lostBefore) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	return lostConn{conn, t.sent}, err
}

type lostConn struct {
	mcp.Connection
	sent bool
}

func (c lostConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok && req.Method == "tools/call" {
		if c.sent {
			MarkSent(ctx)
		}
		return errors.New(`sending "tools/call": Bad Request`)
	}
	return c.Connection.Write(ctx, msg)
}

func (c lostConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	msg, err := c.Connection.Read(ctx)
	if err != nil {
		time.Sleep(100 * time.Millisecond)
	}
	return msg, err
}

// The caller of a call that never left makes it again where the connection reads
// as over. Nothing is waited for where it makes none again: a call that may have
// left, or one over a pipe, where nothing says what left.
func TestACallThatNeverLeftReturnsWithTheConnectionEnded(t *testing.T) {
	for name, c := range map[string]struct {
		transport     string
		sent, healthy bool
	}{
		"nothing left": {TransportHTTP, false, false},
		"it may have":  {TransportHTTP, true, true},
		"over a pipe":  {TransportStdio, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			client, server := mcp.NewInMemoryTransports()
			_, err := newTestHTTPMCPServer(nil).Connect(t.Context(), server, nil)
			require.NoError(t, err)
			session, err := mcp.NewClient(&mcp.Implementation{Name: "c", Version: "1"}, nil).Connect(
				t.Context(), lostBefore{client, c.sent},
				&mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion})
			require.NoError(t, err)
			u := &Upstream{
				spec: UpstreamSpec{Name: "up", Transport: c.transport}, session: session,
				logger: slog.New(slog.DiscardHandler), sem: make(chan struct{}, 1),
				done: make(chan struct{}), gate: newWorkGate(),
			}
			u.healthy.Store(true)
			u.startMonitor(nil)
			t.Cleanup(func() { <-u.monDone })

			_, err = u.CallTool(t.Context(), "tool", nil)

			require.ErrorContains(t, err, "Bad Request")
			assert.Equal(t, c.healthy, u.Healthy())
		})
	}
}

// answering is a server whose tool lists, once broken is set, are result in a body of the type.
func answering(t *testing.T, broken *atomic.Bool, stateless bool, mediaType, result string) string {
	t.Helper()
	server := newTestHTTPMCPServer(nil)
	sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: stateless}) // without a session, 2026-07-28 is spoken
	return newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var msg struct {
			ID     json.RawMessage
			Method string
		}
		if !broken.Load() || json.Unmarshal(body, &msg) != nil || msg.Method != "tools/list" {
			sessions.ServeHTTP(w, r)
			return
		}
		answer := `{"jsonrpc":"2.0","id":` + string(msg.ID) + `,"result":` + result + `}`
		if mediaType == "text/event-stream" {
			answer = "event: message\ndata: " + answer + "\n\n"
		}
		w.Header().Set("Content-Type", mediaType)
		_, _ = io.WriteString(w, answer)
	})).URL
}

func TestAListThatCannotBeUsedIsNotWaitedOnWhereTheConnectionStays(t *testing.T) {
	const limit = 1 << 16
	for name, c := range map[string]struct {
		stateless               bool
		mediaType, result, says string
	}{
		"a result of another shape": {false, "application/json", `{"tools":"none"}`, "cannot unmarshal"},
		"an event over the limit": {
			false, "text/event-stream", `{"tools":[],"pad":"` + strings.Repeat("a", limit) + `"}`, "over the size limit",
		},
		// From 2026-07-28 no one request ends the connection.
		"a content type of no use": {true, "text/plain", `{}`, "unsupported content type"},
	} {
		t.Run(name, func(t *testing.T) {
			var broken atomic.Bool
			url := answering(t, &broken, c.stateless, c.mediaType, c.result) // first, so that it closes last
			p := newTestPool(t, Options{})
			u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{
				Name: "up", Transport: TransportHTTP, URL: url, ResponseBytes: limit,
			})
			require.NoError(t, err)
			broken.Store(true)

			start := time.Now()
			_, err = u.RefreshTools(context.Background())

			require.ErrorContains(t, err, c.says)
			assert.Less(t, time.Since(start), endWait/2)
			assert.True(t, u.Healthy())
		})
	}
}

// The pool asks about a session refused with an error for no request, whatever the request was. A
// server that gave no session has none to forget.
func TestAResourceReadOnAForgottenSessionSaysItWasReset(t *testing.T) {
	for name, stateless := range map[string]bool{"a session": false, "no session": true} {
		t.Run(name, func(t *testing.T) {
			sessions := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) },
				&mcp.StreamableHTTPOptions{Stateless: stateless})
			var forgotten atomic.Bool
			var pings atomic.Int64
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !forgotten.Load() {
					sessions.ServeHTTP(w, r)
					return
				}
				if body, _ := io.ReadAll(r.Body); bytes.Contains(body, []byte(`"method":"ping"`)) {
					pings.Add(1)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":"server-error","error":{"code":-32600,"message":"no session"}}`)
			}))
			p := newTestPool(t, Options{})
			u, err := p.Acquire(context.Background(), "", "", UpstreamSpec{Name: "up", Transport: TransportHTTP, URL: ts.URL})
			require.NoError(t, err)
			forgotten.Store(true)

			_, err = u.ReadResource(context.Background(), "file:///gone", nil)

			require.Error(t, err)
			assert.Equal(t, !stateless, errors.Is(err, ErrSessionReset), err)
			assert.Equal(t, stateless, u.Healthy())
			assert.Equal(t, !stateless, pings.Load() == 1, "asked only where there is a session")
		})
	}
}
