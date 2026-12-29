package hubtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
)

// ended is a test that has run its cleanups and kept what was reported.
type ended struct {
	testing.TB
	cleanups []func()
	errors   []string
}

func (e *ended) Helper()                   {}
func (e *ended) Cleanup(f func())          { e.cleanups = append(e.cleanups, f) }
func (e *ended) Errorf(f string, a ...any) { e.errors = append(e.errors, fmt.Sprintf(f, a...)) }

func (e *ended) end() {
	for i := len(e.cleanups) - 1; i >= 0; i-- {
		e.cleanups[i]()
	}
}

func connected(t *testing.T, s *Server, o hub.Options) *hub.Hub {
	t.Helper()
	o.Name, o.Version = "test", "1"
	h, err := hub.New(o)
	require.NoError(t, err)
	require.NoError(t, h.SetServers([]hub.Server{{Name: "fake", URL: s.URL(), Transport: s.Transport()}}))
	_, err = h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	return h
}

func TestCheckLeaksReportsAHubLeftOpen(t *testing.T) {
	was := leakWait
	defer func() { leakWait = was }()
	leakWait = 10 * time.Millisecond
	CheckLeaks(t)
	s := NewServer(t, ServerOptions{Tools: []Tool{{Definition: &mcp.Tool{Name: "a"}}}})
	h := connected(t, s, hub.Options{})

	open := &ended{TB: t}
	CheckLeaks(open)
	open.end()
	require.Len(t, open.errors, 1)
	assert.Contains(t, open.errors[0], "is Hub.Close called?")

	leakWait = was // the network needs a moment to end after a close
	require.NoError(t, h.Close(context.Background()))
	closed := &ended{TB: t}
	CheckLeaks(closed)
	closed.end()
	assert.Empty(t, closed.errors)
}

func TestFaultsMeetToolCallsOnly(t *testing.T) {
	CheckLeaks(t)
	s := NewServer(t, ServerOptions{Tools: []Tool{{Definition: &mcp.Tool{Name: "a"}}}})
	s.Fail(FaultClose, 1)
	h := connected(t, s, hub.Options{
		Policy: func(context.Context, hub.PolicyCall) hub.Verdict { return hub.Verdict{Action: hub.Allow} },
		Limits: hub.Limits{Call: 100 * time.Millisecond},
	})
	t.Cleanup(func() { assert.NoError(t, h.Close(context.Background())) })
	call := func() (*hub.CallResult, error) {
		return h.Call(t.Context(), hub.CallRequest{ID: "fake__a", Args: []byte(`{"n":1}`)})
	}

	_, err := call()
	require.ErrorIs(t, err, hub.ErrNoAnswer)
	res, err := call()
	require.NoError(t, err)
	assert.Equal(t, `{"n":1}`, res.Result.Content[0].(*mcp.TextContent).Text)

	s.Fail(FaultHang, 1)
	_, err = call()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	s.Fail(FaultReject, 1)
	_, err = call()
	require.ErrorIs(t, err, hub.ErrSignInRequired)
}
