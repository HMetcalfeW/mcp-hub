package hub_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// spy is a tool that keeps the arguments it was sent.
type spy struct {
	mu   sync.Mutex
	args []string
}

func (s *spy) handle(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.args = append(s.args, string(req.Params.Arguments))
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
}

func (s *spy) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.args...)
}

func (s *spy) tool(name string) hubtest.Tool {
	return hubtest.Tool{Definition: &mcp.Tool{Name: name}, Handler: s.handle}
}

// records collects what the observer is given.
type records struct {
	mu  sync.Mutex
	all []hub.CallRecord
}

func (r *records) observe(_ context.Context, c hub.CallRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.all = append(r.all, c)
}

func (r *records) last(t *testing.T) hub.CallRecord {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.all)
	return r.all[len(r.all)-1]
}

func (r *records) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.all)
}

var leakChecked sync.Map // tests that check for leaks already

// newHub returns a hub that is closed, and checked for leaks, with the test.
func newHub(t *testing.T, o hub.Options, servers ...hub.Server) *hub.Hub {
	t.Helper()
	// Once, so that it runs after every hub of the test is closed.
	if _, again := leakChecked.LoadOrStore(t, true); !again {
		hubtest.CheckLeaks(t)
	}
	o.Name, o.Version = "test", "1"
	h, err := hub.New(o)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, h.Close(context.Background())) })
	require.NoError(t, h.SetServers(servers))
	return h
}

// nextTick waits until the clock shows a later time, so that a list read before is over a Fresh of one
// nanosecond. The clock of Windows can stand still for 16 ms.
func nextTick() {
	for start := time.Now().Round(0); !time.Now().Round(0).After(start); {
		time.Sleep(time.Millisecond)
	}
}

func fake(s *hubtest.Server) hub.Server {
	return hub.Server{Name: "fake", URL: s.URL(), Transport: s.Transport()}
}

func allow(context.Context, hub.PolicyCall) hub.Verdict {
	return hub.Verdict{Action: hub.Allow, Rule: "allow-all"}
}

func call(t *testing.T, h *hub.Hub, id, args string) (*hub.CallResult, error) {
	t.Helper()
	r := hub.CallRequest{ID: id}
	if args != "" {
		r.Args = json.RawMessage(args)
	}
	return h.Call(t.Context(), r)
}

func text(t *testing.T, res *hub.CallResult) string {
	t.Helper()
	require.NotNil(t, res)
	require.Len(t, res.Result.Content, 1)
	return res.Result.Content[0].(*mcp.TextContent).Text
}

// switchable is a transport that can be taken down.
type switchable struct {
	next http.RoundTripper
	off  atomic.Bool
}

func (s *switchable) RoundTrip(r *http.Request) (*http.Response, error) {
	if s.off.Load() {
		return nil, errors.New("down")
	}
	return s.next.RoundTrip(r)
}
