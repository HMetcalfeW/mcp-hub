package hub

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type oneToken string

func (o oneToken) Token(context.Context) (string, error)             { return string(o), nil }
func (o oneToken) Rejected(context.Context, string, Rejection) error { return nil }

func internalHub(t *testing.T, o Options, servers ...Server) *Hub {
	t.Helper()
	o.Name, o.Version = "test", "1"
	h, err := New(o)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, h.Close(context.Background())) })
	require.NoError(t, h.SetServers(servers))
	return h
}

// A call may hold a server that SetServers has replaced before it connected.
func TestReplacedServerIsNotConnected(t *testing.T) {
	hubtest.CheckLeaks(t)
	s := hubtest.NewServer(t, hubtest.ServerOptions{})
	h := internalHub(t, Options{}, Server{Name: "fake", URL: s.URL(), Transport: s.Transport()})
	old := h.server("fake")
	require.NoError(t, h.SetServers(nil))

	ld := old.link.Load()
	<-ld.Done
	require.Error(t, ld.Err)
	assert.Empty(t, s.Requests())

	err := h.unusable(t.Context(), old, ld.Err)
	require.ErrorIs(t, err, ErrUnknownTool, "the server was removed")
	require.NotErrorIs(t, err, ErrClosed, "the hub is open")

	require.NoError(t, h.SetServers([]Server{{Name: "fake", URL: s.URL(), Transport: s.Transport()}}))
	require.ErrorIs(t, h.unusable(t.Context(), old, ld.Err), ErrUnavailable, "it is there with new settings")
}

// What a closed connection answers depends on the moment, and the reason must
// not.
func TestARemovedServerIsNamedBeforeAnyOtherReason(t *testing.T) {
	s := hubtest.NewServer(t, hubtest.ServerOptions{})
	set := Server{Name: "fake", URL: s.URL(), Transport: s.Transport()}
	other := set
	other.Limits.Call = time.Hour
	met := map[string]error{
		"pool closed":     pool.ErrPoolClosed,
		"upstream closed": pool.ErrUpstreamClosed,
		"network":         &net.OpError{Op: "dial", Err: errors.New("refused")},
		"sign-in":         auth.ErrAuthRequired,
	}
	for name, err := range met {
		t.Run(name, func(t *testing.T) {
			h := internalHub(t, Options{}, set)
			held := h.server("fake")
			assert.NotContains(t, h.unusable(t.Context(), held, pool.ErrUpstreamClosed).Error(), "removed", "it is there")

			for _, tc := range []struct {
				servers []Server
				is      error
				says    string
			}{
				{nil, ErrUnknownTool, "it was removed"},
				{[]Server{other}, ErrUnavailable, "its settings were replaced"},
			} {
				require.NoError(t, h.SetServers(tc.servers))
				got := h.unusable(t.Context(), held, err)
				require.ErrorIs(t, got, tc.is)
				require.ErrorIs(t, got, err, "the first cause is kept")
				require.ErrorContains(t, got, tc.says)
				var failure *ServerError
				require.ErrorAs(t, got, &failure)
				assert.Equal(t, CauseClosed, failure.Cause)
			}

			ended, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, h.unusable(ended, held, err), context.Canceled, "the caller's own end comes first")
			require.NoError(t, h.Close(t.Context()))
			require.ErrorIs(t, h.unusable(t.Context(), held, err), ErrClosed)
		})
	}
}

// The list is fresh, so nothing meets the closed connection before the call is
// sent.
func TestACallHoldingARemovedServerIsNotSent(t *testing.T) {
	s := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
	set := Server{Name: "fake", URL: s.URL(), Transport: s.Transport()}
	h := internalHub(t, Options{}, set)
	c := &call{h: h, server: h.server("fake"), record: CallRecord{Tool: "change"}}
	ld := c.server.link.Load()
	<-ld.Done
	require.NoError(t, ld.Err)

	require.NoError(t, h.SetServers(nil))
	require.ErrorIs(t, c.unchanged(t.Context(), ld.Up, core.Allowed{}), ErrUnknownTool)
	set.Limits.Call = time.Hour
	require.NoError(t, h.SetServers([]Server{set}))
	require.ErrorIs(t, c.unchanged(t.Context(), ld.Up, core.Allowed{}), ErrUnavailable)
}

// A server that refused a call did not run it, also where the caller gave up
// before the hub came to read the answer.
func TestARefusedCallWasNotSent(t *testing.T) {
	c := &call{h: &Hub{ctx: t.Context()}, server: &server{cfg: Server{Name: "s"}}}
	gaveUp, cancel := context.WithCancel(t.Context())
	cancel()
	for status, want := range map[int]bool{http.StatusForbidden: false, http.StatusBadGateway: true} {
		sent, err := c.sendFailure(gaveUp, core.AttemptState{Posted: true, Status: status}, context.Canceled)
		assert.Equal(t, want, sent, status)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestWhichSettingsKeepTheConnection(t *testing.T) {
	base := Server{Name: "s", URL: "https://a.example/mcp", Transport: http.DefaultTransport}
	uncomparable := roundTripper(http.DefaultTransport.RoundTrip)
	for name, tc := range map[string]struct {
		change func(*Server)
		keeps  bool
	}{
		"nothing":     {func(*Server) {}, true},
		"tags":        {func(s *Server) { s.Tags = []string{"x"} }, true},
		"trust":       {func(s *Server) { s.TrustAnnotations = true }, true},
		"accepted":    {func(s *Server) { s.Accepted = map[string]string{"a": "b"} }, true},
		"url":         {func(s *Server) { s.URL = "https://b.example/mcp" }, false},
		"transport":   {func(s *Server) { s.Transport = &http.Transport{} }, false},
		"a func":      {func(s *Server) { s.Transport = uncomparable }, false},
		"tokens":      {func(s *Server) { s.Tokens = oneToken("t") }, false},
		"limits":      {func(s *Server) { s.Limits = Limits{Call: time.Hour} }, false},
		"same limits": {func(s *Server) { s.Limits = Limits{Call: defaultLimits.Call} }, true},
	} {
		h := internalHub(t, Options{}, base)
		old := h.server("s").link
		next := base
		tc.change(&next)
		require.NoError(t, h.SetServers([]Server{next}), name)
		assert.Equal(t, tc.keeps, h.server("s").link == old, name)
		require.NoError(t, h.SetServers([]Server{next}), name)
	}
}

func TestAcceptedIsCopied(t *testing.T) {
	accepted := map[string]string{"a": "one"}
	h := internalHub(t, Options{}, Server{Name: "s", URL: "https://a.example/mcp", Accepted: accepted})
	accepted["a"] = "two"
	assert.Equal(t, "one", h.server("s").cfg.Accepted["a"])
}

func TestLateAnswerCountsForNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	allow := Verdict{Action: Allow}
	assert.Equal(t, allow, inTime(ctx, allow))
	cancel()
	assert.Equal(t, Refuse, inTime(ctx, allow).Action)
}

// The observer counts as part of its call, which is what Close waits for.
func TestObserverRunsBeforeTheCallIsDone(t *testing.T) {
	var (
		h       *Hub
		running []string
	)
	h = internalHub(t, Options{Observe: func(context.Context, CallRecord) { running = h.ops.running() }})
	_, err := h.Call(t.Context(), CallRequest{ID: "none__a"})
	require.ErrorIs(t, err, ErrUnknownTool)
	assert.Equal(t, []string{"call"}, running)
}

func TestOwnCodesAreNotTheServers(t *testing.T) {
	assert.False(t, fromServer(&jsonrpc.Error{Code: -32004}))
	assert.True(t, fromServer(&jsonrpc.Error{Code: jsonrpc.CodeInvalidParams}))
}
