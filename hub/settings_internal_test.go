package hub

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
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

	ld := h.load(old.link)
	<-ld.done
	require.Error(t, ld.err)
	assert.Empty(t, s.Requests())

	err := h.unusable(t.Context(), old, ld.err)
	require.ErrorIs(t, err, ErrUnknownTool, "the server was removed")
	require.NotErrorIs(t, err, ErrClosed, "the hub is open")

	require.NoError(t, h.SetServers([]Server{{Name: "fake", URL: s.URL(), Transport: s.Transport()}}))
	require.ErrorIs(t, h.unusable(t.Context(), old, ld.err), ErrUnavailable, "it is there with new settings")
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
