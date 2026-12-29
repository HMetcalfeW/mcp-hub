package hub_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// The kinds of value a token source can be.
type (
	pointerSource struct{ token string }
	valueSource   string
	funcSource    func(context.Context) (string, error)
	sliceSource   struct{ tokens []string }
)

func (s *pointerSource) Token(context.Context) (string, error)               { return s.token, nil }
func (*pointerSource) Rejected(context.Context, string, hub.Rejection) error { return nil }
func (s valueSource) Token(context.Context) (string, error)                  { return string(s), nil }
func (valueSource) Rejected(context.Context, string, hub.Rejection) error    { return nil }
func (f funcSource) Token(ctx context.Context) (string, error)               { return f(ctx) }
func (funcSource) Rejected(context.Context, string, hub.Rejection) error     { return nil }
func (s sliceSource) Token(context.Context) (string, error)                  { return s.tokens[0], nil }
func (sliceSource) Rejected(context.Context, string, hub.Rejection) error    { return nil }

// Every connection reads the list once, so the reads count the connections.
func TestWhichTokenSourcesKeepTheConnection(t *testing.T) {
	one := &pointerSource{"t"}
	give := funcSource(func(context.Context) (string, error) { return "t", nil })
	for name, tc := range map[string]struct {
		first, second hub.TokenSource
		connects      int32
	}{
		"nil":                   {nil, nil, 1},
		"one pointer twice":     {one, one, 1},
		"two pointers":          {&pointerSource{"t"}, &pointerSource{"t"}, 2},
		"equal values":          {valueSource("t"), valueSource("t"), 1},
		"a func":                {give, give, 2},
		"a struct with a slice": {sliceSource{[]string{"t"}}, sliceSource{[]string{"t"}}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			var (
				s     spy
				lists atomic.Int32
			)
			server := hubtest.NewServer(t, hubtest.ServerOptions{
				Tools: []hubtest.Tool{s.tool("change")},
				Intercept: func(_ http.ResponseWriter, r *http.Request) bool {
					if body, _ := io.ReadAll(r.Body); bytes.Contains(body, []byte(`"tools/list"`)) {
						lists.Add(1)
					}
					return false
				},
			})
			h := newHub(t, hub.Options{})
			for _, src := range []hub.TokenSource{tc.first, tc.second} {
				require.NoError(t, h.SetServers([]hub.Server{withTokens(server, src)}))
				listed, err := h.List(t.Context(), hub.ListRequest{Wait: time.Minute})
				require.NoError(t, err)
				require.Len(t, listed.Servers[0].Tools, 1)
			}
			assert.Equal(t, tc.connects, lists.Load())
		})
	}
}

// notNow is a program's own error for a token that cannot be had now.
type notNow struct{}

func (*notNow) Error() string { return "not now" }
func (*notNow) Unwrap() error { return hub.ErrUnavailable }

// failsLater answers as its two errors say at the time.
type failsLater struct {
	mu              sync.Mutex
	token, rejected error
}

func (s *failsLater) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "t", s.token
}

func (s *failsLater) Rejected(context.Context, string, hub.Rejection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rejected
}

func TestATokenThatCannotBeHadNowKeepsItsErrors(t *testing.T) {
	own := &notNow{}
	check := func(t *testing.T, err error) {
		t.Helper()
		require.ErrorIs(t, err, hub.ErrUnavailable)
		require.NotErrorIs(t, err, hub.ErrSignInRequired)
		var found *notNow
		require.ErrorAs(t, err, &found)
		assert.Same(t, own, found)
	}
	for name, tc := range map[string]struct {
		src     *failsLater
		refuses bool // the server takes no token
		fail    func(*hubtest.Server, *failsLater)
	}{
		"Token, at connect":    {src: &failsLater{token: own}},
		"Rejected, at connect": {src: &failsLater{rejected: own}, refuses: true},
		"Token, at a call":     {src: &failsLater{}, fail: func(_ *hubtest.Server, s *failsLater) { s.token = own }},
		"Rejected, at a call": {src: &failsLater{rejected: own}, fail: func(server *hubtest.Server, _ *failsLater) {
			server.Fail(hubtest.FaultReject, 1)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			var s spy
			server := hubtest.NewServer(t, hubtest.ServerOptions{
				Tools:     []hubtest.Tool{s.tool("change")},
				Authorize: func(string) bool { return !tc.refuses },
			})
			h := newHub(t, hub.Options{Policy: allow}, withTokens(server, tc.src))
			if tc.fail == nil {
				_, err := h.Tool(t.Context(), "fake__change")
				check(t, err)
				status := h.Status()[0]
				assert.Equal(t, hub.StateUnavailable, status.State)
				assert.Equal(t, "it cannot be reached", status.Reason)
				assert.Equal(t, hub.CauseNetwork, status.Cause)
				return
			}
			_, err := h.Tool(t.Context(), "fake__change")
			require.NoError(t, err)
			tc.src.mu.Lock()
			tc.fail(server, tc.src)
			tc.src.mu.Unlock()
			_, err = call(t, h, "fake__change", "")
			check(t, err)
			assert.Equal(t, `hub: call fake__change: server "fake": no access token can be had now; call again later`, err.Error())
			assert.False(t, callError(t, err).Sent)
			assert.NotEqual(t, hub.StateSignInRequired, h.Status()[0].State)
		})
	}
}

// panics is a source whose Rejected panics, and unreadable one whose error panics when it is asked what it is.
type (
	panics          struct{ valueSource }
	unreadable      struct{ valueSource }
	unreadableError struct{}
)

func (panics) Rejected(context.Context, string, hub.Rejection) error     { panic("rejected") }
func (unreadable) Rejected(context.Context, string, hub.Rejection) error { return unreadableError{} }

func (unreadableError) Error() string { return "unreadable" }
func (unreadableError) Is(error) bool { panic("is") }

func TestAPanicOfRejectedIsRecovered(t *testing.T) {
	for name, src := range map[string]hub.TokenSource{"in Rejected": panics{"t"}, "in its error": unreadable{"t"}} {
		t.Run(name, func(t *testing.T) {
			server := hubtest.NewServer(t, hubtest.ServerOptions{Authorize: func(string) bool { return false }})
			h := newHub(t, hub.Options{}, withTokens(server, src))
			_, err := h.Tool(t.Context(), "fake__change")
			require.ErrorIs(t, err, hub.ErrSignInRequired)
		})
	}
}

func TestCloseNamesATokenSourceThatDoesNotReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		stuck := funcSource(func(context.Context) (string, error) { <-release; return "", nil })
		h, err := hub.New(hub.Options{Name: "test", Version: "1"})
		require.NoError(t, err)
		down := testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("down") })
		require.NoError(t, h.SetServers([]hub.Server{{Name: "a", URL: "https://example.invalid/mcp", Tokens: stuck, Transport: down}}))
		_, err = h.Search(t.Context(), hub.SearchRequest{Wait: -1})
		require.NoError(t, err)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err = h.Close(ctx)
		close(release)
		require.ErrorContains(t, err, "token source")
	})
}
