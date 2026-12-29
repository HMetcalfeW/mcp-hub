package hub_test

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// hungAfter is how long a test here waits before it calls the hub hung.
const hungAfter = 10 * time.Second

// nosyError is an error of the program: errors.Is and errors.As run its methods,
// which run ask.
type nosyError struct {
	ask   func()
	wraps error
}

func (e *nosyError) Error() string { return "nosy" }
func (e *nosyError) Is(error) bool { e.ask(); return false }
func (e *nosyError) As(any) bool   { e.ask(); return false }
func (e *nosyError) Unwrap() error { return e.wraps }

// failingSource answers Token with token and err, and Rejected with rejected.
type failingSource struct {
	token         string
	err, rejected error
}

func (s failingSource) Token(context.Context) (string, error) { return s.token, s.err }

func (s failingSource) Rejected(context.Context, string, hub.Rejection) error { return s.rejected }

// boundedHub is a hub whose Close gives up, so that a test that found it hung
// still ends.
func boundedHub(t *testing.T, s hub.Server) *hub.Hub {
	t.Helper()
	hubtest.CheckLeaks(t)
	h, err := hub.New(hub.Options{Name: "test", Version: "1"})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), hungAfter)
		defer cancel()
		assert.NoError(t, h.Close(ctx))
	})
	require.NoError(t, h.SetServers([]hub.Server{s}))
	return h
}

// within ends the test run if fn does not return. Nothing ends a goroutine that
// waits for its own lock, and with one left behind every later leak check fails.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(hungAfter):
		panic(t.Name() + ": " + what + " did not return")
	}
}

func TestAnErrorOfTheProgramMayAskForTheStatus(t *testing.T) {
	const url = "https://example.invalid/mcp"
	for name, tc := range map[string]struct {
		server func(t *testing.T, ask func()) hub.Server
		state  hub.State
		reason string
		cause  hub.Cause
	}{
		"from Token": {
			server: func(_ *testing.T, ask func()) hub.Server {
				return hub.Server{Name: "a", URL: url, Tokens: failingSource{err: &nosyError{ask: ask}}}
			},
			state: hub.StateSignInRequired, reason: "sign-in required", cause: hub.CauseSignIn,
		},
		"from Rejected": {
			server: func(t *testing.T, ask func()) hub.Server {
				t.Helper()
				refusing := hubtest.NewServer(t, hubtest.ServerOptions{Authorize: func(string) bool { return false }})
				// Only a Rejected error that says "not now" is kept.
				return withTokens(refusing, failingSource{token: "old", rejected: &nosyError{ask: ask, wraps: hub.ErrUnavailable}})
			},
			state: hub.StateUnavailable, reason: "it cannot be reached", cause: hub.CauseNetwork,
		},
		"from a Transport": {
			server: func(_ *testing.T, ask func()) hub.Server {
				down := testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, &nosyError{ask: ask}
				})
				return hub.Server{Name: "a", URL: url, Transport: down}
			},
			state: hub.StateUnavailable, reason: "it cannot be reached", cause: hub.CauseNetwork,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var (
				h     *hub.Hub
				asked atomic.Bool
			)
			h = boundedHub(t, tc.server(t, func() {
				asked.Store(true)
				h.Status()
			}))

			var status []hub.ServerStatus
			within(t, "Search", func() {
				_, err := h.Search(t.Context(), hub.SearchRequest{Wait: time.Minute})
				assert.NoError(t, err)
			})
			within(t, "Status", func() { status = h.Status() })

			assert.True(t, asked.Load(), "no method of the error ran")
			require.Len(t, status, 1)
			assert.Equal(t, tc.state, status[0].State)
			assert.Equal(t, tc.reason, status[0].Reason)
			assert.Equal(t, tc.cause, status[0].Cause)
			assert.Zero(t, status[0].HTTPStatus)
		})
	}
}

func TestStatusAnswersWhileAnErrorOfTheProgramIsRead(t *testing.T) {
	reading, release := make(chan struct{}), make(chan struct{})
	began := sync.OnceFunc(func() { close(reading) })
	end := sync.OnceFunc(func() { close(release) })
	slow := &nosyError{ask: func() {
		began()
		<-release
	}}
	h := boundedHub(t, hub.Server{Name: "a", URL: "https://example.invalid/mcp", Tokens: failingSource{err: slow}})
	// Before the hub closes, so that the load ends also when the test failed.
	t.Cleanup(end)

	searched := make(chan struct{})
	go func() {
		defer close(searched)
		_, _ = h.Search(t.Context(), hub.SearchRequest{Wait: time.Minute})
	}()
	within(t, "the read of the error", func() { <-reading })
	within(t, "Status", func() { h.Status() })
	end()
	within(t, "Search", func() { <-searched })
}
