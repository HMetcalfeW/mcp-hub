package hub_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"sync"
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

// A server that was started again has lost the session. A name the held list has not is looked up on a
// new connection, not answered with a server that is down.
func TestAToolIsLookedUpAgainWhenTheConnectionWasLost(t *testing.T) {
	before := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", "")}})
	after := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", ""), named("b", "")}})
	for name, ask := range map[string]func(*hub.Hub) error{
		"definition": func(h *hub.Hub) error { _, err := h.Tool(t.Context(), "fake__b"); return err },
		"call":       func(h *hub.Hub) error { _, err := call(t, h, "fake__b", ""); return err },
	} {
		t.Run(name, func(t *testing.T) {
			var restarted atomic.Bool
			server := hub.Server{Name: "fake", URL: before.URL(), Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				if restarted.Load() {
					return after.Transport().RoundTrip(r)
				}
				return before.Transport().RoundTrip(r)
			})}
			h := newHub(t, hub.Options{Policy: allow}, server)
			require.Equal(t, []string{"fake__a"}, toolIDs(listOne(t, h, "fake").Tools))

			restarted.Store(true)

			require.NoError(t, ask(h))
			_, err := h.Tool(t.Context(), "fake__absent")
			require.ErrorIs(t, err, hub.ErrUnknownTool)
		})
	}
}

// A list answered with nothing ends the connection, once the calls on it have ended. A question asked
// before that sends no request on it, and must not be told that the server cannot be reached.
func TestAnEmptyListIsNamedAlikeEachTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var broken atomic.Bool
		release := make(chan struct{})
		slow := hubtest.Tool{Definition: &mcp.Tool{Name: "slow"}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			<-release
			return &mcp.CallToolResult{}, nil
		}}
		server := hubtest.NewServer(t, hubtest.ServerOptions{
			Tools: []hubtest.Tool{slow},
			Intercept: func(w http.ResponseWriter, r *http.Request) bool {
				body, _ := io.ReadAll(r.Body)
				if !broken.Load() || !bytes.Contains(body, []byte(`"tools/list"`)) {
					return false
				}
				w.WriteHeader(http.StatusOK)
				return true
			},
		})
		h := newHub(t, hub.Options{Policy: allow}, fake(server))
		ran, asked := make(chan error, 1), make(chan error, 2)
		go func() {
			_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__slow"})
			ran <- err
		}()
		synctest.Wait() // the call holds the connection open
		broken.Store(true)
		for range 2 {
			go func() {
				_, err := h.Tool(t.Context(), "fake__absent")
				asked <- err
			}()
			synctest.Wait()
		}
		close(release)
		require.NoError(t, <-ran)
		for range 2 {
			var failure *hub.ServerError
			require.ErrorAs(t, <-asked, &failure)
			assert.Equal(t, hub.CauseProtocol, failure.Cause)
			assert.Equal(t, http.StatusOK, failure.HTTPStatus)
		}
	})
}

// A server that ends the session after every list is given a second connection, and no third.
func TestALookupGivesUpAfterTheSecondConnection(t *testing.T) {
	var (
		listed sync.Map
		reads  atomic.Int64
	)
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{named("a", "")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			if !bytes.Contains(body, []byte(`"tools/list"`)) {
				return false
			}
			reads.Add(1)
			_, again := listed.LoadOrStore(r.Header.Get("Mcp-Session-Id"), true)
			if again {
				w.WriteHeader(http.StatusNotFound)
			}
			return again
		},
	})
	h := newHub(t, hub.Options{}, fake(server))
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	_, err := h.Tool(ctx, "fake__absent")
	var failure *hub.ServerError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, http.StatusNotFound, failure.HTTPStatus)
	assert.EqualValues(t, 4, reads.Load())
}

// A server replaced while a tool is looked up on it is not reported as one that cannot be used.
func TestAServerReplacedDuringALookupIsNoServerDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lost atomic.Bool
		answer := make(chan struct{})
		server := hubtest.NewServer(t, hubtest.ServerOptions{
			Tools: []hubtest.Tool{named("a", "")},
			Intercept: func(w http.ResponseWriter, r *http.Request) bool {
				body, _ := io.ReadAll(r.Body)
				if !bytes.Contains(body, []byte(`"tools/list"`)) || !lost.CompareAndSwap(true, false) {
					return false
				}
				<-answer
				w.WriteHeader(http.StatusNotFound)
				return true
			},
		})
		var (
			mu    sync.Mutex
			lines []string
		)
		h := newHub(t, hub.Options{Log: func(_ hub.Level, msg string, _ ...any) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, msg)
		}}, fake(server))
		listOne(t, h, "fake")
		lost.Store(true)
		asked := make(chan error, 1)
		go func() {
			_, err := h.Tool(t.Context(), "fake__absent")
			asked <- err
		}()
		synctest.Wait()

		other := fake(server)
		other.URL += "/other"
		require.NoError(t, h.SetServers([]hub.Server{other}))
		close(answer)

		require.ErrorContains(t, <-asked, "its settings were replaced")
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		assert.False(t, slices.Contains(lines, "server not usable"), "%v", lines)
	})
}
