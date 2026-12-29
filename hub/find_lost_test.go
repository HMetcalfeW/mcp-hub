package hub_test

import (
	"bytes"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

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

// A list answered with nothing ends the connection a moment later. A second question asked in that moment
// sends no request on it, and must not be told that the server cannot be reached.
func TestAnEmptyListIsNamedAlikeEachTime(t *testing.T) {
	var broken atomic.Bool
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{named("a", "")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			if !broken.Load() || !bytes.Contains(body, []byte(`"tools/list"`)) {
				return false
			}
			w.WriteHeader(http.StatusOK)
			return true
		},
	})
	for range 25 { // each round meets that moment about one time in three
		broken.Store(false)
		h := newHub(t, hub.Options{}, fake(server))
		listOne(t, h, "fake")
		broken.Store(true)
		for range 3 {
			_, err := h.Tool(t.Context(), "fake__absent")
			var failure *hub.ServerError
			require.ErrorAs(t, err, &failure)
			assert.Equal(t, hub.CauseProtocol, failure.Cause)
			assert.Equal(t, http.StatusOK, failure.HTTPStatus)
		}
	}
}
