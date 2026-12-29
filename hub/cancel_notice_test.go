package hub_test

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
)

// go-sdk posts notifications/cancelled on the context of the call, from a
// goroutine of its own, so whether it is answered before the hub reads what
// became of the call depends on timing. With blockingcancelnotify it is always
// answered first, an order a busy machine can give. go-sdk reads the flag as the
// process starts, so the test runs itself again with it. go-sdk is due to drop
// the flag; TestOnlyTheCallIsRecorded does not need it.
func TestAnswerToTheCancelNoticeIsNotTheCalls(t *testing.T) {
	const flag = "blockingcancelnotify=1"
	if os.Getenv("MCPGODEBUG") != flag {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), "MCPGODEBUG="+flag)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: "+t.Name(), "%s", out)
		return
	}
	for name, status := range map[string]int{
		"notice accepted":  http.StatusAccepted,
		"notice refused":   http.StatusUnauthorized,
		"notice not found": http.StatusNotFound, // on a server with a session
	} {
		t.Run(name, func(t *testing.T) {
			w := newWire(t)
			// An event over the size limit: the call is given up while the server has it.
			w.on(func(rw http.ResponseWriter, _ *http.Request) {
				rw.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(rw, "data: %s\n\n", strings.Repeat(" ", 1<<20))
			})
			w.onNotice(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(status) })
			var rec records
			h := newHub(t, hub.Options{Policy: allow, Observe: rec.observe, Limits: hub.Limits{ResponseBytes: 64 << 10}},
				hub.Server{Name: "fake", URL: w.URL})

			_, err := call(t, h, "fake__change", "")

			require.Positive(t, w.notices.Load(), "go-sdk did not wait for the notice: the order is not forced")
			assert.Equal(t, int32(1), w.calls.Load(), "not sent again")
			require.ErrorIs(t, err, hub.ErrTooLarge)
			require.ErrorIs(t, err, hub.ErrNoAnswer)
			require.NotErrorIs(t, err, hub.ErrSignInRequired)
			ce := callError(t, err)
			assert.True(t, ce.Sent)
			assert.Equal(t, http.StatusOK, ce.HTTPStatus, "of the answer to the call")
			assert.True(t, rec.last(t).Sent)
			assert.Equal(t, hub.OutcomeFailed, rec.last(t).Outcome)
			assert.NotEqual(t, hub.StateSignInRequired, h.Status()[0].State)
		})
	}
}
