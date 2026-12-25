package pool

import (
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// An answer that says it is over the limit costs its own call only.
func TestResponseLimitLeavesOtherCallsAlone(t *testing.T) {
	var calls atomic.Int32
	waiting, release := make(chan struct{}), make(chan struct{})
	rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) {
		size := 1
		if calls.Add(1) == 1 {
			close(waiting)
			<-release
		} else {
			size = testLimit + 1
		}
		writeWithLength(w, http.StatusOK, "application/json", textResult(id, size))
	})
	u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", limitSpec(rawURL))
	require.NoError(t, err)
	small := make(chan error, 1)
	go func() {
		_, callErr := u.CallTool(t.Context(), "ping_tool", nil)
		small <- callErr
	}()
	<-waiting
	_, err = u.CallTool(t.Context(), "ping_tool", nil)
	close(release)
	require.ErrorIs(t, err, ErrResponseTooLarge)
	require.NoError(t, <-small)
}
