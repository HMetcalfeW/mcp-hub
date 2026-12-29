package hub

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// go-sdk posts more on the context of a call than the call, and in any order.
func TestOnlyTheCallIsRecorded(t *testing.T) {
	var status int
	wire := &tokenTransport{next: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody}, nil
	})}
	a := &attempt{}
	post := func(message string, answer int) {
		t.Helper()
		status = answer
		ctx := context.WithValue(t.Context(), attemptKey{}, a)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/mcp", strings.NewReader(message))
		require.NoError(t, err)
		req.Header.Set("Mcp-Session-Id", "one")
		resp, err := wire.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	post(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"change"}}`, http.StatusOK)

	post(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`, http.StatusNotFound)
	assert.Equal(t, http.StatusOK, a.status)
	assert.False(t, a.sessionLost())
	_, last := wire.signedOut()
	assert.Equal(t, http.StatusOK, last)

	// A read of the list is the server's, not the call's.
	post(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, http.StatusUnauthorized)
	assert.Equal(t, http.StatusOK, a.status)
	_, last = wire.signedOut()
	assert.Equal(t, http.StatusUnauthorized, last)
}

// A server that refused a call did not run it, also where the caller gave up
// before the hub came to read the answer.
func TestARefusedCallWasNotSent(t *testing.T) {
	c := &call{h: &Hub{ctx: t.Context()}, server: &server{cfg: Server{Name: "s"}}}
	gaveUp, cancel := context.WithCancel(t.Context())
	cancel()
	for status, want := range map[int]bool{http.StatusForbidden: false, http.StatusBadGateway: true} {
		sent, err := c.sendFailure(gaveUp, &attempt{posted: true, status: status}, context.Canceled)
		assert.Equal(t, want, sent, status)
		require.ErrorIs(t, err, context.Canceled)
	}
}
