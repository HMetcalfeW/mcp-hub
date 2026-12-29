package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestTraceKeepsTheLastAnswer(t *testing.T) {
	ctx, trace := WithTrace(t.Context())
	trace.record(&http.Response{StatusCode: http.StatusUnauthorized}, nil, false)
	trace.record(&http.Response{StatusCode: http.StatusOK}, nil, false)

	posted, status, err := trace.Result()
	assert.True(t, posted)
	assert.Equal(t, http.StatusOK, status)
	require.NoError(t, err)

	other, sent := WithTrace(t.Context())
	MarkSent(CopyTrace(other, ctx))
	posted, _, _ = sent.Result()
	assert.False(t, posted, "the copy is the other's Trace")
}

// go-sdk posts the notice that a request was cancelled on that request's context.
func TestTraceLeavesOutTheCancelledNotice(t *testing.T) {
	var status int
	rt := traceRoundTripper{testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Body: http.NoBody}, nil
	})}
	ctx, trace := WithTrace(t.Context())
	post := func(message string, answer int) {
		t.Helper()
		status = answer
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/mcp", strings.NewReader(message))
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	post(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`, http.StatusOK)
	post(`{"jsonrpc":"2.0","method":"notifications/cancelled"}`, http.StatusUnauthorized)

	_, got, _ := trace.Result()
	assert.Equal(t, http.StatusOK, got)
}

// A request whose context is over does not leave.
func TestTraceKeepsAnAnswerWhereTheNextRequestNeverLeft(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ctx, trace := WithTrace(ctx)
	trace.record(&http.Response{StatusCode: http.StatusUnauthorized}, nil, false)
	cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/mcp", strings.NewReader(`{"method":"tools/call"}`))
	require.NoError(t, err)
	_, err = traceRoundTripper{http.DefaultTransport}.RoundTrip(req) //nolint:bodyclose // there is no answer
	require.ErrorIs(t, err, context.Canceled)

	posted, status, _ := trace.Result()
	assert.False(t, failure.Sent(posted, status, true))
}

// The server may have run the call on the first request, and the second says nothing of that.
func TestTraceKeepsThatAnEarlierRequestMayHaveRunTheCall(t *testing.T) {
	for name, first := range map[string]func(*Trace){
		"no answer":  func(trace *Trace) { trace.record(nil, io.ErrUnexpectedEOF, false) },
		"a question": func(trace *Trace) { trace.record(&http.Response{StatusCode: http.StatusOK}, nil, false) },
	} {
		t.Run(name, func(t *testing.T) {
			_, trace := WithTrace(t.Context())
			first(trace)
			refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
			trace.record(nil, refused, false)

			posted, status, err := trace.Result()
			require.ErrorIs(t, err, refused)
			assert.True(t, failure.Sent(posted, status, true))
		})
	}
}
