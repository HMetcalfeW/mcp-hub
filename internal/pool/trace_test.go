package pool

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTraceKeepsTheLastAnswer(t *testing.T) {
	ctx, trace := WithTrace(t.Context())
	trace.record(&http.Response{StatusCode: http.StatusUnauthorized}, nil)
	trace.record(&http.Response{StatusCode: http.StatusOK}, nil)

	posted, status, err := trace.Result()
	assert.True(t, posted)
	assert.Zero(t, status)
	require.NoError(t, err)

	other, sent := WithTrace(t.Context())
	MarkSent(CopyTrace(other, ctx))
	posted, _, _ = sent.Result()
	assert.False(t, posted, "the copy is the other's Trace")
}
