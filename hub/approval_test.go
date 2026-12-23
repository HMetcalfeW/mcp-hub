package hub

import (
	"context"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

func TestExpiredApprovalIsRefused(t *testing.T) {
	hubtest.CheckLeaks(t)
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
	h, err := New(Options{Name: "test", Version: "1"})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, h.Close(context.Background())) })
	now := time.Now()
	h.confirm = guard.NewConfirmer(guard.ConfirmerOptions{TTL: approvalTTL, Now: func() time.Time { return now }})
	require.NoError(t, h.SetServers([]Server{{Name: "fake", URL: server.URL(), Transport: server.Transport()}}))

	_, err = h.Call(t.Context(), CallRequest{ID: "fake__change"})
	var ask *ApprovalError
	require.ErrorAs(t, err, &ask)
	now = now.Add(approvalTTL + time.Second)
	_, err = h.Call(t.Context(), CallRequest{ID: "fake__change", Approval: ask.State})
	require.ErrorAs(t, err, &ask)
	assert.Contains(t, ask.Reason, "request expired")
}
