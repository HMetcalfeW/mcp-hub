package daemon

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hangUpRecorder cancels the request context as soon as the response has been
// flushed, which is what the server sees when a client reads its answer and
// drops the connection before the handler has returned.
type hangUpRecorder struct {
	*httptest.ResponseRecorder
	hangUp context.CancelFunc
}

func (r hangUpRecorder) Flush() {
	r.ResponseRecorder.Flush()
	r.hangUp()
}

func TestLoopbackHTTPSessionOutlivesInitializeConnection(t *testing.T) {
	t.Parallel()

	_, d, _, _ := startTestDaemonFull(t, Options{RuntimeDir: shortTempDir(t), ListenAddr: "127.0.0.1:0"})
	token, _ := d.httpTokenAndHandler()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+string(token))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := hangUpRecorder{ResponseRecorder: httptest.NewRecorder(), hangUp: cancel}

	d.newLoopbackHTTPHandler().ServeHTTP(rec, req)

	require.Error(t, ctx.Err(), "the client must have hung up")
	require.Contains(t, rec.Body.String(), `"serverInfo"`)
	sessionID := rec.Header().Get("Mcp-Session-Id")
	require.NotEmpty(t, sessionID)

	d.sessionsMu.Lock()
	_, registered := d.activeHTTPSessions[sessionID]
	d.sessionsMu.Unlock()
	assert.True(t, registered, "a session whose ID reached the client must stay open")
}
