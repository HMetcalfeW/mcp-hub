package daemon

import (
	"context"
	"errors"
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

// brokenRecorder loses the connection while the response is being written.
type brokenRecorder struct {
	*httptest.ResponseRecorder
	hangUp context.CancelFunc
}

func (r brokenRecorder) Write([]byte) (int, error) {
	r.hangUp()
	return 0, errors.New("broken pipe")
}

func initializeRequest(ctx context.Context, d *Daemon) *http.Request {
	token, _ := d.httpTokenAndHandler()
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+string(token))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	return req
}

func registeredHTTPSessions(d *Daemon) int {
	d.sessionsMu.Lock()
	defer d.sessionsMu.Unlock()
	return len(d.activeHTTPSessions)
}

func TestLoopbackHTTPSessionClosedWhenResponseWriteFails(t *testing.T) {
	t.Parallel()

	_, d, _, _ := startTestDaemonFull(t, Options{RuntimeDir: shortTempDir(t), ListenAddr: "127.0.0.1:0"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec := brokenRecorder{ResponseRecorder: httptest.NewRecorder(), hangUp: cancel}

	d.newLoopbackHTTPHandler().ServeHTTP(rec, initializeRequest(ctx, d))

	require.Error(t, ctx.Err())
	assert.Zero(t, registeredHTTPSessions(d), "a client that was never answered must not keep a session")
}

func TestAnswerWriter(t *testing.T) {
	t.Parallel()

	gone, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		writer   http.ResponseWriter
		answered bool
	}{
		{"connected", context.Background(), httptest.NewRecorder(), true},
		{"disconnected", gone, httptest.NewRecorder(), false},
		{"write fails", context.Background(), brokenRecorder{httptest.NewRecorder(), func() {}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			slot := &httpSessionSlot{}
			_, _ = answerWriter{ResponseWriter: tc.writer, ctx: tc.ctx, slot: slot}.Write([]byte("x"))
			assert.Equal(t, tc.answered, slot.answered.Load())
		})
	}
}

func TestLoopbackHTTPSessionOutlivesInitializeConnection(t *testing.T) {
	t.Parallel()

	_, d, _, _ := startTestDaemonFull(t, Options{RuntimeDir: shortTempDir(t), ListenAddr: "127.0.0.1:0"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := initializeRequest(ctx, d)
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
