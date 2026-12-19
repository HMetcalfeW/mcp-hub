package daemon

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

type stubTimeoutErr struct{ timeout bool }

func (e stubTimeoutErr) Error() string   { return "stub net error" }
func (e stubTimeoutErr) Timeout() bool   { return e.timeout }
func (e stubTimeoutErr) Temporary() bool { return false }

func TestEarlyDisconnectWatcherUnit(t *testing.T) {
	t.Parallel()

	t.Run("preserves buffered reader bytes and live socket bytes without double close", func(t *testing.T) {
		t.Parallel()
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})
		counted := &closeCountConn{Conn: c1}

		go func() {
			_, _ = c2.Write([]byte("part1|"))
			time.Sleep(20 * time.Millisecond)
			_, _ = c2.Write([]byte("part2|"))
			time.Sleep(50 * time.Millisecond)
			_, _ = c2.Write([]byte("part3"))
			_ = c2.Close()
		}()

		br := bufio.NewReader(counted)
		_, err := br.Peek(len("part1|"))
		require.NoError(t, err)

		var canceled atomic.Bool
		w := startEarlyDisconnectWatcher(counted, br, func() { canceled.Store(true) })
		// Wait long enough for "part2|" to be prefetched by watcher goroutine before handoff.
		time.Sleep(35 * time.Millisecond)

		transport, closedEarly := w.StopAndBuildTransport()
		assert.False(t, closedEarly)
		assert.False(t, canceled.Load())
		require.NotNil(t, transport)
		// Second Stop is idempotent.
		assert.False(t, w.Stop())

		all, err := io.ReadAll(transport.Reader)
		require.NoError(t, err)
		assert.Equal(t, "part1|part2|part3", string(all))

		require.NoError(t, transport.Reader.Close())
		require.NoError(t, transport.Writer.Close())
		assert.Equal(t, 1, counted.closeCount())
	})

	t.Run("early client EOF cancels acquireCtx immediately and returns closedEarly true", func(t *testing.T) {
		t.Parallel()
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		w := startEarlyDisconnectWatcher(c1, bufio.NewReader(c1), cancel)
		require.NoError(t, c2.Close())

		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("expected acquireCtx to cancel promptly on early EOF")
		}

		transport, closedEarly := w.StopAndBuildTransport()
		assert.True(t, closedEarly)
		assert.Nil(t, transport)
	})

	t.Run("prefetch cap of 64 KiB preserves all bytes without canceling acquireCtx", func(t *testing.T) {
		t.Parallel()
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})

		payload := bytes.Repeat([]byte("A"), maxEarlyPrefetchBytes+16*1024)
		go func() {
			_, _ = c2.Write(payload)
			_ = c2.Close()
		}()

		var canceled atomic.Bool
		w := startEarlyDisconnectWatcher(c1, nil, func() { canceled.Store(true) })
		// Wait for watcher to hit the 64 KiB cap and exit cleanly.
		select {
		case <-w.done:
		case <-time.After(2 * time.Second):
			t.Fatal("watcher did not exit upon reaching 64 KiB prefetch cap")
		}

		transport, closedEarly := w.StopAndBuildTransport()
		assert.False(t, closedEarly)
		assert.False(t, canceled.Load())
		require.NotNil(t, transport)

		got, err := io.ReadAll(transport.Reader)
		require.NoError(t, err)
		assert.Equal(t, payload, got)
	})

	t.Run("nil watcher, nil conn, and timeout helper edge cases", func(t *testing.T) {
		t.Parallel()
		var nilWatcher *earlyDisconnectWatcher
		assert.False(t, nilWatcher.Stop())
		tr, closedEarly := nilWatcher.StopAndBuildTransport()
		assert.Nil(t, tr)
		assert.False(t, closedEarly)

		w := startEarlyDisconnectWatcher(nil, nil, nil)
		assert.False(t, w.Stop())

		assert.True(t, isEarlyReadTimeout(os.ErrDeadlineExceeded))
		assert.True(t, isEarlyReadTimeout(stubTimeoutErr{timeout: true}))
		assert.False(t, isEarlyReadTimeout(stubTimeoutErr{timeout: false}))
		assert.False(t, isEarlyReadTimeout(errors.New("other")))
	})
}

func TestF7EarlyDisconnectCancelsSlowUpstreamStartup(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	pidFile := filepath.Join(runtimeDir, "slow.pid")

	cfg := config.Default()
	cfg.Servers["slow"] = mockUpstreamConfig(
		config.ScopeSession, "rich",
		"--pid-file", pidFile,
		"--start-delay-ms", "5000",
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Complete HTTP 101 Upgrade; daemon now enters acquireSessionUpstreams (5s startup hang).
	mcpConn, err := DialMCP(ctx, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Version:    "1.0.0",
	})
	require.NoError(t, err)

	// Wait until the slow upstream process has actually spawned and written its PID,
	// then close the client socket early.
	var pid int
	require.Eventually(t, func() bool {
		pidRaw, readErr := os.ReadFile(pidFile)
		if readErr != nil {
			return false
		}
		parsed, parseErr := strconv.Atoi(strings.TrimSpace(string(pidRaw)))
		if parseErr != nil || parsed <= 0 {
			return false
		}
		pid = parsed
		return true
	}, 5*time.Second, 10*time.Millisecond, "timed out waiting for valid PID in %s", pidFile)

	closeAt := time.Now()
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, mcpConn.Close())

	// Upstream subprocess MUST be terminated promptly (well under the 5s start delay).
	waitForProcessGone(t, pid)
	assert.Less(t, time.Since(closeAt), 2*time.Second, "early disconnect must cancel slow upstream promptly")
}

func TestF7PipelinedInitializePreservedAcrossSlowUpstreamStart(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["slow"] = mockUpstreamConfig(
		config.ScopeSession, "rich",
		"--tag", "f7-pipelined",
		"--start-delay-ms", "250",
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(8*time.Second)))

	initReq := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"f7-pipe","version":"1.0"}}}` + "\n"
	rawReq := "GET /v1/mcp HTTP/1.1\r\n" +
		"Host: unix\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: " + UpgradeProtocol + "\r\n\r\n" +
		initReq

	_, err = conn.Write([]byte(rawReq))
	require.NoError(t, err)

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)

	// Also pipeline notifications/initialized + tools/call WHILE the slow upstream is still starting.
	initializedNotif := `{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}` + "\n"
	callReq := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"slow__valid_tool","arguments":{}}}` + "\n"
	_, err = conn.Write([]byte(initializedNotif + callReq))
	require.NoError(t, err)

	initLine, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Contains(t, initLine, `"id":1`)
	assert.Contains(t, initLine, `"mcp-hub"`)

	callLine, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Contains(t, callLine, `"id":2`)
	assert.Contains(t, callLine, `"f7-pipelined"`)
}

type scriptedRead struct {
	data []byte
	err  error
}

type scriptedReadConn struct {
	net.Conn
	reads []scriptedRead
	idx   int
}

func (c *scriptedReadConn) Read(p []byte) (int, error) {
	if c.idx >= len(c.reads) {
		return 0, io.EOF
	}
	step := c.reads[c.idx]
	c.idx++
	n := copy(p, step.data)
	return n, step.err
}

func (c *scriptedReadConn) SetReadDeadline(time.Time) error { return nil }
func (c *scriptedReadConn) Close() error                    { return nil }

func TestEarlyDisconnectWatcherHalfCloseAndErrors(t *testing.T) {
	t.Parallel()

	errReset := errors.New("connection reset by peer")

	tests := []struct {
		name            string
		buffered        string
		reads           []scriptedRead
		wantClosedEarly bool
		wantCanceled    bool
		wantPayload     string
	}{
		{
			name:            "EOF after conn prefetched bytes hands off cleanly",
			reads:           []scriptedRead{{data: []byte("init\ncall\n")}, {err: io.EOF}},
			wantClosedEarly: false,
			wantCanceled:    false,
			wantPayload:     "init\ncall\n",
		},
		{
			name:            "EOF in same Read as prefetched bytes hands off cleanly",
			reads:           []scriptedRead{{data: []byte("init\n"), err: io.EOF}},
			wantClosedEarly: false,
			wantCanceled:    false,
			wantPayload:     "init\n",
		},
		{
			name:            "EOF after bufio.Reader prefetched bytes hands off cleanly",
			buffered:        "buffered-init\n",
			reads:           []scriptedRead{{err: io.EOF}},
			wantClosedEarly: false,
			wantCanceled:    false,
			wantPayload:     "buffered-init\n",
		},
		{
			name:            "zero-byte EOF cancels acquireCtx immediately",
			reads:           []scriptedRead{{err: io.EOF}},
			wantClosedEarly: true,
			wantCanceled:    true,
		},
		{
			name:            "non-EOF read error after prefetched bytes cancels acquireCtx",
			reads:           []scriptedRead{{data: []byte("partial\n")}, {err: errReset}},
			wantClosedEarly: true,
			wantCanceled:    true,
		},
		{
			name:            "non-EOF read error in same Read as prefetched bytes cancels acquireCtx",
			reads:           []scriptedRead{{data: []byte("partial\n"), err: errReset}},
			wantClosedEarly: true,
			wantCanceled:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			conn := &scriptedReadConn{reads: tc.reads}
			var br *bufio.Reader
			if tc.buffered != "" {
				br = bufio.NewReader(strings.NewReader(tc.buffered))
				_, err := br.Peek(len(tc.buffered))
				require.NoError(t, err)
			}

			var canceled atomic.Bool
			w := startEarlyDisconnectWatcher(conn, br, func() { canceled.Store(true) })

			select {
			case <-w.done:
			case <-time.After(2 * time.Second):
				t.Fatal("watcher goroutine did not exit")
			}

			transport, closedEarly := w.StopAndBuildTransport()
			assert.Equal(t, tc.wantClosedEarly, closedEarly)
			assert.Equal(t, tc.wantCanceled, canceled.Load())

			if tc.wantClosedEarly {
				assert.Nil(t, transport)
				return
			}
			require.NotNil(t, transport)
			got, err := io.ReadAll(transport.Reader)
			require.NoError(t, err)
			assert.Equal(t, tc.wantPayload, string(got))
		})
	}
}

func TestS11PipelinedHalfCloseAcrossSlowUpstreamStart(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["slow"] = mockUpstreamConfig(
		config.ScopeSession, "rich",
		"--tag", "s11-halfclose",
		"--start-delay-ms", "250",
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	rawConn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawConn.Close() })
	require.NoError(t, rawConn.SetDeadline(time.Now().Add(8*time.Second)))

	unixConn, ok := rawConn.(*net.UnixConn)
	require.True(t, ok)

	initReq := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"s11-pipe","version":"1.0"}}}` + "\n"
	initializedNotif := `{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}` + "\n"
	callReq := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"slow__valid_tool","arguments":{}}}` + "\n"

	rawReq := "GET /v1/mcp HTTP/1.1\r\n" +
		"Host: unix\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: " + UpgradeProtocol + "\r\n\r\n" +
		initReq + initializedNotif + callReq

	_, err = unixConn.Write([]byte(rawReq))
	require.NoError(t, err)
	// Half-close write side immediately while the slow upstream is still starting (EOF with prefetched bytes > 0).
	require.NoError(t, unixConn.CloseWrite())

	br := bufio.NewReader(unixConn)
	resp, err := http.ReadResponse(br, nil)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)

	initLine, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Contains(t, initLine, `"id":1`)
	assert.Contains(t, initLine, `"mcp-hub"`)

	callLine, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Contains(t, callLine, `"id":2`)
	assert.Contains(t, callLine, `"s11-halfclose"`)
}

type writeErrConn struct {
	net.Conn
	writeErr error
	closed   atomic.Int32
}

func (c *writeErrConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(p), nil
}

func (c *writeErrConn) Close() error {
	c.closed.Add(1)
	return nil
}

func TestHalfCloseTransportGate(t *testing.T) {
	t.Parallel()

	t.Run("releases EOF only after pending JSON-RPC responses are written, ignoring server notifications", func(t *testing.T) {
		t.Parallel()

		reqPayload := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n" +
			`{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}` + "\n" +
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{}}` + "\n"
		conn := &writeErrConn{}
		tr := buildHalfCloseTransport([]byte(reqPayload), conn, countPendingJSONRPCRequests([]byte(reqPayload)))

		// Drain prefetched bytes first.
		prefetched := make([]byte, len(reqPayload))
		_, err := io.ReadFull(tr.Reader, prefetched)
		require.NoError(t, err)
		assert.Equal(t, reqPayload, string(prefetched))

		// Subsequent Read blocks until 2 JSON-RPC responses are written.
		eofCh := make(chan error, 1)
		go func() {
			var b [1]byte
			_, rErr := tr.Reader.Read(b[:])
			eofCh <- rErr
		}()

		// Server notification must NOT release EOF.
		_, err = tr.Writer.Write([]byte(`{"jsonrpc":"2.0","method":"notifications/progress","params":{}}` + "\n"))
		require.NoError(t, err)
		// First response (split across two writes) must NOT release EOF yet.
		_, err = tr.Writer.Write([]byte(`{"jsonrpc":"2.0","id":1,`))
		require.NoError(t, err)
		_, err = tr.Writer.Write([]byte(`"result":{}}` + "\n"))
		require.NoError(t, err)

		select {
		case gotErr := <-eofCh:
			t.Fatalf("reader returned early (%v) before second response was written", gotErr)
		case <-time.After(30 * time.Millisecond):
		}

		// Second response (error response) releases EOF immediately.
		_, err = tr.Writer.Write([]byte(`{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"boom"}}` + "\n"))
		require.NoError(t, err)

		select {
		case gotErr := <-eofCh:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("reader did not unblock after all pending responses were written")
		}

		require.NoError(t, tr.Reader.Close())
		require.NoError(t, tr.Writer.Close())
		assert.Equal(t, int32(1), conn.closed.Load())
	})

	t.Run("write error and close immediately release blocked reader", func(t *testing.T) {
		t.Parallel()

		connErr := &writeErrConn{writeErr: errors.New("broken pipe")}
		tr1 := buildHalfCloseTransport(nil, connErr, 1)
		eof1 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr1.Reader.Read(b[:])
			eof1 <- err
		}()
		_, err := tr1.Writer.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}` + "\n"))
		require.Error(t, err)
		require.ErrorIs(t, <-eof1, io.EOF)

		connClose := &writeErrConn{}
		tr2 := buildHalfCloseTransport(nil, connClose, 1)
		eof2 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr2.Reader.Read(b[:])
			eof2 <- err
		}()
		require.NoError(t, tr2.Reader.Close())
		require.ErrorIs(t, <-eof2, io.EOF)
		assert.Zero(t, connClose.closed.Load())
		require.NoError(t, tr2.Writer.Close())
		assert.Equal(t, int32(1), connClose.closed.Load())
	})

	t.Run("frame counting handles batches, notifications, null IDs, and invalid JSON", func(t *testing.T) {
		t.Parallel()

		batchReq := `[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":null,"method":"b"},{"jsonrpc":"2.0","method":"n"}]`
		assert.Equal(t, 1, countPendingJSONRPCRequests([]byte(batchReq)))
		assert.Equal(t, 0, countPendingJSONRPCRequests([]byte("not-json")))

		batchResp := `[{"jsonrpc":"2.0","id":1,"result":{}},{"jsonrpc":"2.0","method":"notifications/log"},{"jsonrpc":"2.0","id":2,"error":{"code":-1}}]`
		assert.Equal(t, 2, countJSONRPCResponses([]byte(batchResp)))
		assert.Equal(t, 0, countJSONRPCResponses([]byte("not-json")))
	})

	t.Run("oversized single-write response counts itself and clears drop for subsequent responses", func(t *testing.T) {
		t.Parallel()

		oversizedLine := append(bytes.Repeat([]byte("A"), maxHalfCloseLineBytes+32), '\n')

		// (1) Single-write >4 MiB line + newline releases pending=1 gate immediately.
		tr1 := buildHalfCloseTransportWithTimeout(nil, &writeErrConn{}, 1, 2*time.Second)
		eof1 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr1.Reader.Read(b[:])
			eof1 <- err
		}()
		_, err := tr1.Writer.Write(oversizedLine)
		require.NoError(t, err)
		select {
		case gotErr := <-eof1:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("oversized single-write response did not release pending=1 gate")
		}

		// (2) Single-write >4 MiB line + newline clears drop so a subsequent valid response releases pending=2 gate.
		tr2 := buildHalfCloseTransportWithTimeout(nil, &writeErrConn{}, 2, 2*time.Second)
		eof2 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr2.Reader.Read(b[:])
			eof2 <- err
		}()
		_, err = tr2.Writer.Write(oversizedLine)
		require.NoError(t, err)
		select {
		case gotErr := <-eof2:
			t.Fatalf("gate released early (%v) after only 1 of 2 responses", gotErr)
		case <-time.After(30 * time.Millisecond):
		}
		_, err = tr2.Writer.Write([]byte(`{"jsonrpc":"2.0","id":2,"result":{}}` + "\n"))
		require.NoError(t, err)
		select {
		case gotErr := <-eof2:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("subsequent valid response after oversized single-write line was swallowed")
		}

		// (3) Single write containing both >4 MiB line AND following valid response counts both.
		tr3 := buildHalfCloseTransportWithTimeout(nil, &writeErrConn{}, 2, 2*time.Second)
		eof3 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr3.Reader.Read(b[:])
			eof3 <- err
		}()
		combined := append(append([]byte(nil), oversizedLine...), []byte(`{"jsonrpc":"2.0","id":2,"result":{}}`+"\n")...)
		_, err = tr3.Writer.Write(combined)
		require.NoError(t, err)
		select {
		case gotErr := <-eof3:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("combined oversized + valid response write did not release pending=2 gate")
		}
	})

	t.Run("oversized split-write response releases gate and clears drop for subsequent response", func(t *testing.T) {
		t.Parallel()

		// pending=1: split write >4 MiB chunk followed by tail\n releases gate directly.
		tr1 := buildHalfCloseTransportWithTimeout(nil, &writeErrConn{}, 1, 2*time.Second)
		eof1 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr1.Reader.Read(b[:])
			eof1 <- err
		}()
		_, err := tr1.Writer.Write(bytes.Repeat([]byte("B"), maxHalfCloseLineBytes+16))
		require.NoError(t, err)
		_, err = tr1.Writer.Write([]byte("tail\n"))
		require.NoError(t, err)
		select {
		case gotErr := <-eof1:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("oversized split-write response did not release pending=1 gate")
		}

		// pending=2: split write >4 MiB + tail\n counts as 1, next valid response counts as 2.
		tr2 := buildHalfCloseTransportWithTimeout(nil, &writeErrConn{}, 2, 2*time.Second)
		eof2 := make(chan error, 1)
		go func() {
			var b [1]byte
			_, err := tr2.Reader.Read(b[:])
			eof2 <- err
		}()
		_, err = tr2.Writer.Write(bytes.Repeat([]byte("C"), maxHalfCloseLineBytes+16))
		require.NoError(t, err)
		_, err = tr2.Writer.Write([]byte("tail\n"))
		require.NoError(t, err)
		_, err = tr2.Writer.Write([]byte(`{"jsonrpc":"2.0","id":2,"result":{}}` + "\n"))
		require.NoError(t, err)
		select {
		case gotErr := <-eof2:
			require.ErrorIs(t, gotErr, io.EOF)
		case <-time.After(time.Second):
			t.Fatal("split oversized + subsequent valid response did not release pending=2 gate")
		}
	})

	t.Run("bounded drain timeout releases gate when a pipelined request produces no response", func(t *testing.T) {
		t.Parallel()

		const drainTimeout = 40 * time.Millisecond
		tr := buildHalfCloseTransportWithTimeout([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`+"\n"), &writeErrConn{}, 1, drainTimeout)

		buf := make([]byte, 128)
		n, err := tr.Reader.Read(buf)
		require.NoError(t, err)
		require.Positive(t, n)

		start := time.Now()
		_, err = tr.Reader.Read(buf)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, io.EOF)
		assert.GreaterOrEqual(t, elapsed, drainTimeout/2)
		assert.Less(t, elapsed, time.Second)
	})
}
