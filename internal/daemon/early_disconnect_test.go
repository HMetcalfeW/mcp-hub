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

	// Wait until the slow upstream process has actually spawned, then close the client socket early.
	waitForFile(t, pidFile)
	pidRaw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw)))
	require.NoError(t, err)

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
