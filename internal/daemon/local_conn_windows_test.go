package daemon

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBothEndsOfALocalConnectionStartReadsAgain(t *testing.T) {
	t.Parallel()

	ln, err := listenUnixSocket(t.Context(), filepath.Join(shortTempDir(t), "l.sock"))
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	dialed := make(chan net.Conn, 1)
	go func() {
		conn, _ := DialMCP(t.Context(), DialMCPOptions{SocketPath: ln.Addr().String(), Mode: ModeMeta})
		if conn != nil {
			dialed <- conn.conn
		}
		close(dialed)
	}()
	accepted, err := ln.Accept()
	require.NoError(t, err)
	defer func() { _ = accepted.Close() }()
	assert.IsType(t, &rereadConn{}, accepted)

	_, err = accepted.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + UpgradeProtocol + "\r\n\r\n"))
	require.NoError(t, err)
	conn := <-dialed
	require.IsType(t, &rereadConn{}, conn)
	require.NoError(t, conn.Close())
}

// Reads that are given up all the time still get every byte, in order, and the end.
func TestReadsStartedAgainLoseNothing(t *testing.T) {
	t.Parallel()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(shortTempDir(t), "n.sock"))
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	for range 40 {
		dialed, err := (&net.Dialer{}).DialContext(t.Context(), "unix", ln.Addr().String())
		require.NoError(t, err)
		accepted, err := ln.Accept()
		require.NoError(t, err)

		sent := make([]byte, 100_000)
		for i := range sent {
			sent[i] = byte(rand.Uint32())
		}
		go func() {
			for rest := sent; len(rest) > 0; {
				n := min(len(rest), 1+rand.IntN(2000))
				_, _ = dialed.Write(rest[:n])
				rest = rest[n:]
				time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
			}
			_ = dialed.(closeWriter).CloseWrite()
		}()
		got, err := io.ReadAll(&rereadConn{Conn: accepted, every: time.Millisecond})
		require.NoError(t, err)
		require.True(t, bytes.Equal(sent, got), "sent %d bytes, got %d", len(sent), len(got))
		require.NoError(t, accepted.Close())
		require.NoError(t, dialed.Close())
	}
}
