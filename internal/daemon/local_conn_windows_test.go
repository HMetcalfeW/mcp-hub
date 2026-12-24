package daemon

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"path/filepath"
	"sync"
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

	conn, err = NewClient(ln.Addr().String()).httpClient.Transport.(*http.Transport).DialContext(t.Context(), "", "")
	require.NoError(t, err)
	assert.IsType(t, &rereadConn{}, conn)
	require.NoError(t, conn.Close())
}

// Reads that are given up all the time still get every byte, in order, and the end, and no write is hurt by them.
func TestReadsStartedAgainLoseNothing(t *testing.T) {
	t.Parallel()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(shortTempDir(t), "n.sock"))
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	for range 10 {
		var ends [2]*rereadConn
		for i, open := range []func() (net.Conn, error){
			func() (net.Conn, error) { return (&net.Dialer{}).DialContext(t.Context(), "unix", ln.Addr().String()) },
			ln.Accept,
		} {
			conn, err := open()
			require.NoError(t, err)
			ends[i] = &rereadConn{Conn: conn, every: time.Millisecond}
		}
		var wg sync.WaitGroup
		for i, from := range ends {
			sent := make([]byte, 100_000)
			for i := range sent {
				sent[i] = byte(rand.Uint32())
			}
			wg.Go(func() {
				for rest := sent; len(rest) > 0; {
					n := min(len(rest), 1+rand.IntN(2000))
					_, err := from.Write(rest[:n])
					if err != nil {
						t.Errorf("a write failed: %v", err)
						break
					}
					rest = rest[n:]
					time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
				}
				assert.NoError(t, from.CloseWrite())
			})
			wg.Go(func() {
				got, err := io.ReadAll(ends[1-i])
				assert.True(t, err == nil && bytes.Equal(sent, got), "sent %d bytes, got %d, error %v", len(sent), len(got), err)
			})
		}
		wg.Wait()
		assert.NoError(t, errors.Join(ends[0].Close(), ends[1].Close()))
	}
}
