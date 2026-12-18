package daemon

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	maxEarlyPrefetchBytes = 64 << 10 // 64 KiB cap on pipelined pre-handshake bytes
	earlyReadChunkBytes   = 4 << 10
)

var aLongTimeAgo = time.Unix(1, 0)

// earlyDisconnectWatcher observes a hijacked client connection while passthrough
// upstreams are starting. If the client disconnects early, it cancels acquireCtx
// immediately; otherwise it hands off every prefetched byte into an mcp.IOTransport
// after a strict happens-before barrier on done.
type earlyDisconnectWatcher struct {
	conn          net.Conn
	cancelAcquire context.CancelFunc

	stopping atomic.Bool
	stopOnce sync.Once
	done     chan struct{}

	// Written exclusively by the watcher goroutine before closing done;
	// read only after <-done in Stop / StopAndBuildTransport.
	prefetched  []byte
	closedEarly bool
	readErr     error
}

func startEarlyDisconnectWatcher(
	conn net.Conn,
	br *bufio.Reader,
	cancelAcquire context.CancelFunc,
) *earlyDisconnectWatcher {
	prefetched := drainBufferedReader(br)
	w := &earlyDisconnectWatcher{
		conn:          conn,
		cancelAcquire: cancelAcquire,
		done:          make(chan struct{}),
		prefetched:    prefetched,
	}
	if conn == nil || len(prefetched) >= maxEarlyPrefetchBytes {
		close(w.done)
		return w
	}

	go w.watch()
	return w
}

func drainBufferedReader(br *bufio.Reader) []byte {
	if br == nil {
		return nil
	}
	n := br.Buffered()
	if n <= 0 {
		return nil
	}
	buf := make([]byte, n)
	readN, _ := io.ReadFull(br, buf)
	return buf[:readN]
}

func (w *earlyDisconnectWatcher) watch() {
	defer close(w.done)

	var buf [earlyReadChunkBytes]byte
	for !w.stopping.Load() && len(w.prefetched) < maxEarlyPrefetchBytes {
		readCap := min(len(buf), maxEarlyPrefetchBytes-len(w.prefetched))
		n, err := w.conn.Read(buf[:readCap])
		if n > 0 {
			w.prefetched = append(w.prefetched, buf[:n]...)
		}
		if err == nil {
			continue
		}
		if w.stopping.Load() {
			return
		}
		if isEarlyReadTimeout(err) {
			continue
		}
		w.closedEarly = true
		w.readErr = err
		if w.cancelAcquire != nil {
			w.cancelAcquire()
		}
		return
	}
}

// Stop interrupts the watcher goroutine via an immediate read deadline, waits for
// it to exit (establishing happens-before on prefetched/closedEarly), clears the
// read deadline, and reports whether the client closed the connection early.
func (w *earlyDisconnectWatcher) Stop() bool {
	if w == nil {
		return false
	}
	w.stopOnce.Do(func() {
		w.stopping.Store(true)
		if w.conn != nil {
			_ = w.conn.SetReadDeadline(aLongTimeAgo)
		}
		<-w.done
		if w.conn != nil {
			_ = w.conn.SetReadDeadline(time.Time{})
		}
	})
	return w.closedEarly
}

// StopAndBuildTransport stops the watcher and returns an mcp.IOTransport that
// replays all prefetched bytes ahead of conn. If the client disconnected before
// handoff, it returns (nil, true).
func (w *earlyDisconnectWatcher) StopAndBuildTransport() (*mcp.IOTransport, bool) {
	if w == nil {
		return nil, false
	}
	if w.Stop() {
		return nil, true
	}
	// Wrap Reader in io.NopCloser so IOTransport.Close only closes conn once via Writer.
	return &mcp.IOTransport{
		Reader: io.NopCloser(replayReader(w.prefetched, w.conn)),
		Writer: w.conn,
	}, false
}

func replayReader(prefetched []byte, conn net.Conn) io.Reader {
	if len(prefetched) == 0 {
		return conn
	}
	return io.MultiReader(bytes.NewReader(prefetched), conn)
}

func isEarlyReadTimeout(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
