package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
	maxEarlyPrefetchBytes        = 64 << 10 // 64 KiB cap on pipelined pre-handshake bytes
	earlyReadChunkBytes          = 4 << 10
	maxHalfCloseLineBytes        = 4 << 20
	defaultHalfCloseDrainTimeout = 30 * time.Second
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
	prefetched      []byte
	sawHalfCloseEOF bool
	closedEarly     bool
	readErr         error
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
		// A half-closed client (CloseWrite) that already pipelined bytes still expects
		// responses on the write half; stop watching and hand off all prefetched bytes.
		if errors.Is(err, io.EOF) && len(w.prefetched) > 0 {
			w.sawHalfCloseEOF = true
			return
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
	if w.sawHalfCloseEOF {
		if pending := countPendingJSONRPCRequests(w.prefetched); pending > 0 {
			return buildHalfCloseTransport(w.prefetched, w.conn, pending), false
		}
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

// halfCloseGate delays delivering io.EOF to go-sdk's jsonrpc2 read loop after a
// half-closed (CloseWrite) client pipelines requests during slow startup. Without
// this gate, jsonrpc2 marks the connection shutting down on EOF and drops replies
// for the prefetched requests before their handlers can write responses.
type halfCloseGate struct {
	mu           sync.Mutex
	remaining    int
	drainTimeout time.Duration
	done         chan struct{}
	once         sync.Once
}

func newHalfCloseGate(pending int, drainTimeout time.Duration) *halfCloseGate {
	if drainTimeout <= 0 {
		drainTimeout = defaultHalfCloseDrainTimeout
	}
	return &halfCloseGate{
		remaining:    pending,
		drainTimeout: drainTimeout,
		done:         make(chan struct{}),
	}
}

func (g *halfCloseGate) release() {
	g.once.Do(func() {
		close(g.done)
	})
}

func (g *halfCloseGate) wait() {
	select {
	case <-g.done:
		return
	default:
	}
	timer := time.NewTimer(g.drainTimeout)
	defer timer.Stop()
	select {
	case <-g.done:
	case <-timer.C:
		g.release()
	}
}

func (g *halfCloseGate) recordResponses(count int) {
	if count <= 0 {
		return
	}
	g.mu.Lock()
	g.remaining -= count
	done := g.remaining <= 0
	g.mu.Unlock()
	if done {
		g.release()
	}
}

type halfCloseReader struct {
	buf  *bytes.Reader
	gate *halfCloseGate
}

func (r *halfCloseReader) Read(p []byte) (int, error) {
	if r.buf.Len() > 0 {
		return r.buf.Read(p)
	}
	r.gate.wait()
	return 0, io.EOF
}

func (r *halfCloseReader) Close() error {
	r.gate.release()
	return nil
}

type halfCloseWriter struct {
	conn net.Conn
	gate *halfCloseGate

	mu      sync.Mutex
	lineBuf []byte
	drop    bool
}

func (w *halfCloseWriter) Write(p []byte) (int, error) {
	n, err := w.conn.Write(p)
	if err != nil {
		w.gate.release()
		return n, err
	}
	if written := p[:n]; len(written) > 0 {
		w.observeWritten(written)
	}
	return n, nil
}

func (w *halfCloseWriter) Close() error {
	w.gate.release()
	return w.conn.Close()
}

func (w *halfCloseWriter) observeWritten(data []byte) {
	w.mu.Lock()
	if len(w.lineBuf) == 0 && !w.drop && len(data) <= maxHalfCloseLineBytes && bytes.HasSuffix(data, []byte("\n")) {
		w.mu.Unlock()
		w.gate.recordResponses(countJSONRPCResponses(data))
		return
	}

	var completed int
	for len(data) > 0 {
		nl := bytes.IndexByte(data, '\n')
		if nl < 0 {
			w.appendLineFragmentLocked(data)
			break
		}
		if w.drop {
			// Count each completed oversized response line so the gate releases cleanly.
			w.drop = false
			w.lineBuf = w.lineBuf[:0]
			completed++
		} else {
			w.appendLineFragmentLocked(data[:nl])
			if w.drop {
				w.drop = false
				completed++
			} else {
				completed += countJSONRPCResponses(w.lineBuf)
			}
			w.lineBuf = w.lineBuf[:0]
		}
		data = data[nl+1:]
	}
	w.mu.Unlock()
	w.gate.recordResponses(completed)
}

func (w *halfCloseWriter) appendLineFragmentLocked(chunk []byte) {
	if w.drop {
		return
	}
	if len(w.lineBuf)+len(chunk) > maxHalfCloseLineBytes {
		w.lineBuf = w.lineBuf[:0]
		w.drop = true
		return
	}
	w.lineBuf = append(w.lineBuf, chunk...)
}

func buildHalfCloseTransport(prefetched []byte, conn net.Conn, pending int) *mcp.IOTransport {
	return buildHalfCloseTransportWithTimeout(prefetched, conn, pending, defaultHalfCloseDrainTimeout)
}

func buildHalfCloseTransportWithTimeout(
	prefetched []byte,
	conn net.Conn,
	pending int,
	drainTimeout time.Duration,
) *mcp.IOTransport {
	gate := newHalfCloseGate(pending, drainTimeout)
	return &mcp.IOTransport{
		Reader: &halfCloseReader{buf: bytes.NewReader(prefetched), gate: gate},
		Writer: &halfCloseWriter{conn: conn, gate: gate},
	}
}

type jsonRPCEnvelope struct {
	Method string          `json:"method"`
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  json.RawMessage `json:"error"`
}

func countPendingJSONRPCRequests(data []byte) int {
	count := 0
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return count
		}
		count += countRequestCallsInFrame(raw)
	}
}

func countRequestCallsInFrame(raw json.RawMessage) int {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0
	}
	if trimmed[0] == '[' {
		var batch []json.RawMessage
		if err := json.Unmarshal(trimmed, &batch); err != nil {
			return 0
		}
		total := 0
		for _, item := range batch {
			total += countRequestCallsInFrame(item)
		}
		return total
	}
	var env jsonRPCEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return 0
	}
	id := bytes.TrimSpace(env.ID)
	if env.Method != "" && len(id) > 0 && !bytes.Equal(id, []byte("null")) {
		return 1
	}
	return 0
}

func countJSONRPCResponses(data []byte) int {
	count := 0
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return count
		}
		count += countResponsesInFrame(raw)
	}
}

func countResponsesInFrame(raw json.RawMessage) int {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0
	}
	if trimmed[0] == '[' {
		var batch []json.RawMessage
		if err := json.Unmarshal(trimmed, &batch); err != nil {
			return 0
		}
		total := 0
		for _, item := range batch {
			total += countResponsesInFrame(item)
		}
		return total
	}
	var env jsonRPCEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return 0
	}
	if env.Method == "" && (len(env.Result) > 0 || len(env.Error) > 0) {
		return 1
	}
	return 0
}
