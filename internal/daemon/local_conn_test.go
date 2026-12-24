package daemon

import (
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lateEnd is a connection whose end is only seen by a read that starts after it.
type lateEnd struct {
	net.Conn
	ended atomic.Bool
	reads atomic.Int32
	late  string // comes in the moment the wait is given up
	fail  error  // what the read that starts first after a given-up wait gets
}

func (c *lateEnd) Read(p []byte) (int, error) {
	if c.reads.Add(1) == 2 && c.fail != nil {
		return 0, c.fail
	}
	if c.ended.Load() {
		return 0, io.EOF
	}
	n, err := c.Conn.Read(p)
	if n == 0 && c.late != "" {
		n = copy(p, c.late)
	}
	return n, err
}

type readResult struct {
	text  string
	err   error
	after time.Duration
}

func (r readResult) check(t *testing.T, text string, err error, after time.Duration) {
	t.Helper()
	assert.Equal(t, text, r.text)
	require.ErrorIs(t, r.err, err)
	assert.Equal(t, after, r.after)
}

// startRead reads once in the background and says what came, and after how long.
func startRead(conn net.Conn) <-chan readResult {
	done := make(chan readResult, 1)
	start := time.Now()
	go func() {
		buf := make([]byte, 16)
		n, err := conn.Read(buf)
		done <- readResult{string(buf[:n]), err, time.Since(start)}
	}()
	synctest.Wait()
	return done
}

func newRereadPair(t *testing.T) (conn *rereadConn, inner *lateEnd, other net.Conn) {
	t.Helper()
	ours, other := net.Pipe()
	inner = &lateEnd{Conn: ours}
	conn = &rereadConn{Conn: inner, every: 2 * time.Second}
	t.Cleanup(func() { _ = conn.Close(); _ = other.Close() })
	return conn, inner, other
}

func TestALocalReadSeesAnEndTheWaitingReadWasNotToldOf(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, inner, _ := newRereadPair(t)
		read := startRead(conn)
		time.Sleep(5 * time.Second)
		inner.ended.Store(true)
		(<-read).check(t, "", io.EOF, 6*time.Second)
	})
}

func TestALocalReadTakesWhatComes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, _, other := newRereadPair(t)
		read := startRead(conn)
		time.Sleep(5 * time.Second)
		_, err := other.Write([]byte("hello"))
		require.NoError(t, err)
		(<-read).check(t, "hello", nil, 5*time.Second)
	})
}

func TestALocalReadKeepsWhatCameAsTheWaitWasGivenUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, inner, _ := newRereadPair(t)
		inner.late = "hello"
		(<-startRead(conn)).check(t, "hello", nil, 2*time.Second)
	})
}

func TestALocalReadGoesOnAfterAnAbortNobodyAskedFor(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, inner, other := newRereadPair(t)
		inner.fail = &net.OpError{Op: "read", Net: "unix", Err: os.NewSyscallError("wsarecv", errAborted)}
		read := startRead(conn)
		time.Sleep(3 * time.Second)
		_, err := other.Write([]byte("hello"))
		require.NoError(t, err)
		(<-read).check(t, "hello", nil, 3*time.Second)
	})
}

func TestALocalReadStopsAtItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, inner, _ := newRereadPair(t)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		(<-startRead(conn)).check(t, "", os.ErrDeadlineExceeded, 5*time.Second)
		assert.EqualValues(t, 3, inner.reads.Load())
	})
}

func TestALocalReadStopsAtADeadlineSetWhileItWaits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, _, _ := newRereadPair(t)
		read := startRead(conn)
		time.Sleep(time.Second)
		require.NoError(t, conn.SetReadDeadline(aLongTimeAgo))
		(<-read).check(t, "", os.ErrDeadlineExceeded, time.Second)
	})
}

func TestALocalReadGoesOnWhenItsDeadlineIsTakenAway(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, inner, _ := newRereadPair(t)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		read := startRead(conn)
		require.NoError(t, conn.SetReadDeadline(time.Time{}))
		inner.ended.Store(true)
		(<-read).check(t, "", io.EOF, 2*time.Second)
	})
}

func TestALocalReadStopsWhenTheConnectionIsClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, _, _ := newRereadPair(t)
		read := startRead(conn)
		require.NoError(t, conn.Close())
		assert.ErrorIs(t, (<-read).err, io.ErrClosedPipe)
	})
}

func TestALocalReadHasOneDeadlineForReadsAndWrites(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn, _, _ := newRereadPair(t)
		require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second)))
		_, err := conn.Write([]byte("nobody reads this"))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		assert.ErrorIs(t, (<-startRead(conn)).err, os.ErrDeadlineExceeded)
	})
}
