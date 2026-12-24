package daemon

import (
	"errors"
	"net"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
)

// windowsRereadEvery is how long a read of a local connection waits on Windows before it is started again.
const windowsRereadEvery = 2 * time.Second

// errAborted is Windows' ERROR_OPERATION_ABORTED. A read can get it for a wait that was given up before that read.
const errAborted = syscall.Errno(995)

// localConn is one end of a local connection. Windows can leave a read of it waiting for ever after the other side
// ended the connection. A read that starts after the end always sees it, so there a waiting read is started again.
func localConn(conn net.Conn) net.Conn {
	if runtime.GOOS != "windows" {
		return conn
	}
	return &rereadConn{Conn: conn, every: windowsRereadEvery}
}

type localListener struct{ net.Listener }

func (l localListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return localConn(conn), nil
}

// rereadConn starts a waiting read again after every. A read deadline set by its user holds as on any connection.
type rereadConn struct {
	net.Conn
	every time.Duration

	mu       sync.Mutex
	deadline time.Time
}

func (c *rereadConn) Read(p []byte) (int, error) {
	for {
		if err := c.waitFromNow(); err != nil {
			return 0, err
		}
		n, err := c.Conn.Read(p)
		gaveUp := errors.Is(err, os.ErrDeadlineExceeded) && !c.deadlinePassed()
		if !gaveUp && !errors.Is(err, errAborted) {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (c *rereadConn) waitFromNow() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.limitWait()
}

// limitWait ends a waiting read after every, or at the user's deadline if that is sooner. c.mu is held.
func (c *rereadConn) limitWait() error {
	until := time.Now().Add(c.every)
	if !c.deadline.IsZero() && c.deadline.Before(until) {
		until = c.deadline
	}
	return c.Conn.SetReadDeadline(until)
}

func (c *rereadConn) deadlinePassed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.deadline.IsZero() && !time.Now().Before(c.deadline)
}

func (c *rereadConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	return c.limitWait()
}

func (c *rereadConn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.SetWriteDeadline(t))
}

// CloseWrite tells the other side that nothing more is written.
func (c *rereadConn) CloseWrite() error {
	if cw, ok := c.Conn.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return nil
}
