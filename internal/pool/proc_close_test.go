package pool

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// closeErrTransport fails Close with err. mcp.CommandTransport returns
// os.ErrProcessDone when the child is gone by the time it is signalled.
type closeErrTransport struct {
	mcp.Transport
	err error
}

func (t closeErrTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	return closeErrConn{conn, t.err}, err
}

type closeErrConn struct {
	mcp.Connection
	err error
}

func (c closeErrConn) Close() error {
	_ = c.Connection.Close()
	return c.err
}

func closeWithError(t *testing.T, closeErr error, stderr *stderrCollector, logger *slog.Logger) error {
	t.Helper()
	ctx := t.Context()
	clientSide, serverSide := mcp.NewInMemoryTransports()
	_, err := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil).Connect(ctx, serverSide, nil)
	require.NoError(t, err)
	session, err := mcp.NewClient(&mcp.Implementation{Name: "c", Version: "1"}, nil).
		Connect(ctx, closeErrTransport{clientSide, closeErr}, nil)
	require.NoError(t, err)
	return closeSessionAndGroup(session, 0, defaultTerminateDuration, logger, stderr, func() {})
}

func TestCloseSessionAndGroupErrors(t *testing.T) {
	t.Parallel()

	t.Run("child gone and stderr closed", func(t *testing.T) {
		t.Parallel()
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		stderr := newStderrCollector("alpha", logger, nil)
		_, err := stderr.ReadFrom(strings.NewReader(""))
		require.NoError(t, err)

		require.NoError(t, closeWithError(t, os.ErrProcessDone, stderr, logger))
		assert.Empty(t, logs.String())
	})

	t.Run("child gone and stderr still open", func(t *testing.T) {
		t.Parallel()
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))

		require.NoError(t, closeWithError(t, os.ErrProcessDone, newStderrCollector("alpha", logger, nil), logger))
		assert.Contains(t, logs.String(), "may still run")
		assert.Contains(t, logs.String(), "server=alpha")
	})

	// The warning must not cost a second terminate wait.
	t.Run("stderr still open adds only a short wait", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			logger := slog.New(slog.DiscardHandler)
			stderr := newStderrCollector("alpha", logger, nil)
			start := time.Now()
			require.NoError(t, closeWithError(t, os.ErrProcessDone, stderr, logger))
			assert.Equal(t, sigkillWaitDuration, time.Since(start))
		})
	})

	t.Run("any other error is returned", func(t *testing.T) {
		t.Parallel()
		failure := errors.New("close failed")
		err := closeWithError(t, failure, nil, slog.New(slog.DiscardHandler))
		assert.ErrorIs(t, err, failure)
	})
}
