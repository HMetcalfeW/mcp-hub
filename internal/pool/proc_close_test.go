package pool

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// doneProcessTransport closes the way mcp.CommandTransport does when the child
// is gone by the time it is signalled.
type doneProcessTransport struct{ mcp.Transport }

func (t doneProcessTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	return doneProcessConn{conn}, err
}

type doneProcessConn struct{ mcp.Connection }

func (c doneProcessConn) Close() error {
	_ = c.Connection.Close()
	return os.ErrProcessDone
}

func TestCloseSessionAndGroupAfterChildAlreadyExited(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clientSide, serverSide := mcp.NewInMemoryTransports()
	_, err := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, nil).Connect(ctx, serverSide, nil)
	require.NoError(t, err)
	session, err := mcp.NewClient(&mcp.Implementation{Name: "c", Version: "1"}, nil).
		Connect(ctx, doneProcessTransport{clientSide}, nil)
	require.NoError(t, err)

	assert.NoError(t, closeSessionAndGroup(session, 0, time.Minute, slog.New(slog.DiscardHandler), func() {}))
}
