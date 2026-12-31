package core

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

func TestLinkKeep(t *testing.T) {
	hubtest.CheckLeaks(t)

	tool := func(name string) hubtest.Tool { return hubtest.Tool{Definition: &mcp.Tool{Name: name}} }

	tests := []struct {
		name          string
		prepare       func(t *testing.T, s *hubtest.Server, l *Conn, up *pool.Upstream)
		wantMoved     bool
		wantTools     []string
		wantFirstLogs int
		wantSameEntry bool
	}{
		{
			name:          "first keep with nil upstream and nil read",
			prepare:       func(*testing.T, *hubtest.Server, *Conn, *pool.Upstream) {},
			wantMoved:     true,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
		},
		{
			name: "same upstream with nil read",
			prepare: func(_ *testing.T, _ *hubtest.Server, l *Conn, up *pool.Upstream) {
				l.mu.Lock()
				l.up = up
				l.read = nil
				l.mu.Unlock()
			},
			wantMoved:     true,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
		},
		{
			name: "same upstream and same list version skips reclassify",
			prepare: func(t *testing.T, _ *hubtest.Server, l *Conn, up *pool.Upstream) {
				t.Helper()
				require.True(t, l.keep(up))
			},
			wantMoved:     false,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
			wantSameEntry: true,
		},
		{
			name: "same upstream with newer list version updates tools",
			prepare: func(t *testing.T, s *hubtest.Server, l *Conn, up *pool.Upstream) {
				t.Helper()
				require.True(t, l.keep(up))
				s.SetTools(tool("get"), tool("add"))
				_, err := up.RefreshTools(t.Context())
				require.NoError(t, err)
			},
			wantMoved:     true,
			wantTools:     []string{"get", "add"},
			wantFirstLogs: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				logMu     sync.Mutex
				firstLogs int
			)
			logFn := func(level slog.Level, msg string, _ ...any) {
				if level == slog.LevelInfo && msg == "server listed" {
					logMu.Lock()
					firstLogs++
					logMu.Unlock()
				}
			}

			s := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{tool("get")}})
			set := Server{
				Spec:      pool.UpstreamSpec{Name: "fake", Transport: pool.TransportHTTP, URL: s.URL()},
				Transport: s.Transport(), Tools: 100, DefinitionBytes: 1 << 20,
			}
			l := NewConn(set, ConnOptions{Log: logFn, Gens: new(atomic.Uint64)})
			l.Pool = pool.New(pool.Options{ClientInfo: &mcp.Implementation{Name: "test", Version: "1"}, ToolsOnly: true})
			t.Cleanup(func() { assert.NoError(t, l.Close(context.Background())) })
			l.Use(set)

			up, err := l.Pool.Acquire(t.Context(), "", "", l.spec)
			require.NoError(t, err)

			tc.prepare(t, s, l, up)

			l.mu.Lock()
			prevGen := l.tools.gen
			prevEntry := l.tools.entries["get"]
			l.mu.Unlock()

			moved := l.keep(up)
			assert.Equal(t, tc.wantMoved, moved)

			l.mu.Lock()
			gotUp := l.up
			gotRead := l.read
			gotGen := l.tools.gen
			gotEntries := l.tools.entries
			l.mu.Unlock()

			assert.Same(t, up, gotUp)
			require.NotNil(t, gotRead)
			assert.Same(t, up.Lists(), gotRead)
			assert.Len(t, gotEntries, len(tc.wantTools))
			for _, name := range tc.wantTools {
				assert.Contains(t, gotEntries, name)
			}
			if tc.wantMoved {
				assert.Greater(t, gotGen, prevGen)
			} else {
				assert.Equal(t, prevGen, gotGen)
			}
			if tc.wantSameEntry {
				assert.Same(t, prevEntry, gotEntries["get"])
			}

			logMu.Lock()
			gotFirstLogs := firstLogs
			logMu.Unlock()
			assert.Equal(t, tc.wantFirstLogs, gotFirstLogs)
		})
	}
}

func TestWhatCannotBeDecidedOnIsSifted(t *testing.T) {
	good := &mcp.Tool{Name: "a"}
	usable, tooBig, unusable := sift([]*mcp.Tool{
		good, nil, {}, {Name: "a"},
		{Name: "b", InputSchema: make(chan int)},
		{Name: "c", Description: strings.Repeat("x", 200)},
	}, 100)
	assert.Equal(t, []*mcp.Tool{good}, usable)
	assert.Equal(t, []string{"c"}, tooBig)
	assert.Equal(t, 4, unusable)
}

// A dial that the caller gave up says nothing of the server.
func TestCancelledDialDoesNotMarkTheServerGone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:1")
	require.Error(t, err)
	wire := &tokenTransport{}
	wire.record(1, nil, err)
	assert.Empty(t, wire.unreached())
	wire.record(2, nil, &net.OpError{Op: "dial", Err: io.ErrClosedPipe})
	assert.Equal(t, "unreachable", wire.unreached())
}

// The connection knows causes by the words of failure.CauseOf, so a word changed
// there alone would pass for a cause it does not know.
func TestTheConnectionKnowsEveryCause(t *testing.T) {
	_, unknown := describe("", 0)
	dns, badCert, dial := &net.DNSError{}, &tls.CertificateVerificationError{Err: io.EOF}, &net.OpError{Op: "dial", Err: io.EOF}
	for name, tc := range map[string]struct {
		err    error
		status int
	}{
		"dns":         {dns, 0},
		"tls":         {badCert, 0},
		"unreachable": {dial, 0},
		"timeout":     {context.DeadlineExceeded, 0},
		"http":        {io.EOF, http.StatusBadGateway},
		"protocol":    {io.EOF, http.StatusOK},
		"too large":   {failure.ErrTooLarge, 0},
		"sign-in":     {auth.ErrAuthRequired, 0},
		"forbidden":   {auth.ErrForbidden, 0},
	} {
		cause, _ := failure.CauseOf(tc.err, nil, tc.status)
		_, reason := describe(cause, tc.status)
		assert.NotEqual(t, unknown, reason, name)
	}
	for _, err := range []error{dns, badCert, dial} {
		cause, _ := failure.CauseOf(err, nil, 0)
		assert.Equal(t, cause, goneBy(err))
	}
}
