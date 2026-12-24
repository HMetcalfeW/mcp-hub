package hub_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
)

// announcer is an HTTP server whose every read of the list can be watched.
type announcer struct {
	mcp   *mcp.Server
	url   string
	lists atomic.Int32
	// read, when set, runs after a list was made and before it is answered.
	read atomic.Pointer[func(context.Context)]
}

func (a *announcer) add(name string) {
	a.mcp.AddTool(&mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
}

func newAnnouncer(t *testing.T) *announcer {
	t.Helper()
	a := &announcer{mcp: mcp.NewServer(&mcp.Implementation{Name: "announcer", Version: "1"}, nil)}
	a.add("a")
	a.mcp.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/list" {
				a.lists.Add(1)
				if read := a.read.Load(); read != nil {
					(*read)(ctx)
				}
			}
			return res, err
		}
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return a.mcp }, nil))
	t.Cleanup(func() {
		for ss := range a.mcp.Sessions() {
			_ = ss.Close()
		}
		ts.Close()
	})
	a.url = ts.URL
	return a
}

func TestAServerThatAnnouncesAfterEveryReadIsReadOncePerSecond(t *testing.T) {
	a := newAnnouncer(t)
	h := newHub(t, hub.Options{Changed: func(string) {}}, hub.Server{Name: "fake", URL: a.url})
	noisy := func(context.Context) { a.add("a") } // the same tool: only the notice is news
	a.read.Store(&noisy)
	listOne(t, h, "fake")

	time.Sleep(3 * time.Second)
	got := a.lists.Load()
	assert.GreaterOrEqual(t, got, int32(2), "the notices are followed")
	assert.LessOrEqual(t, got, int32(6), "one read a second, and the first ones")

	// The last notice of the burst is not lost.
	a.read.Store(nil)
	a.add("last")
	require.Eventually(t, func() bool { return h.Status()[0].Tools == 2 }, 5*time.Second, 20*time.Millisecond)
}

func TestANoticeDuringAReadIsReadAfterIt(t *testing.T) {
	a := newAnnouncer(t)
	h := newHub(t, hub.Options{Changed: func(string) {}}, hub.Server{Name: "fake", URL: a.url})
	require.Len(t, listOne(t, h, "fake").Tools, 1)

	held, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	hold := func(ctx context.Context) {
		if once.CompareAndSwap(false, true) {
			close(held)
			select {
			case <-release:
			case <-ctx.Done():
			case <-time.After(10 * time.Second):
			}
		}
	}
	a.read.Store(&hold)
	a.add("b")
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the announced list was not read")
	}
	a.add("c")                          // the held answer does not have it
	time.Sleep(1500 * time.Millisecond) // the notice is passed on while the read runs
	close(release)
	require.Eventually(t, func() bool { return h.Status()[0].Tools == 3 }, 5*time.Second, 20*time.Millisecond)
}
