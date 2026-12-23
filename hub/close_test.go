package hub_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func TestSecondCloseWaitsForTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"},
			Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				<-release
				return &mcp.CallToolResult{}, nil
			}}}})
		h := newHub(t, hub.Options{Policy: allow}, fake(server))
		done := make(chan error, 2)
		go func() {
			_, err := h.Call(context.Background(), hub.CallRequest{ID: "fake__change"})
			done <- err
		}()
		synctest.Wait()
		go func() { done <- h.Close(context.Background()) }()
		synctest.Wait()

		ended, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, h.Close(ended), context.Canceled, "the first Close is not done")
		second := make(chan error, 1)
		go func() { second <- h.Close(context.Background()) }()
		synctest.Wait()
		assert.Empty(t, second)

		close(release)
		require.NoError(t, <-second)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
	})
}

func TestCloseNamesAProgressThatDoesNotReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"},
			Handler: func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				err := req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{ProgressToken: req.Params.GetProgressToken(), Progress: 1})
				return &mcp.CallToolResult{}, err
			}}}})
		h, err := hub.New(hub.Options{Name: "test", Version: "1", Policy: allow})
		require.NoError(t, err)
		require.NoError(t, h.SetServers([]hub.Server{fake(server)}))
		block := make(chan struct{})
		defer close(block)
		entered := make(chan struct{})
		go func() {
			_, _ = h.Call(context.Background(), hub.CallRequest{ID: "fake__change",
				Progress: func(*mcp.ProgressNotificationParams) { close(entered); <-block }})
		}()
		<-entered

		ended, cancel := context.WithCancel(t.Context())
		cancel()
		err = h.Close(ended)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "progress")
		assert.Equal(t, err, h.Close(context.Background()), "a later Close says the same")
	})
}

func TestNamesThatWouldShareIDsAreRefused(t *testing.T) {
	h := newHub(t, hub.Options{})
	err := h.SetServers([]hub.Server{{Name: "a_", URL: "https://a.example/mcp"}})
	require.ErrorIs(t, err, hub.ErrInvalidServer)
}

// A logger may ask the hub a question while a failed connect is being logged.
func TestLoggerMayAskForTheStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			h    *hub.Hub
			mu   sync.Mutex
			seen []string
		)
		h = newHub(t, hub.Options{Log: func(_ hub.Level, msg string, _ ...any) {
			h.Status()
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, msg)
		}}, hub.Server{Name: "down", URL: "http://127.0.0.1:1", Transport: refuses{}})
		// The second failure is logged with the first already in the status.
		for range 2 {
			_, err := h.Search(t.Context(), hub.SearchRequest{})
			require.NoError(t, err)
			time.Sleep(time.Minute) // fake time, past the pause before a retry
		}
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		assert.Contains(t, strings.Join(seen, "\n"), "waiting before the next try")
	})
}
