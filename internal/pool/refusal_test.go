package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// statefulServer is a real server that gets a session, and with it the
// standalone stream, which stream answers.
func statefulServer(t *testing.T, stream http.HandlerFunc) string {
	t.Helper()
	srv := newTestHTTPMCPServer(nil)
	upstream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	return newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			stream(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(body, &msg) == nil && msg.Method == "server/discover" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"no"}}`, msg.ID)
			return
		}
		upstream.ServeHTTP(w, r)
	})).URL
}

// The stream is refused when it is first opened, or when it is opened again.
func TestRefusedStandaloneStreamQuotesOnlyTheOrigin(t *testing.T) {
	other := newTestHTTPServer(t, &recorder{})
	for name, client := range map[string]*http.Client{"go-sdk refuses": nil, "the pool refuses": followingClient()} {
		for _, first := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/at first=%v", name, first), func(t *testing.T) {
				var gets atomic.Int32
				rawURL := statefulServer(t, func(w http.ResponseWriter, r *http.Request) {
					if gets.Add(1) == 1 && !first {
						stream(http.StatusOK, "text/event-stream")(w)
						_, _ = io.WriteString(w, "id: 1\nretry: 200\ndata:\n\n")
						return
					}
					// http.Client keeps a user name in the address it quotes, and
					// a query keeps its quote marks.
					http.Redirect(w, r, strings.Replace(other.URL, "//", "//someone:pw@", 1)+`/path?a="&code=hidden`,
						http.StatusTemporaryRedirect)
				})
				var logs syncBuffer
				opts := tokenOptions()
				opts.HTTPClient = client
				opts.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
				texts := []string{}

				u, err := newTestPool(t, opts).Acquire(t.Context(), "", "", bearerSpec(rawURL))
				if err == nil {
					require.Eventually(t, func() bool { return !u.Healthy() }, 20*time.Second, 10*time.Millisecond)
					_, err = u.CallTool(t.Context(), "ping_tool", nil)
					texts = append(texts, u.lastError())
				}
				require.Error(t, err)
				require.Eventually(t, func() bool { return strings.Contains(logs.String()+err.Error(), "redirect") },
					5*time.Second, 10*time.Millisecond)
				for _, text := range append(texts, err.Error(), logs.String()) {
					assert.NotContains(t, text, "hidden")
					assert.NotContains(t, text, "/path")
					assert.NotContains(t, text, "someone")
				}
			})
		}
	}
}

func TestCappedStreamIsLogged(t *testing.T) {
	rawURL := statefulServer(t, func(w http.ResponseWriter, r *http.Request) {
		stream(http.StatusOK, "text/event-stream")(w)
		forever(w, r, "data: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n")
	})
	var logs syncBuffer
	p := newTestPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	_, err := p.Acquire(t.Context(), "", "", limitSpec(rawURL))
	require.NoError(t, err)
	want := fmt.Sprintf(`msg="closed a stream that passed the response limit" func=pool.limitedRoundTripper.RoundTrip server=srv limit=%d`, testLimit)
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), want) },
		10*time.Second, 10*time.Millisecond)
}

// The silent stream stands in for one that is closed for good, so it must not
// end while the connection lives, and must end with it.
func TestSilentStreamEndsOnlyWithItsConnection(t *testing.T) {
	for _, how := range []string{"context", "close"} {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://mcp.example.com", nil)
		require.NoError(t, err)
		resp := silentStream(req)
		t.Cleanup(func() { assert.NoError(t, resp.Body.Close()) })
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.ReadAll(resp.Body)
		}()
		select {
		case <-done:
			t.Fatalf("%s: the stream ended by itself", how)
		case <-time.After(50 * time.Millisecond):
		}
		if how == "context" {
			cancel()
		} else {
			require.NoError(t, resp.Body.Close())
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: the stream did not end", how)
		}
	}
}

// A caller that gives up after the answer passed the limit is told that it gave
// up.
func TestCallersCancelAfterTheLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "c", Version: "1"}, nil)
	client.AddSendingMiddleware(func(mcp.MethodHandler) mcp.MethodHandler {
		return func(inner context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
			inner.Value(sizeWatchKey{}).(*sizeWatch).exceeded.Store(true)
			cancel()
			return nil, context.Canceled
		}
	})
	explainErrors(client, limitSpec("https://mcp.example.com"), &httpStatusObserver{}, false)
	transport, _ := mcp.NewInMemoryTransports()

	_, err := client.Connect(ctx, transport, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrResponseTooLarge)
}
