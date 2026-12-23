package pool

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

const testToken = "s3cret-token"

func tokenOptions() Options {
	return Options{
		ConnectTimeout: 5 * time.Second,
		EnvLookup:      func(string) (string, bool) { return testToken, true },
		OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
			return &staticOAuthHandler{token: testToken}
		},
	}
}

func bearerSpec(rawURL string) UpstreamSpec {
	return UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: rawURL, Auth: AuthBearer, AuthEnv: "TOK"}
}

// recorder is a server that must receive nothing.
type recorder struct {
	mu   sync.Mutex
	seen []string
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.seen = append(r.seen, req.Method+" "+req.URL.Path+" "+req.Header.Get("Authorization"))
	r.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

func (r *recorder) requests() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

// followingClient follows every redirect, which turns off go-sdk's own refusal.
func followingClient() *http.Client {
	return &http.Client{CheckRedirect: func(_ *http.Request, via []*http.Request) error {
		if len(via) > 8 {
			return errors.New("too many redirects")
		}
		return nil
	}}
}

func TestTokenNeverFollowsARedirect(t *testing.T) {
	var origin, otherURLString string
	otherURL := &url.URL{}
	targets := map[string]func() string{
		"other port": func() string { return otherURLString + "/x" },
		"other host": func() string { return "http://localhost:" + otherURL.Port() + "/x" },
		"userinfo":   func() string { return "http://" + strings.TrimPrefix(origin, "http://") + "@" + otherURL.Host + "/x" },
		// The foreign server would send the client back to the origin.
		"chain that returns": func() string { return otherURLString + "/back" },
	}
	clients := map[string]func() *http.Client{"go-sdk policy": func() *http.Client { return nil }, "follows all": followingClient}

	for name, target := range targets {
		for clientName, client := range clients {
			for _, mode := range []string{AuthBearer, AuthOAuth} {
				t.Run(name+"/"+clientName+"/"+mode, func(t *testing.T) {
					foreign := &recorder{}
					other := newTestHTTPServer(t, foreign)
					parsed, err := url.Parse(other.URL)
					require.NoError(t, err)
					*otherURL, otherURLString = *parsed, other.URL
					ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						http.Redirect(w, r, target(), http.StatusTemporaryRedirect)
					}))
					origin = ts.URL
					spec := bearerSpec(ts.URL)
					if mode == AuthOAuth {
						spec.Auth, spec.AuthEnv = AuthOAuth, ""
					}
					opts := tokenOptions()
					opts.HTTPClient = client()

					_, err = newTestPool(t, opts).Acquire(t.Context(), "", "", spec)
					require.Error(t, err)
					assert.NotContains(t, err.Error(), testToken)
					assert.Empty(t, foreign.requests())
				})
			}
		}
	}
}

// roundTripper is comparable, unlike a bare func.
type roundTripper struct {
	do     func(*http.Request) (*http.Response, error)
	closed atomic.Int32
}

func (r *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return r.do(req) }
func (r *roundTripper) CloseIdleConnections()                               { r.closed.Add(1) }

func TestTokenNeverGoesFromHTTPSToHTTP(t *testing.T) {
	foreign := &recorder{}
	plain := newTestHTTPServer(t, foreign)
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/x", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(secure.Close)

	var authorized atomic.Int32
	spec := bearerSpec(secure.URL)
	spec.RoundTripper = &roundTripper{do: func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Authorization") == "Bearer "+testToken {
			authorized.Add(1)
		}
		return secure.Client().Transport.RoundTrip(req)
	}}
	opts := tokenOptions()
	opts.HTTPClient = followingClient()

	_, err := newTestPool(t, opts).Acquire(t.Context(), "", "", spec)
	require.ErrorContains(t, err, "leaves the server's origin")
	assert.Positive(t, authorized.Load(), "the server's own transport carried the token to it")
	assert.Empty(t, foreign.requests())
}

// A legacy SSE server names the address that messages are posted to.
func TestLegacySSEEndpointOnAnotherOrigin(t *testing.T) {
	for _, mode := range []string{AuthBearer, AuthOAuth} {
		t.Run(mode, func(t *testing.T) {
			foreign := &recorder{}
			other := newTestHTTPServer(t, foreign)
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(w, "event: endpoint\ndata: %s/messages\n\n", other.URL)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}))
			spec := bearerSpec(ts.URL)
			if mode == AuthOAuth {
				spec.Auth, spec.AuthEnv = AuthOAuth, ""
			}
			opts := tokenOptions()
			opts.ConnectTimeout = time.Second

			_, err := newTestPool(t, opts).Acquire(t.Context(), "", "", spec)
			require.Error(t, err)
			assert.Empty(t, foreign.requests())
		})
	}
}

func TestServerRoundTripper(t *testing.T) {
	srv := newTestHTTPMCPServer(nil)
	ts := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	var used atomic.Int32
	rt := &roundTripper{do: func(req *http.Request) (*http.Response, error) {
		used.Add(1)
		return http.DefaultTransport.RoundTrip(req)
	}}
	spec := UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL, RoundTripper: rt}
	p := newTestPool(t, Options{})

	first, err := p.Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)
	assert.Positive(t, used.Load())

	again, err := p.Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)
	assert.Same(t, first, again)

	spec.RoundTripper = &roundTripper{do: rt.do}
	replaced, err := p.Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)
	assert.NotSame(t, first, replaced, "another transport is another connection")

	require.NoError(t, p.Close(t.Context()))
	assert.Zero(t, rt.closed.Load(), "the transport is the caller's")
}

type funcRoundTripper func(*http.Request) (*http.Response, error)

func (f funcRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type wrappedRoundTripper struct{ http.RoundTripper }

func TestRoundTripperMustBeComparable(t *testing.T) {
	fn := funcRoundTripper(http.DefaultTransport.RoundTrip)
	for _, rt := range []http.RoundTripper{fn, wrappedRoundTripper{fn}} {
		spec := UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: "https://example.com", RoundTripper: rt}
		require.ErrorIs(t, spec.Validate(), ErrInvalidSpec)
		other := spec
		assert.False(t, spec.Equal(other), "and comparing them does not panic")
	}
}

// limitServer is a real server that answers the methods named by hand.
func limitServer(t *testing.T, methods string, answer func(w http.ResponseWriter, r *http.Request, id string)) string {
	t.Helper()
	srv := newTestHTTPMCPServer(nil)
	upstream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	return newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(body, &msg) == nil && msg.Method != "" && slices.Contains(strings.Fields(methods), msg.Method) {
			answer(w, r, string(msg.ID))
			return
		}
		upstream.ServeHTTP(w, r)
	})).URL
}

func textResult(id string, size int) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"resultType":"complete","content":[{"type":"text","text":"%s"}]}}`,
		id, strings.Repeat("a", size))
}

const testLimit = 64 << 10

func limitSpec(rawURL string) UpstreamSpec {
	return UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: rawURL, ResponseBytes: testLimit}
}

// forever writes chunk until the client goes away.
func forever(w http.ResponseWriter, r *http.Request, chunk string) {
	for r.Context().Err() == nil {
		if _, err := io.WriteString(w, chunk); err != nil {
			return
		}
		w.(http.Flusher).Flush()
	}
}

func stream(status int, contentType string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(status)
	}
}

func TestResponseLimit(t *testing.T) {
	sse := stream(http.StatusOK, "text/event-stream")
	answers := map[string]func(w http.ResponseWriter, r *http.Request, id string){
		"json": func(w http.ResponseWriter, _ *http.Request, id string) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, textResult(id, testLimit))
		},
		"json that never ends": func(w http.ResponseWriter, r *http.Request, _ string) {
			stream(http.StatusOK, "application/json")(w)
			forever(w, r, strings.Repeat(" ", 4096))
		},
		"gzip that expands": func(w http.ResponseWriter, r *http.Request, id string) {
			assert.Contains(t, r.Header.Get("Accept-Encoding"), "gzip")
			var small bytes.Buffer
			gz := gzip.NewWriter(&small)
			_, _ = io.WriteString(gz, textResult(id, 4<<20))
			_ = gz.Close()
			assert.Less(t, small.Len(), testLimit, "only the expanded body is over the limit")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(small.Bytes())
		},
		"event": func(w http.ResponseWriter, _ *http.Request, id string) {
			sse(w)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", textResult(id, testLimit))
		},
		"event with no end of line": func(w http.ResponseWriter, r *http.Request, _ string) {
			sse(w)
			_, _ = io.WriteString(w, "data: ")
			forever(w, r, strings.Repeat("a", 4096))
		},
		"event of endless lines": func(w http.ResponseWriter, r *http.Request, _ string) {
			sse(w)
			forever(w, r, strings.Repeat("data: a\r\n: comment\n", 100))
		},
		// An event id lets go-sdk resume the stream and be sent the same again.
		"resumable event": func(w http.ResponseWriter, r *http.Request, _ string) {
			sse(w)
			_, _ = io.WriteString(w, "id: 1\ndata:\n\ndata: ")
			forever(w, r, strings.Repeat("a", 4096))
		},
		// An error answer is read whole, whatever type it claims.
		"error status claiming events": func(w http.ResponseWriter, r *http.Request, _ string) {
			stream(http.StatusBadRequest, "text/event-stream")(w)
			forever(w, r, strings.Repeat("\n", 4096))
		},
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			var calls, resumed atomic.Int32
			rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, r *http.Request, id string) {
				calls.Add(1)
				answer(w, r, id)
			})
			rt := &roundTripper{do: func(req *http.Request) (*http.Response, error) {
				if req.Header.Get("Last-Event-ID") != "" {
					resumed.Add(1)
				}
				return http.DefaultTransport.RoundTrip(req)
			}}
			spec := limitSpec(rawURL)
			spec.RoundTripper = rt
			u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", spec)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			_, err = u.CallTool(ctx, "ping_tool", nil)
			require.ErrorIs(t, err, ErrResponseTooLarge)
			require.NotErrorIs(t, err, context.Canceled)
			require.NoError(t, ctx.Err())
			assert.EqualValues(t, 1, calls.Load())
			assert.Zero(t, resumed.Load())
		})
	}
}

// The limit is per event: a stream may be far longer.
func TestResponseLimitAllowsALongStreamOfSmallEvents(t *testing.T) {
	for name, end := range map[string]string{"lf": "\n", "crlf": "\r\n"} {
		t.Run(name, func(t *testing.T) {
			rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) {
				w.Header().Set("Content-Type", "text/event-stream")
				for range 100 {
					_, _ = io.WriteString(w, ": "+strings.Repeat("a", 4096)+end+end)
				}
				_, _ = io.WriteString(w, "data: "+textResult(id, testLimit/2)+end+end)
			})
			u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", limitSpec(rawURL))
			require.NoError(t, err)
			res, err := u.CallTool(t.Context(), "ping_tool", nil)
			require.NoError(t, err)
			assert.Len(t, res.Content[0].(*mcp.TextContent).Text, testLimit/2)
		})
	}
}

// go-sdk caps an event at 16 MiB unless told otherwise.
func TestResponseLimitAboveTheSDKEventLimit(t *testing.T) {
	const size = 17 << 20
	rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: %s\n\n", textResult(id, size))
	})
	spec := limitSpec(rawURL)
	spec.ResponseBytes = 20 << 20
	u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)
	res, err := u.CallTool(t.Context(), "ping_tool", nil)
	require.NoError(t, err)
	assert.Len(t, res.Content[0].(*mcp.TextContent).Text, size)
}

func TestResponseLimitOffByDefault(t *testing.T) {
	rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, textResult(id, 9<<20))
	})
	u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "",
		UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: rawURL})
	require.NoError(t, err)
	_, err = u.CallTool(t.Context(), "ping_tool", nil)
	require.NoError(t, err)
}

func TestResponseLimitWhileConnecting(t *testing.T) {
	for _, method := range []string{"server/discover initialize", "tools/list"} {
		for name, contentType := range map[string]string{"json": "application/json", "events": "text/event-stream"} {
			t.Run(method+"/"+name, func(t *testing.T) {
				var hits atomic.Int32
				rawURL := limitServer(t, method, func(w http.ResponseWriter, r *http.Request, _ string) {
					hits.Add(1)
					stream(http.StatusOK, contentType)(w)
					forever(w, r, strings.Repeat("a", 4096))
				})
				_, err := newTestPool(t, Options{ConnectTimeout: 10 * time.Second}).Acquire(t.Context(), "", "", limitSpec(rawURL))
				assert.Positive(t, hits.Load())
				require.ErrorIs(t, err, ErrResponseTooLarge)
			})
		}
	}
}

func TestResponseLimitOnLegacySSE(t *testing.T) {
	for name, contentType := range map[string]string{"events": "text/event-stream", "another type": "text/plain"} {
		for _, at := range []string{"endpoint", "tools/call"} {
			t.Run(name+"/"+at, func(t *testing.T) {
				replies := make(chan string, 10)
				ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost {
						if r.URL.Path != "/messages" {
							w.WriteHeader(http.StatusMethodNotAllowed)
							return
						}
						var msg struct {
							ID     json.RawMessage `json:"id"`
							Method string          `json:"method"`
						}
						_ = json.NewDecoder(r.Body).Decode(&msg)
						w.WriteHeader(http.StatusAccepted)
						result := ""
						switch msg.Method {
						case "initialize":
							result = `{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"s","version":"1"}}`
						case "tools/list":
							result = `{"tools":[{"name":"ping_tool","inputSchema":{"type":"object"}}]}`
						case "tools/call":
							result = `{"content":[{"type":"text","text":"` + strings.Repeat("a", testLimit) + `"}]}`
						default:
							return
						}
						replies <- fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":%s}`, msg.ID, result)
						return
					}
					w.Header().Set("Content-Type", contentType)
					if at == "endpoint" {
						_, _ = io.WriteString(w, "event: endpoint\ndata: /messages")
						forever(w, r, strings.Repeat("a", 4096))
						return
					}
					// Far more than the limit in small events first.
					_, _ = io.WriteString(w, "event: endpoint\ndata: /messages\n\n"+
						strings.Repeat(": "+strings.Repeat("a", 4096)+"\n\n", 40))
					w.(http.Flusher).Flush()
					for {
						select {
						case reply := <-replies:
							_, _ = fmt.Fprintf(w, "data: %s\n\n", reply)
							w.(http.Flusher).Flush()
						case <-r.Context().Done():
							return
						}
					}
				}))

				u, err := newTestPool(t, Options{ConnectTimeout: 10 * time.Second}).Acquire(t.Context(), "", "", limitSpec(ts.URL))
				if at == "endpoint" {
					require.ErrorIs(t, err, ErrResponseTooLarge)
					return
				}
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				_, err = u.CallTool(ctx, "ping_tool", nil)
				require.ErrorIs(t, err, ErrResponseTooLarge)
				require.NoError(t, ctx.Err())
			})
		}
	}
}

func TestNeutralHints(t *testing.T) {
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	sseOnly := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))

	tests := []struct {
		name, url, auth string
		handler         mcpauth.OAuthHandler
		daemon, neutral string
	}{
		{"no auth", ts.URL, AuthNone, nil, "config.toml", `server "srv" needs a token`},
		{"sign-in, the server refuses", ts.URL, AuthOAuth, &hintHandler{authorize: daemonStyle}, "run `hub login srv`", `sign in to server "srv"`},
		{"sign-in, no token source", ts.URL, AuthOAuth, &hintHandler{source: daemonStyle}, "run `hub login srv`", `sign in to server "srv"`},
		{"sign-in, the token fails", ts.URL, AuthOAuth, &hintHandler{token: daemonStyle}, "run `hub login srv`", `sign in to server "srv"`},
		{"sign-in, the daemon's handler", ts.URL, AuthOAuth,
			auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{Server: "srv"}), "run `hub login srv`", `sign in to server "srv"`},
		{"sign-in over legacy SSE, the server refuses", sseOnly.URL, AuthOAuth, &hintHandler{}, "run `hub login srv`", `sign in to server "srv"`},
		{"sign-in over legacy SSE, no token", sseOnly.URL, AuthOAuth, &hintHandler{after: true}, "run `hub login srv`", `sign in to server "srv"`},
	}
	for _, tc := range tests {
		for _, neutral := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/neutral=%v", tc.name, neutral), func(t *testing.T) {
				spec := UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: tc.url, Auth: tc.auth}
				opts := tokenOptions()
				opts.NeutralHints = neutral
				if tc.handler != nil {
					opts.OAuthHandlerFactory = func(UpstreamSpec) mcpauth.OAuthHandler { return tc.handler }
					if h, ok := tc.handler.(*hintHandler); ok {
						h.calls.Store(0)
					}
				}
				_, err := newTestPool(t, opts).Acquire(t.Context(), "", "", spec)
				require.ErrorIs(t, err, auth.ErrAuthRequired)
				if !neutral {
					assert.Contains(t, err.Error(), tc.daemon)
					return
				}
				assert.Contains(t, err.Error(), tc.neutral)
				assert.NotContains(t, err.Error(), "hub login")
				assert.NotContains(t, err.Error(), "config.toml")
			})
		}
	}
}

var daemonStyle = auth.NewAuthRequiredError("srv", "", "run `hub login srv`", "refused")

// hintHandler fails where it is told to, the way the daemon's handler does.
type hintHandler struct {
	source, token, authorize error
	// after gives a token to the streamable attempt and none afterwards, so
	// that the SSE round tripper is the one to complain.
	after bool
	calls atomic.Int32
}

func (h *hintHandler) TokenSource(context.Context) (oauth2.TokenSource, error) {
	switch {
	case h.source != nil:
		return nil, h.source
	case h.token != nil:
		return failingTokenSource{h.token}, nil
	case h.after && h.calls.Add(1) > 1:
		return nil, nil
	}
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: testToken}), nil
}

func (h *hintHandler) Authorize(context.Context, *http.Request, *http.Response) error {
	return h.authorize
}

type failingTokenSource struct{ err error }

func (s failingTokenSource) Token() (*oauth2.Token, error) { return nil, s.err }
