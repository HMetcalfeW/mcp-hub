package pool

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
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
	require.ErrorContains(t, err, "redirect to "+plain.URL+" refused")
	assert.Positive(t, authorized.Load(), "the server's own transport carried the token to it")
	assert.Empty(t, foreign.requests())
}

// legacySSE is an older server: a GET opens the stream that carries every
// answer, and names the address that messages are posted to.
type legacySSE struct {
	message     string // the address it names
	contentType string // of the stream; empty is text/event-stream
	preamble    func(w http.ResponseWriter, r *http.Request)
	refuse      string // the method whose POST is answered with refuseWith
	refuseWith  int
	text        string // what a tool call answers with

	replies chan string
	mu      sync.Mutex
	posted  []string // the Authorization header of each message
	got     []string // and of each stream
}

func (s *legacySSE) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.record(&s.got, r)
		s.stream(w, r)
		return
	}
	if r.URL.Path != "/messages" {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	s.record(&s.posted, r)
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.NewDecoder(r.Body).Decode(&msg)
	if msg.Method == s.refuse {
		w.WriteHeader(s.refuseWith)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	results := map[string]string{
		"initialize": `{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"s","version":"1"}}`,
		"tools/list": `{"tools":[{"name":"ping_tool","inputSchema":{"type":"object"}}]}`,
		"tools/call": `{"content":[{"type":"text","text":"` + s.text + `"}]}`,
	}
	if result, ok := results[msg.Method]; ok {
		s.replies <- fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":%s}`, msg.ID, result)
	}
}

func (s *legacySSE) record(list *[]string, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	*list = append(*list, r.Header.Get("Authorization"))
}

func (s *legacySSE) stream(w http.ResponseWriter, r *http.Request) {
	contentType := s.contentType
	if contentType == "" {
		contentType = "text/event-stream"
	}
	w.Header().Set("Content-Type", contentType)
	if s.preamble != nil {
		s.preamble(w, r)
	}
	_, _ = fmt.Fprintf(w, "event: endpoint\ndata: %s\n\n", s.message)
	w.(http.Flusher).Flush()
	for {
		select {
		case reply := <-s.replies:
			_, _ = fmt.Fprintf(w, "data: %s\n\n", reply)
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// startLegacySSE serves s, with messages posted where address says, given the
// server's own URL and that of a second one.
func startLegacySSE(t *testing.T, s *legacySSE, address func(own, other *url.URL) string) string {
	t.Helper()
	s.replies = make(chan string, 10)
	first, second := newTestHTTPServer(t, s), newTestHTTPServer(t, s)
	own, err := url.Parse(first.URL)
	require.NoError(t, err)
	other, err := url.Parse(second.URL)
	require.NoError(t, err)
	s.message = address(own, other)
	return first.URL
}

// dialLocalhostAsTheServer has "localhost" reach the test server, which listens
// on 127.0.0.1 alone. Dialled by name, ::1 is tried first, where another process
// may hold the same port and never answer.
func dialLocalhostAsTheServer(opts Options) Options {
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if host, port, err := net.SplitHostPort(address); err == nil && host == "localhost" {
			address = net.JoinHostPort("127.0.0.1", port)
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}
	opts.HTTPClient = &http.Client{Transport: transport}
	return opts
}

// Message addresses that are not the server's origin and reach it all the same.
var foreignAddresses = map[string]func(own, other *url.URL) string{
	"localhost":    func(own, _ *url.URL) string { return "http://localhost:" + own.Port() + "/messages?session=hidden" },
	"another port": func(_, other *url.URL) string { return "http://" + other.Host + "/messages?session=hidden" },
}

func legacyAuthSpec(rawURL, mode string) UpstreamSpec {
	spec := bearerSpec(rawURL)
	if mode == AuthOAuth {
		spec.Auth, spec.AuthEnv = AuthOAuth, ""
	}
	return spec
}

func TestLegacySSEMessageAddressOnAnotherOrigin(t *testing.T) {
	for name, address := range foreignAddresses {
		for _, mode := range []string{AuthBearer, AuthOAuth} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				srv := &legacySSE{text: "pong"}
				rawURL := startLegacySSE(t, srv, address)

				u, err := newTestPool(t, dialLocalhostAsTheServer(tokenOptions())).Acquire(t.Context(), "", "", legacyAuthSpec(rawURL, mode))
				require.NoError(t, err)
				res, err := u.CallTool(t.Context(), "ping_tool", nil)
				require.NoError(t, err)
				assert.Equal(t, "pong", res.Content[0].(*mcp.TextContent).Text)

				srv.mu.Lock()
				defer srv.mu.Unlock()
				assert.Equal(t, []string{"Bearer " + testToken}, srv.got)
				require.NotEmpty(t, srv.posted)
				assert.Empty(t, strings.Join(srv.posted, ""), "no message carried the token")
			})

			for _, refused := range []string{"initialize", "tools/call"} {
				for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
					t.Run(fmt.Sprintf("%s/%s/%d at %s", name, mode, status, refused), func(t *testing.T) {
						srv := &legacySSE{refuse: refused, refuseWith: status}
						rawURL := startLegacySSE(t, srv, address)

						u, err := newTestPool(t, dialLocalhostAsTheServer(tokenOptions())).Acquire(t.Context(), "", "", legacyAuthSpec(rawURL, mode))
						if refused == "tools/call" {
							require.NoError(t, err)
							_, err = u.CallTool(t.Context(), "ping_tool", nil)
						}
						require.Error(t, err)
						assert.Contains(t, err.Error(), "named the message address http://")
						assert.Contains(t, err.Error(), fmt.Sprintf("answered HTTP %d", status))
						require.NotErrorIs(t, err, auth.ErrAuthRequired)
						require.NotErrorIs(t, err, auth.ErrForbidden)
						for _, unwanted := range []string{"hidden", "hub login", "environment variable", testToken} {
							assert.NotContains(t, err.Error(), unwanted)
						}
					})
				}
			}
		}
	}
}

func TestRedirectRefusalQuotesOnlyTheOrigin(t *testing.T) {
	other := newTestHTTPServer(t, &recorder{})
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/path?code=hidden", http.StatusTemporaryRedirect)
	}))
	for name, client := range map[string]*http.Client{"go-sdk refuses": nil, "the pool refuses": followingClient()} {
		for _, limit := range []int64{0, testLimit} { // the default and a set one
			t.Run(fmt.Sprintf("%s/limit %d", name, limit), func(t *testing.T) {
				opts := tokenOptions()
				opts.HTTPClient = client
				spec := bearerSpec(ts.URL)
				spec.ResponseBytes = limit
				_, err := newTestPool(t, opts).Acquire(t.Context(), "", "", spec)
				require.ErrorContains(t, err, `Post "`+other.URL+`": `)
				assert.NotContains(t, err.Error(), "hidden")
				assert.NotContains(t, err.Error(), "/path")
			})
		}
	}
}

// A server with no auth has no token to keep, so its requests go where go-sdk
// and the HTTP client let them.
func TestServerWithoutAuthHasNoOriginCheck(t *testing.T) {
	srv := newTestHTTPMCPServer(nil)
	target := newTestHTTPServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	_, err := newTestPool(t, Options{HTTPClient: followingClient()}).Acquire(t.Context(), "", "",
		UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: ts.URL})
	require.NoError(t, err)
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

// writeWithLength writes an answer that says how long it is.
func writeWithLength(w http.ResponseWriter, status int, contentType, body string) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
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
		"json that says its length": func(w http.ResponseWriter, _ *http.Request, id string) {
			writeWithLength(w, http.StatusOK, "application/json", textResult(id, testLimit))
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

// Only a successful answer that is not a stream of events is refused by the
// length it says it has.
func TestAnswersNotRefusedByTheirLength(t *testing.T) {
	call := func(t *testing.T, answer func(w http.ResponseWriter, id string)) error {
		t.Helper()
		rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) { answer(w, id) })
		u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", limitSpec(rawURL))
		require.NoError(t, err)
		_, err = u.CallTool(t.Context(), "ping_tool", nil)
		return err
	}
	t.Run("events", func(t *testing.T) {
		comments := strings.Repeat(": "+strings.Repeat("a", 4096)+"\n\n", 100)
		require.NoError(t, call(t, func(w http.ResponseWriter, id string) {
			writeWithLength(w, http.StatusOK, "text/event-stream", comments+"data: "+textResult(id, 1)+"\n\n")
		}))
	})
	t.Run("refused sign-in", func(t *testing.T) {
		var authErr *auth.AuthRequiredError
		require.ErrorAs(t, call(t, func(w http.ResponseWriter, _ string) {
			writeWithLength(w, http.StatusUnauthorized, "text/html", strings.Repeat("a", testLimit+1))
		}), &authErr)
	})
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

// A spec that sets no limit, or a negative one, has DefaultResponseBytes, which
// is more than go-sdk allows an event.
func TestResponseLimitByDefault(t *testing.T) {
	for contentType, format := range map[string]string{"application/json": "%s", "text/event-stream": "data: %s\n\n"} {
		for name, size := range map[string]int{"under": 17 << 20, "over": DefaultResponseBytes} {
			t.Run(contentType+"/"+name, func(t *testing.T) {
				rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, _ *http.Request, id string) {
					w.Header().Set("Content-Type", contentType)
					_, _ = fmt.Fprintf(w, format, textResult(id, size))
				})
				for _, unset := range []int64{0, -1} {
					u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "",
						UpstreamSpec{Name: "srv", Transport: TransportHTTP, URL: rawURL, ResponseBytes: unset})
					require.NoError(t, err)
					_, err = u.CallTool(t.Context(), "ping_tool", nil)
					if name == "over" {
						require.ErrorIs(t, err, ErrResponseTooLarge)
					} else {
						require.NoError(t, err)
					}
				}
			})
		}
	}
}

func TestResponseLimitIsExact(t *testing.T) {
	read := func(events bool, body string, limit int64) error {
		b := &limitedBody{ReadCloser: io.NopCloser(strings.NewReader(body)), limit: limit, events: events,
			lineEmpty: true, exceeded: func() {}}
		_, err := io.ReadAll(b)
		return err
	}
	for _, events := range []bool{false, true} {
		const body = "data: a\n\n"
		require.NoError(t, read(events, body, int64(len(body))))
		require.ErrorIs(t, read(events, body, int64(len(body))-1), ErrResponseTooLarge)
	}
}

func TestSpecsWithAnotherResponseLimitDiffer(t *testing.T) {
	spec := limitSpec("https://example.com")
	other := spec
	other.ResponseBytes++
	assert.False(t, spec.Equal(other))
}

func TestCallersCancelIsNotTooLarge(t *testing.T) {
	started := make(chan struct{}, 1)
	rawURL := limitServer(t, "tools/call", func(w http.ResponseWriter, r *http.Request, _ string) {
		stream(http.StatusOK, "text/event-stream")(w)
		w.(http.Flusher).Flush()
		started <- struct{}{}
		<-r.Context().Done()
	})
	u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", limitSpec(rawURL))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	_, err = u.CallTool(ctx, "ping_tool", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrResponseTooLarge)
}

// The stream that no request waits on stays closed once it passed the limit,
// and the connection goes on.
func TestResponseLimitStandaloneStreamStaysClosed(t *testing.T) {
	fastStream(t)
	srv := newTestHTTPMCPServer(nil)
	upstream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	var gets atomic.Int32
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets.Add(1)
			stream(http.StatusOK, "text/event-stream")(w)
			_, _ = io.WriteString(w, "id: 1\nretry: 10\ndata:\n\ndata: ")
			forever(w, r, strings.Repeat("a", 4096))
			return
		}
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		// Refusing discovery gets a session, and with it the standalone stream.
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
	}))

	p := New(Options{})
	u, err := p.Acquire(t.Context(), "", "", limitSpec(ts.URL))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return gets.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, u.EventStreamLost, 5*time.Second, 10*time.Millisecond)
	// It stays reported, though the stream that stands in for it is open.
	assert.Never(t, func() bool { return !u.EventStreamLost() }, time.Second, 10*time.Millisecond)
	assert.Never(t, func() bool { return gets.Load() > 1 }, 2*time.Second, 10*time.Millisecond)
	_, err = u.CallTool(t.Context(), "ping_tool", nil)
	require.NoError(t, err)

	closed := make(chan error, 1)
	go func() { closed <- p.Close(context.Background()) }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("closing the pool hangs on the closed stream")
	}
}

func TestResponseLimitWithNoBody(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusInternalServerError} {
		spec := limitSpec("https://mcp.example.com")
		spec.RoundTripper = &roundTripper{do: func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Header: http.Header{}, Request: req}, nil
		}}
		assert.NotPanics(t, func() {
			_, err := newTestPool(t, Options{ConnectTimeout: time.Second}).Acquire(t.Context(), "", "", spec)
			assert.Error(t, err)
		})
	}
}

func TestResponseLimitWhileConnecting(t *testing.T) {
	for _, method := range []string{"server/discover initialize", "tools/list"} {
		for name, contentType := range map[string]string{
			"json": "application/json", "json that says its length": "application/json", "events": "text/event-stream",
		} {
			t.Run(method+"/"+name, func(t *testing.T) {
				var hits atomic.Int32
				rawURL := limitServer(t, method, func(w http.ResponseWriter, r *http.Request, _ string) {
					hits.Add(1)
					if name == "json that says its length" {
						writeWithLength(w, http.StatusOK, contentType, strings.Repeat("a", testLimit+1))
						return
					}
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
	sameServer := func(own, _ *url.URL) string { return "http://" + own.Host + "/messages" }
	for name, contentType := range map[string]string{"events": "text/event-stream", "another type": "text/plain"} {
		t.Run(name+"/endpoint", func(t *testing.T) {
			srv := &legacySSE{contentType: contentType, preamble: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "event: endpoint\ndata: /messages")
				forever(w, r, strings.Repeat("a", 4096))
			}}
			rawURL := startLegacySSE(t, srv, sameServer)
			_, err := newTestPool(t, Options{ConnectTimeout: 10 * time.Second}).Acquire(t.Context(), "", "", limitSpec(rawURL))
			require.ErrorIs(t, err, ErrResponseTooLarge)
		})
		t.Run(name+"/tools/call", func(t *testing.T) {
			// Far more than the limit in small events first.
			srv := &legacySSE{contentType: contentType, text: strings.Repeat("a", testLimit),
				preamble: func(w http.ResponseWriter, _ *http.Request) {
					_, _ = io.WriteString(w, strings.Repeat(": "+strings.Repeat("a", 4096)+"\n\n", 40))
				}}
			rawURL := startLegacySSE(t, srv, sameServer)
			u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", limitSpec(rawURL))
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			_, err = u.CallTool(ctx, "ping_tool", nil)
			require.ErrorIs(t, err, ErrResponseTooLarge)
			require.NoError(t, ctx.Err())
		})
	}
}

func TestResponseLimitAboveTheSDKEventLimitOnLegacySSE(t *testing.T) {
	const size = 17 << 20
	rawURL := startLegacySSE(t, &legacySSE{text: strings.Repeat("a", size)},
		func(own, _ *url.URL) string { return "http://" + own.Host + "/messages" })
	spec := limitSpec(rawURL)
	spec.ResponseBytes = 0
	u, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)
	res, err := u.CallTool(t.Context(), "ping_tool", nil)
	require.NoError(t, err)
	assert.Len(t, res.Content[0].(*mcp.TextContent).Text, size)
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
