package daemon

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// What a call does with its server's token, seen at the HTTP API.

// tokenedServer is an MCP server that takes one token, with the endpoint that
// renews it.
type tokenedServer struct {
	url       string
	refreshes atomic.Int32
	asked     atomic.Int32  // requests to the token endpoint
	drop      chan struct{} // ends the open event stream
	entered   chan struct{} // a renewal has arrived

	mu        sync.Mutex
	want      string
	older     bool                // only the older SSE transport
	postless  bool                // with older: 405 to a POST before the token is looked at
	never     bool                // no renewed token is taken either
	held      chan struct{}       // a renewal waits for it, where set
	onRefused func()              // runs before a refusal is sent
	sent      map[string][]string // the Authorization headers, by method
	status    int                 // of a refusal
	challenge string              // of a refusal, where set
	denied    int                 // the status a renewal is answered with, where set
	why       string              // its body
}

func startTokenedServer(t *testing.T, want string) *tokenedServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "tokened", Version: "1"}, nil)
	addPong(server, "ping", &mcp.ToolAnnotations{ReadOnlyHint: true})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	sse := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s := &tokenedServer{
		want: want, sent: map[string][]string{}, status: http.StatusUnauthorized,
		drop: make(chan struct{}), entered: make(chan struct{}, 8),
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			s.renew(w, r)
			return
		}
		got := r.Header.Get("Authorization")
		s.mu.Lock()
		s.sent[r.Method] = append(s.sent[r.Method], got)
		taken, onRefused := got == "Bearer "+s.want, s.onRefused
		status, challenge, older := s.status, s.challenge, s.older
		postless := s.postless && r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == ""
		s.mu.Unlock()
		switch {
		case postless:
			w.WriteHeader(http.StatusMethodNotAllowed)
		case !taken:
			if onRefused != nil {
				onRefused()
			}
			if challenge != "" {
				w.Header().Set("WWW-Authenticate", challenge)
			}
			w.WriteHeader(status)
		case older && r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "":
			w.WriteHeader(http.StatusMethodNotAllowed)
		case older:
			sse.ServeHTTP(w, r)
		case r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "retry: 10\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-s.drop:
			case <-r.Context().Done():
			}
		default:
			handler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL + "/mcp"
	return s
}

// renew takes the server's new token with it.
func (s *tokenedServer) renew(w http.ResponseWriter, r *http.Request) {
	s.asked.Add(1)
	s.entered <- struct{}{}
	s.mu.Lock()
	held, denied, why := s.held, s.denied, s.why
	s.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return
		}
	}
	if denied != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(denied)
		_, _ = io.WriteString(w, why)
		return
	}
	token := fmt.Sprintf("renewed-%d", s.refreshes.Add(1))
	s.mu.Lock()
	if !s.never {
		s.want = token
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"r","token_type":"Bearer","expires_in":3600}`, token)
}

func (s *tokenedServer) takes(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.want = token
}

// refuses sets what a token it does not take is answered with.
func (s *tokenedServer) refuses(status int, challenge string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.challenge = status, challenge
}

// denies sets what a renewal is answered with in place of a token; 0 ends it.
func (s *tokenedServer) denies(status int, why string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.denied, s.why = status, why
}

// posts is how many POST requests the server has had.
func (s *tokenedServer) posts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent[http.MethodPost])
}

// hold makes renewals wait until release is called, or the test ends: the server
// does not close while one waits.
func (s *tokenedServer) hold(t *testing.T) (release func()) {
	t.Helper()
	held := make(chan struct{})
	release = sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held = held
	return release
}

func (s *tokenedServer) last(method string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if all := s.sent[method]; len(all) > 0 {
		return all[len(all)-1]
	}
	return ""
}

func (s *tokenedServer) record(token string, expiry time.Time) auth.TokenRecord {
	return auth.TokenRecord{
		Server: "s", Endpoint: s.url, ClientID: "c", TokenURL: s.url[:len(s.url)-len("/mcp")] + "/token",
		Token: &oauth2.Token{AccessToken: token, RefreshToken: "r", TokenType: "Bearer", Expiry: expiry},
	}
}

// tokenDoor is a daemon with the one server "s", and the token file as another
// process has it.
type tokenDoor struct {
	client *Client
	lines  *callLines
	store  *auth.FileStore
	tokens string // the token file
	config string
}

func startTokenDoor(t *testing.T, server config.ServerConfig, pooled pool.Options) *tokenDoor {
	t.Helper()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["s"] = server
	authDir := filepath.Join(dir, "auth")
	d := &tokenDoor{
		lines: &callLines{}, tokens: config.TokensPath(authDir), config: writeTestConfig(t, dir, cfg),
	}
	d.store = auth.NewFileStore(d.tokens)
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: d.config, CacheDir: filepath.Join(dir, "cache"), AuthDir: authDir,
		Logger: slog.New(slog.NewJSONHandler(d.lines, nil)), PoolOpts: pooled,
	})
	d.client = NewClient(sock)
	return d
}

func oauthServer(url string) config.ServerConfig {
	return config.ServerConfig{Transport: config.TransportHTTP, URL: url, Auth: config.AuthOAuth}
}

func (d *tokenDoor) call(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	_, err := d.client.CallTool(ctx, ToolCallRequest{ID: "s__ping"})
	return err
}

// refused makes a call that is to fail, and returns the answer and its log line.
func (d *tokenDoor) refused(t *testing.T) (*APIError, map[string]any) {
	t.Helper()
	var answer *APIError
	require.ErrorAs(t, d.call(t.Context()), &answer)
	lines := d.lines.calls(t)
	require.NotEmpty(t, lines)
	return answer, lines[len(lines)-1]
}

func (d *tokenDoor) state(t *testing.T) string {
	t.Helper()
	servers, err := d.client.Servers(t.Context(), "")
	require.NoError(t, err)
	require.Len(t, servers.Servers, 1)
	return servers.Servers[0].State
}

// givenUp makes a call, cancels it once waiting says so, and returns once the
// client has let go of it.
func (d *tokenDoor) givenUp(t *testing.T, waiting func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.call(ctx) }()
	waiting()
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestTokenRefusedWhileANewerOneWasJustSaved(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))

	// Another process saves a newer token just as the old one is refused.
	srv.mu.Lock()
	srv.want = "second"
	srv.onRefused = sync.OnceFunc(func() {
		assert.NoError(t, d.store.Put(srv.record("second", time.Now().Add(time.Hour))))
	})
	srv.mu.Unlock()
	require.NoError(t, d.call(t.Context()), "the call is sent again with the newer token")
	assert.Equal(t, "running", d.state(t))
	assert.Equal(t, "Bearer second", srv.last(http.MethodPost))
	assert.Zero(t, srv.refreshes.Load())
}

func TestTokenFileThatCannotBeReadIsNotASignIn(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
	stored, err := os.ReadFile(d.tokens)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(d.tokens, []byte("{not json"), 0o600))
	answer, line := d.refused(t)
	assert.Equal(t, http.StatusBadGateway, answer.StatusCode)
	assert.Equal(t, false, line["sent"])
	assert.NotEqual(t, "sign_in_required", line["outcome"])
	assert.Equal(t, "running", d.state(t))

	require.NoError(t, os.WriteFile(d.tokens, stored, 0o600))
	require.NoError(t, d.call(t.Context()))
}

func TestCallGivenUpDuringATokenRefresh(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))

	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(-time.Minute))))
	release := srv.hold(t)
	d.givenUp(t, func() { <-srv.entered })
	// The refresh goes on without its caller.
	time.Sleep(200 * time.Millisecond)
	release()
	require.Eventually(t, func() bool { return len(d.lines.calls(t)) == 2 }, 10*time.Second, 5*time.Millisecond)
	line := d.lines.calls(t)[1]
	assert.Equal(t, "cancelled", line["outcome"])
	assert.Equal(t, false, line["sent"])

	require.NoError(t, d.call(t.Context()))
	assert.EqualValues(t, 1, srv.refreshes.Load())
	assert.NotContains(t, d.lines.text(), refreshedAfterARefusal, "the token ran out, nobody refused it")
	stored, err := d.store.Get("s")
	require.NoError(t, err)
	assert.Equal(t, "renewed-1", stored.Token.AccessToken)
}

// Not parallel: it looks for the waiting call among all goroutines.
func TestCallGivenUpWhileAnotherProcessHoldsTheCredential(t *testing.T) {
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(-time.Minute))))

	// Another process refreshes, and holds the credential until it has an answer.
	release := srv.hold(t)
	other := auth.NewStoredTokens(auth.StoredTokensOptions{
		Server: "s", Endpoint: srv.url, Store: auth.NewFileStore(d.tokens),
	})
	theirs := make(chan error, 1)
	go func() {
		_, err := other.Token(t.Context())
		theirs <- err
	}()
	<-srv.entered

	stacks := make([]byte, 4<<20)
	d.givenUp(t, func() {
		require.Eventually(t, func() bool {
			return bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("(*FileStore).lockKey("))
		}, 10*time.Second, 5*time.Millisecond, "the call does not wait for the credential")
	})
	// The wait ends with its caller, while the other process still holds on.
	require.Eventually(t, func() bool { return len(d.lines.calls(t)) == 2 }, 10*time.Second, 5*time.Millisecond)
	line := d.lines.calls(t)[1]
	assert.Equal(t, "cancelled", line["outcome"])
	assert.Equal(t, false, line["sent"])

	release()
	require.NoError(t, <-theirs)
	require.NoError(t, d.call(t.Context()))
	assert.EqualValues(t, 1, srv.refreshes.Load())
}

func TestSignInAndOutByAnotherProcessWithoutAReload(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})

	signedOut := func() {
		t.Helper()
		answer, line := d.refused(t)
		assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
		assert.Contains(t, answer.Message, "no stored OAuth token; run `hub login s`")
		assert.Equal(t, "sign_in_required", line["outcome"])
		assert.Equal(t, false, line["sent"])
		assert.Equal(t, StateAuthRequired, d.state(t))
	}
	signedOut()
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
	require.NoError(t, d.store.Delete("s"))
	signedOut()
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
}

func TestAuthEnvVariableChangedOrGoneBetweenCalls(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first-secret")
	var value atomic.Value
	value.Store("")
	d := startTokenDoor(t,
		config.ServerConfig{Transport: config.TransportHTTP, URL: srv.url, Auth: config.AuthBearer, AuthEnv: "S_TOKEN"},
		pool.Options{EnvLookup: func(string) (string, bool) {
			v := value.Load().(string)
			return v, v != ""
		}})

	// The sentence of a refusal, and the log line it leaves, which says the call
	// was not run.
	signIn := func(want string) {
		t.Helper()
		answer, line := d.refused(t)
		assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
		assert.Contains(t, answer.Message, want)
		assert.NotContains(t, answer.Message, "secret")
		assert.Equal(t, "sign_in_required", line["outcome"])
		assert.Equal(t, false, line["sent"])
		assert.NotContains(t, fmt.Sprint(line), "secret")
		assert.Equal(t, StateAuthRequired, d.state(t))
	}
	const (
		unset    = `authentication required for server "s": environment variable S_TOKEN is not set; set environment variable S_TOKEN`
		rejected = `authentication required for server "s": upstream server returned HTTP 401 Unauthorized; set environment variable S_TOKEN`
	)
	signIn(unset)
	value.Store("  first-secret  ") // the spaces are not part of the token
	require.NoError(t, d.call(t.Context()))
	assert.Equal(t, "Bearer first-secret", srv.last(http.MethodPost))
	value.Store("wrong-secret")
	signIn(rejected)
	srv.takes("second-secret")
	value.Store("second-secret")
	require.NoError(t, d.call(t.Context()))
	value.Store("")
	signIn(unset)
	value.Store("second-secret")
	require.NoError(t, d.call(t.Context()))
}

func TestEventStreamAndSessionEndCarryTheRefreshedToken(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
	require.Eventually(t, func() bool { return srv.last(http.MethodGet) == "Bearer first" }, 10*time.Second, 5*time.Millisecond)

	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(-time.Minute))))
	srv.drop <- struct{}{}
	require.Eventually(t, func() bool { return srv.last(http.MethodGet) == "Bearer renewed-1" }, 10*time.Second, 5*time.Millisecond)

	writeTestConfig(t, filepath.Dir(d.config), config.Default())
	_, err := d.client.Reload(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return srv.last(http.MethodDelete) == "Bearer renewed-1" }, 10*time.Second, 5*time.Millisecond)
	assert.EqualValues(t, 1, srv.refreshes.Load())
}

func TestTokenTheServerRefuses(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status    int // what the server answers
		challenge string
		answered  int // what the call is answered with
		outcome   string
		message   string
		state     string
		kept      bool // the connection
	}{
		"401": {
			status: http.StatusUnauthorized, answered: http.StatusUnauthorized, outcome: "sign_in_required",
			message: "upstream server returned HTTP 401 Unauthorized; run `hub login s`", state: StateAuthRequired,
		},
		"403 for more scopes": {
			status: http.StatusForbidden, challenge: `Bearer error="insufficient_scope"`,
			answered: http.StatusUnauthorized, outcome: "sign_in_required",
			message: "upstream server requires additional OAuth scopes (insufficient_scope); run `hub login s`",
			state:   StateAuthRequired,
		},
		"403": {
			status: http.StatusForbidden, answered: http.StatusForbidden, outcome: "failed",
			message: `access forbidden: server "s" returned HTTP 403 Forbidden`, state: "running", kept: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := startTokenedServer(t, "first")
			d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
			require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
			require.NoError(t, d.call(t.Context()))

			srv.refuses(tc.status, tc.challenge)
			srv.takes("another")
			answer, line := d.refused(t)
			assert.Equal(t, tc.answered, answer.StatusCode)
			assert.Contains(t, answer.Message, tc.message)
			assert.Equal(t, tc.outcome, line["outcome"])
			assert.EqualValues(t, tc.status, line["http_status"])
			assert.Equal(t, false, line["sent"])
			assert.Equal(t, tc.state, d.state(t))
			assert.Zero(t, srv.asked.Load(), "a token saved within the minute is not refreshed")

			srv.takes("first")
			posts := srv.posts()
			require.NoError(t, d.call(t.Context()))
			if tc.kept {
				assert.Equal(t, posts+1, srv.posts(), "only the call is sent")
			}
		})
	}
}

func TestTokenThatCannotBeRefreshed(t *testing.T) {
	t.Parallel()
	const (
		badGrant  = "token refresh failed (invalid_grant); run `hub login s`"
		badClient = "token refresh failed (invalid_client); run `hub login s`"
		busy      = `refresh token for server "s": token endpoint answered HTTP 503`
	)
	for name, tc := range map[string]struct {
		status        int // of the token endpoint's answer
		body          string
		answered      int // of the call
		first, second string
		state         string
		asked         int // token requests of the two calls
		stored        bool
	}{
		"503": {
			status: http.StatusServiceUnavailable, answered: http.StatusBadGateway,
			first: busy, second: busy, state: "running", asked: 2, stored: true,
		},
		"invalid_grant": {
			status: http.StatusBadRequest, body: `{"error":"invalid_grant"}`, answered: http.StatusUnauthorized,
			first: badGrant, second: "no stored OAuth token; run `hub login s`", state: StateAuthRequired, asked: 1,
		},
		"invalid_client": {
			status: http.StatusUnauthorized, body: `{"error":"invalid_client"}`, answered: http.StatusUnauthorized,
			first: badClient, second: badClient, state: StateAuthRequired, asked: 2, stored: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := startTokenedServer(t, "first")
			d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
			require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
			require.NoError(t, d.call(t.Context()))
			require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(-time.Minute))))
			srv.denies(tc.status, tc.body)

			posts := srv.posts()
			for _, want := range []string{tc.first, tc.second} {
				answer, line := d.refused(t)
				assert.Equal(t, tc.answered, answer.StatusCode)
				assert.Contains(t, answer.Message, want)
				assert.Equal(t, false, line["sent"])
				assert.Equal(t, tc.state, d.state(t))
			}
			assert.EqualValues(t, tc.asked, srv.asked.Load())
			assert.Equal(t, posts, srv.posts(), "the server is sent nothing without a token")
			_, err := d.store.Get("s")
			if tc.stored {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, auth.ErrTokenNotFound)
			}
		})
	}
}

func TestTokenStoredForAnotherAddress(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	record := srv.record("first", time.Now().Add(time.Hour))
	record.Endpoint = "http://127.0.0.1:1/mcp"
	require.NoError(t, d.store.Put(record))

	answer, line := d.refused(t)
	assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
	assert.Contains(t, answer.Message, "stored token belongs to a different endpoint; run `hub login s`")
	assert.Equal(t, false, line["sent"])
	assert.Equal(t, StateAuthRequired, d.state(t))
	assert.Zero(t, srv.posts(), "the server is sent nothing")
	assert.Zero(t, srv.asked.Load())
}

// The texts of a token that cannot be had, to the letter.
func TestTextOfATokenThatCannotBeHad(t *testing.T) {
	t.Parallel()
	const failed = `upstream tool call "s__ping" failed: calling "tools/call": sending "tools/call": rejected by transport: `
	signedIn := func(t *testing.T) (*tokenedServer, *tokenDoor) {
		t.Helper()
		srv := startTokenedServer(t, "first")
		d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
		require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
		require.NoError(t, d.call(t.Context()))
		return srv, d
	}
	t.Run("the token file cannot be read", func(t *testing.T) {
		t.Parallel()
		_, d := signedIn(t)
		require.NoError(t, os.WriteFile(d.tokens, []byte("{not json"), 0o600))
		answer, _ := d.refused(t)
		assert.Equal(t, http.StatusBadGateway, answer.StatusCode)
		assert.Equal(t, failed+fmt.Sprintf(`load OAuth token for server "s": invalid token store: decode token store %q: `+
			`invalid character 'n' looking for beginning of object key string`, d.tokens), answer.Message)
	})
	t.Run("nothing answers at the token endpoint", func(t *testing.T) {
		t.Parallel()
		srv, d := signedIn(t)
		gone := httptest.NewServer(http.NotFoundHandler())
		gone.Close()
		record := srv.record("first", time.Now().Add(-time.Minute))
		record.TokenURL = gone.URL + "/token"
		require.NoError(t, d.store.Put(record))
		answer, _ := d.refused(t)
		assert.Equal(t, http.StatusBadGateway, answer.StatusCode)
		want := failed + `refresh token for server "s": no answer from the token endpoint: dial tcp `
		assert.True(t, strings.HasPrefix(answer.Message, want), answer.Message)
	})
}

// A refreshed token that cannot be saved is still used, and the log says so.
// Token requests go through the client that the daemon was given.
func TestRefreshedTokenThatCannotBeSaved(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	var asked atomic.Int32
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{HTTPClient: &http.Client{
		Transport: testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/token" {
				asked.Add(1)
			}
			return http.DefaultTransport.RoundTrip(r)
		}),
	}})
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(time.Hour))))
	require.NoError(t, d.call(t.Context()))
	require.NoError(t, d.store.Put(srv.record("first", time.Now().Add(-time.Minute))))

	// The renewal is held until the token file can no longer be written: a folder
	// takes the place of its lock file.
	release := srv.hold(t)
	done := make(chan error, 1)
	go func() { done <- d.call(t.Context()) }()
	<-srv.entered
	lock := d.tokens + ".lock"
	require.NoError(t, os.RemoveAll(lock))
	require.NoError(t, os.Mkdir(lock, 0o700))
	t.Cleanup(func() { _ = os.Remove(lock) }) // for the save at the daemon's end
	release()
	require.NoError(t, <-done)

	assert.Equal(t, "Bearer renewed-1", srv.last(http.MethodPost))
	assert.EqualValues(t, 1, asked.Load())
	assert.Contains(t, d.lines.text(), `"msg":"failed to persist refreshed OAuth token"`)
}

// An error in a log line names a repository's server, and the command to run for
// it, as the repository's file does, not by the key of the daemon's connection.
func TestLogNamesARepoServerAsItsFileDoes(t *testing.T) {
	t.Parallel()
	for authMode, hint := range map[string]string{config.AuthOAuth: "run `hub login s`", config.AuthNone: `for server "s" in config.toml`} {
		t.Run(authMode, func(t *testing.T) {
			t.Parallel()
			testLogNamesARepoServer(t, authMode, hint)
		})
	}
}

func testLogNamesARepoServer(t *testing.T, authMode, hint string) {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "tokened", Version: "1"}, nil)
	addPong(server, "ping", &mcp.ToolAnnotations{ReadOnlyHint: true})
	sse := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return server }, nil)
	var refuse atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && refuse.Load():
			w.WriteHeader(http.StatusUnauthorized)
		case r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "":
			w.WriteHeader(http.StatusMethodNotAllowed) // only the older SSE transport
		default:
			sse.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
	})

	dir := shortTempDir(t)
	repo := createTestGitRepo(t, "r")
	repoConfig := writeRepoConfig(t, repo, map[string]config.ServerConfig{
		"s": {Transport: config.TransportHTTP, URL: ts.URL, Auth: authMode},
	})
	trust := filepath.Join(dir, "trust.json")
	trustRepoConfig(t, trust, repoConfig)
	loaded, err := config.LoadRepoConfig(repoConfig)
	require.NoError(t, err)
	authDir := filepath.Join(dir, "auth")
	require.NoError(t, auth.NewFileStore(config.TokensPath(authDir)).Put(auth.TokenRecord{
		Server: TokenStoreKey(loaded.Path, "s"), Endpoint: ts.URL,
		Token: &oauth2.Token{AccessToken: "t", TokenType: "Bearer"},
	}))
	lines := &callLines{}
	sock, _, _ := startTestDaemon(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, config.Default()), AuthDir: authDir,
		TrustPath: trust, Logger: slog.New(slog.NewJSONHandler(lines, nil)),
	})
	call := func() error {
		_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "s__ping", Cwd: repo})
		return err
	}
	require.NoError(t, call())
	refuse.Store(true)
	require.Error(t, call())

	const exited = `"msg":"upstream exited unexpectedly"`
	require.Eventually(t, func() bool { return strings.Contains(lines.text(), exited) }, 10*time.Second, 5*time.Millisecond)
	logged := strings.ReplaceAll(lines.text(), `\"`, `"`)
	assert.Contains(t, logged, hint)
	assert.Contains(t, logged, `authentication required for server "s"`)
	assert.NotContains(t, logged, "hub login repo:")
	assert.NotContains(t, logged, `server "repo:`)
}
