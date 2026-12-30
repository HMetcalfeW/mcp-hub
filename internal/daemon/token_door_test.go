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
)

// What a call does with its server's token, seen at the HTTP API.

// tokenedServer is an MCP server that takes one token, with the endpoint that
// renews it.
type tokenedServer struct {
	url       string
	refreshes atomic.Int32
	drop      chan struct{} // ends the open event stream
	entered   chan struct{} // a renewal has arrived

	mu        sync.Mutex
	want      string
	held      chan struct{}       // a renewal waits for it, where set
	onRefused func()              // runs before a refusal is sent
	sent      map[string][]string // the Authorization headers, by method
}

func startTokenedServer(t *testing.T, want string) *tokenedServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "tokened", Version: "1"}, nil)
	addPong(server, "ping", &mcp.ToolAnnotations{ReadOnlyHint: true})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s := &tokenedServer{
		want: want, sent: map[string][]string{},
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
		s.mu.Unlock()
		switch {
		case !taken:
			if onRefused != nil {
				onRefused()
			}
			w.WriteHeader(http.StatusUnauthorized)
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
	s.entered <- struct{}{}
	s.mu.Lock()
	held := s.held
	s.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return
		}
	}
	token := fmt.Sprintf("renewed-%d", s.refreshes.Add(1))
	s.takes(token)
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"r","token_type":"Bearer","expires_in":3600}`, token)
}

func (s *tokenedServer) takes(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.want = token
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
	answer, line := d.refused(t)
	// This changes once a refused token is asked about again: the call itself then works.
	assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
	assert.Equal(t, false, line["sent"])
	assert.Equal(t, StateAuthRequired, d.state(t))
	require.NoError(t, d.call(t.Context()))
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
	other := auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
		Server: "s", Endpoint: srv.url, Store: auth.NewFileStore(d.tokens),
	})
	source, err := other.TokenSource(t.Context())
	require.NoError(t, err)
	theirs := make(chan error, 1)
	go func() {
		_, err := source.Token()
		theirs <- err
	}()
	<-srv.entered

	stacks := make([]byte, 4<<20)
	d.givenUp(t, func() {
		require.Eventually(t, func() bool {
			return bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("(*FileStore).lockKey("))
		}, 10*time.Second, 5*time.Millisecond, "the call does not wait for the credential")
	})
	// This changes once the wait ends with its caller: today the daemon keeps the
	// call until the other process lets go.
	require.Never(t, func() bool { return len(d.lines.calls(t)) > 1 }, 500*time.Millisecond, 10*time.Millisecond)

	release()
	require.NoError(t, <-theirs)
	require.Eventually(t, func() bool { return len(d.lines.calls(t)) == 2 }, 10*time.Second, 5*time.Millisecond)
	line := d.lines.calls(t)[1]
	assert.Equal(t, "cancelled", line["outcome"])
	assert.Equal(t, false, line["sent"])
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
