package daemon

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// testClock is the pool's clock, moved on by a test.
type testClock struct{ ahead atomic.Int64 }

func (c *testClock) now() time.Time       { return time.Now().Add(time.Duration(c.ahead.Load())) }
func (c *testClock) pass(d time.Duration) { c.ahead.Add(int64(d)) }

// silentServer changes its tools and sends no notice.
type silentServer struct {
	mcp        *mcp.Server
	url        string
	lists      atomic.Int32
	refuseList atomic.Bool // answer tools/list with 401
	hangList   atomic.Bool
}

func startSilentServer(t *testing.T) *silentServer {
	t.Helper()
	s := &silentServer{mcp: mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"},
		&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}})}
	addTool(s.mcp, "get")
	serve := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp }, nil)
	done := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if bytes.Contains(body, []byte(`"method":"tools/list"`)) {
				s.lists.Add(1)
				if s.refuseList.Load() {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if s.hangList.Load() {
					select {
					case <-r.Context().Done():
					case <-done:
					}
					return
				}
			}
		}
		serve.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		close(done)
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}

func silentDaemon(t *testing.T) (*silentServer, *testClock, string, *Daemon) {
	t.Helper()
	up, clock := startSilentServer(t), &testClock{}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url}
	sock, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		PoolOpts:   pool.Options{Now: clock.now},
	})
	return up, clock, sock, d
}

func listedNames(ctx context.Context, t *testing.T, session *mcp.ClientSession) []string {
	t.Helper()
	listed, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	var out []string
	for _, tool := range listed.Tools {
		out = append(out, tool.Name)
	}
	return out
}

func TestAnOpenSessionListsWhatAnOldListMissed(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	addTool(up.mcp, "later")
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session), "the list is not old yet")

	clock.pass(pool.DefaultFresh)

	assert.Equal(t, []string{"up__get", "up__later"}, listedNames(ctx, t, session))
	assert.True(t, catalogHas(d, "later"))
}

func TestACallOnAnOldListOffersWhatItReadAgain(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	changed := make(chan struct{}, 8)
	session := dialTestMCPClientWithOpts(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)
	addTool(up.mcp, "later")
	clock.pass(pool.DefaultFresh)

	require.False(t, mustCallTool(ctx, t, session, "up__get").IsError)

	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("the session was not told of the tool")
	}
	assert.True(t, catalogHas(d, "later"))
}

func TestAnOldListThatIsRefusedRecordsTheSignIn(t *testing.T) {
	t.Parallel()
	up, clock, sock, d := silentDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient(sock)
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get"})
	require.NoError(t, err)
	up.refuseList.Store(true)
	clock.pass(pool.DefaultFresh)

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "up__get"})

	require.Error(t, err)
	_, authErrs := d.serverErrorsSnapshot()
	assert.True(t, authErrs["up"])
}

func TestAServerThatHangsOnAnOldListDoesNotHoldUpAListing(t *testing.T) {
	wait := relistWait
	t.Cleanup(func() { relistWait = wait })
	relistWait = 500 * time.Millisecond
	up, clock, sock, _ := silentDaemon(t)
	// Shorter than the read's own limit of five seconds, which would end it too.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
	require.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))
	up.hangList.Store(true)
	before := up.lists.Load()
	clock.pass(pool.DefaultFresh)

	started := time.Now()
	assert.Equal(t, []string{"up__get"}, listedNames(ctx, t, session))

	assert.Less(t, time.Since(started), 3*time.Second)
	assert.Greater(t, up.lists.Load(), before, "the list was asked for")
}

// Its list is read for the settings it was connected with, which the catalog no
// longer goes by.
func TestAListingDoesNotReadAServerWhoseSettingsChanged(t *testing.T) {
	t.Parallel()
	up, clock := startSilentServer(t), &testClock{}
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.url, Scope: config.ScopeSession}
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
		PoolOpts: pool.Options{Now: clock.now},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	handles := d.acquireSessionUpstreams(ctx, "one", d.resolveEffectiveView(""), passthroughParams{})
	require.Len(t, handles, 1)
	sess := newMCPSessionHandle("one", ModePassthrough, passthroughParams{}, handles)
	clock.pass(pool.DefaultFresh)
	before := up.lists.Load()
	d.relistPassthrough(ctx, sess)
	require.Greater(t, up.lists.Load(), before)

	changed := d.configSnapshot()
	srv := changed.Servers["up"]
	srv.URL += "/moved"
	changed.Servers["up"] = srv
	d.cfgMu.Lock()
	d.cfg = changed
	d.cfgMu.Unlock()
	clock.pass(pool.DefaultFresh)
	before = up.lists.Load()
	d.relistPassthrough(ctx, sess)

	assert.Equal(t, before, up.lists.Load())
}
