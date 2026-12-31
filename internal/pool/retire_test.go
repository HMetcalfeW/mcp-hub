package pool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// forgetfulServer is a Streamable HTTP server whose tool "hold" answers once
// release is closed, and which can forget a session while a call runs on it.
type forgetfulServer struct {
	*httptest.Server
	holding    chan struct{} // receives as a call of "hold" starts
	release    chan struct{}
	forgotten  atomic.Value // the session ID it no longer knows
	plain      atomic.Bool  // says so in plain text, which ends the connection
	hangDelete atomic.Bool  // no answer to the end of that session
	loseHeld   atomic.Bool  // a held call learns that its session is gone, not its answer
}

// newForgetfulPool returns a pool, a server for it and what releases the held
// call. It is released before the pool closes, which would wait for it.
func newForgetfulPool(t *testing.T, opts Options) (*Pool, *forgetfulServer, func()) {
	t.Helper()
	s := &forgetfulServer{holding: make(chan struct{}, 1), release: make(chan struct{})}
	server := newTestHTTPMCPServer(nil)
	server.AddTool(&mcp.Tool{Name: "hold", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			s.holding <- struct{}{}
			<-s.release
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "held"}}}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s.Server = newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if s.loseHeld.Load() && bytes.Contains(body, []byte(`"hold"`)) {
			s.holding <- struct{}{}
			<-s.release
		} else if sid := r.Header.Get(mcpSessionIDHeader); sid == "" || sid != s.forgotten.Load() {
			handler.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete && s.hangDelete.Load() {
			<-r.Context().Done()
			return
		}
		if s.plain.Load() {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		// Said in JSON-RPC, which go-sdk takes to be about this request alone:
		// the connection and the other calls on it go on.
		var request struct{ ID json.RawMessage }
		_ = json.Unmarshal(body, &request)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"session not found"}}`,
			cmp.Or(string(request.ID), "null"))
	}))
	p := newTestPool(t, opts)
	answer := sync.OnceFunc(func() { close(s.release) })
	t.Cleanup(answer)
	return p, s, answer
}

type answered struct {
	res *mcp.CallToolResult
	err error
}

func startCallTool(u *Upstream, tool string) <-chan answered {
	out := make(chan answered, 1)
	go func() {
		res, err := u.CallTool(context.Background(), tool, nil)
		out <- answered{res, err}
	}()
	return out
}

func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("still waiting for %s", what)
		var none T
		return none
	}
}

func acquireWithin(t *testing.T, p *Pool, spec UpstreamSpec) *Upstream {
	t.Helper()
	type acquired struct {
		u   *Upstream
		err error
	}
	out := make(chan acquired, 1)
	go func() {
		u, err := p.Acquire(context.Background(), "s", "", spec)
		out <- acquired{u, err}
	}()
	got := within(t, out, "a connection")
	require.NoError(t, got.err)
	return got.u
}

func heldSpec(s *forgetfulServer, scope string) UpstreamSpec {
	return UpstreamSpec{Name: "held", Transport: TransportHTTP, URL: s.URL, Scope: scope}
}

// loseSessionUnderACall leaves one call running on a connection whose session
// the server has forgotten, and has a second call find that out.
func loseSessionUnderACall(t *testing.T, p *Pool, s *forgetfulServer, scope string) (
	spec UpstreamSpec, old *Upstream, held, finder <-chan answered,
) {
	t.Helper()
	spec = heldSpec(s, scope)
	old = acquireWithin(t, p, spec)
	held = startCallTool(old, "hold")
	within(t, s.holding, "the call to hold")
	s.forgotten.Store(old.session.ID())
	finder = startCallTool(old, "ping_tool")
	within(t, old.done, "the lost session to be noticed")
	return spec, old, held, finder
}

func TestALostHTTPSessionIsReplacedWhileACallRuns(t *testing.T) {
	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			p, s, answer := newForgetfulPool(t, Options{})
			spec, old, held, finder := loseSessionUnderACall(t, p, s, scope)

			fresh := acquireWithin(t, p, spec)
			require.NotSame(t, old, fresh)
			res := within(t, startCallTool(fresh, "ping_tool"), "an answer on the new connection")
			require.NoError(t, res.err)
			require.ErrorIs(t, within(t, finder, "the call that found the session gone").err, ErrSessionReset)
			assert.Empty(t, held, "the old call still runs")

			answer()
			first := within(t, held, "the old call")
			require.NoError(t, first.err)
			assert.Equal(t, "held", first.res.Content[0].(*mcp.TextContent).Text)
			// The old connection then ends on its own.
			require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
		})
	}
}

var (
	poolLine      = regexp.MustCompile(`level=(\w+) msg="([^"]*)" func=pool\.`)
	callsInFlight = regexp.MustCompile(`calls_in_flight=\d+`)
)

// poolLines are the pool's log lines: level, message and calls in flight.
func poolLines(logs string) []string {
	var out []string
	for line := range strings.Lines(logs) {
		// The stream's own line depends on whether it was up when the session went.
		if m := poolLine.FindStringSubmatch(line); m != nil && !strings.Contains(line, StreamLostFunc) {
			out = append(out, strings.TrimSpace(m[1]+" "+m[2]+" "+callsInFlight.FindString(line)))
		}
	}
	return out
}

// The loss is one line, ahead of the next connection's, with the calls in flight
// on the old one: a call that met the loss counts, a list read does not. A plain
// 404 also ends the connection, which the monitor can see before the call that met
// the loss has returned.
func TestALostHTTPSessionIsLoggedOnce(t *testing.T) {
	finders := map[string]func(*Upstream) error{
		"a call": func(u *Upstream) error {
			_, err := u.CallTool(context.Background(), "ping_tool", nil)
			return err
		},
		"a list read": func(u *Upstream) error {
			_, err := u.RefreshTools(context.Background())
			return err
		},
	}
	for _, scope := range []string{ScopeShared, ScopeSession} {
		for _, plain := range []bool{false, true} {
			for running := range 2 {
				for finder, find := range finders {
					t.Run(fmt.Sprintf("%s/plain=%t/running=%d/%s", scope, plain, running, finder), func(t *testing.T) {
						var logs syncBuffer
						p, s, answer := newForgetfulPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
						s.plain.Store(plain)
						spec := heldSpec(s, scope)
						// A shared start is logged after its callers have the connection.
						logged := func(n int) {
							require.Eventually(t, func() bool { return len(poolLines(logs.String())) >= n },
								5*time.Second, time.Millisecond)
						}
						old := acquireWithin(t, p, spec)
						logged(1)
						var held <-chan answered
						if running == 1 {
							held = startCallTool(old, "hold")
							within(t, s.holding, "the call to hold")
						}
						s.forgotten.Store(old.session.ID())
						found := make(chan error, 1)
						go func() { found <- find(old) }()
						require.ErrorIs(t, within(t, found, "the loss to be met"), ErrSessionReset)
						acquireWithin(t, p, spec)
						answer()
						if running == 1 {
							within(t, held, "the old call")
						}
						// The monitor has then said what it has to say.
						require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
						logged(3)

						started := "INFO started " + scope + " upstream"
						inFlight := running
						if finder == "a call" {
							inFlight++
						}
						lost := fmt.Sprintf("WARN HTTP session lost; a new one is made when needed calls_in_flight=%d", inFlight)
						assert.Equal(t, []string{started, lost, started}, poolLines(logs.String()))
					})
				}
			}
		}
	}
}

func hasFrame(name string) bool {
	var stacks strings.Builder
	_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)
	return strings.Contains(stacks.String(), name)
}

func TestCallsThatFindTheSessionGoneTogetherCloseItOnce(t *testing.T) {
	var logs syncBuffer
	p, s, answer := newForgetfulPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	old := acquireWithin(t, p, heldSpec(s, ScopeShared))
	held := startCallTool(old, "hold")
	within(t, s.holding, "the call to hold")
	s.forgotten.Store(old.session.ID())
	var finders []<-chan answered
	for range 5 {
		finders = append(finders, startCallTool(old, "ping_tool"))
	}
	for _, finder := range finders {
		require.Error(t, within(t, finder, "a call that found the session gone").err)
	}
	old.fail() // a second one to close it, should only one call have got through

	answer()
	require.NoError(t, within(t, held, "the old call").err)
	require.NoError(t, p.Close(context.Background()))
	require.Eventually(t, func() bool { return !hasFrame("(*Upstream).closeSession.") }, 5*time.Second, time.Millisecond)
	assert.NotContains(t, logs.String(), "recovered from a panic")
	assert.Equal(t, 1, strings.Count(logs.String(), "HTTP session lost"))
}

// The event stream can meet the loss with no call to report it.
func TestASessionLostWithNoCallIsLogged(t *testing.T) {
	fastStream(t)
	var logs syncBuffer
	p, s, _ := newForgetfulPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	s.plain.Store(true)
	old := acquireWithin(t, p, heldSpec(s, ScopeShared))
	require.Eventually(t, func() bool { return len(poolLines(logs.String())) == 1 }, 5*time.Second, time.Millisecond)
	s.forgotten.Store(old.session.ID())
	s.CloseClientConnections() // the stream is asked for again, and refused

	within(t, old.monDone, "the connection to end")
	assert.Equal(t, []string{"INFO started shared upstream", "WARN HTTP session lost; a new one is made when needed calls_in_flight=0"},
		poolLines(logs.String()))
}

// Settings that changed take a new connection too, without waiting for the calls
// on the old one.
func TestAnHTTPServerWithChangedSettingsIsReplacedWhileACallRuns(t *testing.T) {
	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			p, s, answer := newForgetfulPool(t, Options{})
			spec := heldSpec(s, scope)
			old := acquireWithin(t, p, spec)
			held := startCallTool(old, "hold")
			within(t, s.holding, "the call to hold")

			spec.MaxInflight = 3
			require.NotSame(t, old, acquireWithin(t, p, spec))
			assert.Empty(t, held, "the old call still runs")
			answer()
			require.NoError(t, within(t, held, "the old call").err)
		})
	}
}

// A call on a connection that was replaced can find its session gone. The new
// connection is up by then, and a line about a loss would read as its loss.
func TestAReplacedConnectionIsNotReportedLost(t *testing.T) {
	for _, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			var logs syncBuffer
			p, s, answer := newForgetfulPool(t, Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			s.plain.Store(plain)
			s.loseHeld.Store(true)
			spec := heldSpec(s, ScopeShared)
			old := acquireWithin(t, p, spec)
			held := startCallTool(old, "hold")
			within(t, s.holding, "the call to hold")

			spec.MaxInflight = 3
			acquireWithin(t, p, spec)
			answer()
			require.ErrorIs(t, within(t, held, "the old call").err, ErrSessionReset)
			require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
			require.Eventually(t, func() bool { return len(poolLines(logs.String())) >= 2 }, 5*time.Second, time.Millisecond)
			assert.Equal(t, []string{"INFO started shared upstream", "INFO started shared upstream"}, poolLines(logs.String()))
		})
	}
}

// A connection made for a caller that has since given up is not kept. It never is
// in the pool, so Pool.Close knows of it only through its start, which lasts
// until the connection is closed: no other starts beside it.
func TestAConnectionThatWasNotKeptIsClosedBeforeAcquireReturns(t *testing.T) {
	var lists atomic.Int32
	deleting, release := make(chan struct{}, 2), make(chan struct{})
	server := newTestHTTPMCPServer(nil)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		switch {
		case r.Method == http.MethodDelete:
			deleting <- struct{}{}
			<-release
		case bytes.Contains(body, []byte(`"tools/list"`)):
			lists.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	ctx, giveUp := context.WithCancel(context.Background())
	defer giveUp()
	// Now is read as a connection is set up: the caller gives up then.
	var p *Pool
	var once sync.Once
	p = newTestPool(t, Options{Now: func() time.Time {
		once.Do(func() {
			giveUp()
			for !givenUp(p) {
				time.Sleep(time.Millisecond)
			}
		})
		return time.Now()
	}})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	spec := UpstreamSpec{Name: "two", Transport: TransportHTTP, URL: s.URL, Scope: ScopeSession}
	first := acquiring(ctx, t, p, "s", spec)
	within(t, deleting, "the connection to close")
	second := acquiring(context.Background(), t, p, "s", spec)
	select {
	case got := <-first:
		t.Fatalf("Acquire returned %v with its connection still closing", got.err)
	case got := <-second:
		t.Fatalf("a second connection was made (%v) with the first still closing", got.err)
	case <-time.After(200 * time.Millisecond):
	}
	free()
	require.ErrorIs(t, within(t, first, "the first Acquire").err, context.Canceled)
	require.NoError(t, within(t, second, "the second Acquire").err)
	assert.Equal(t, int32(2), lists.Load())
}

// givenUp reports that a start of session "s" has no call left that waits for it.
func givenUp(p *Pool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for ps := range p.sessionStarts["s"] {
		if ps.givenUp {
			return true
		}
	}
	return false
}

func startClose(p *Pool, limit time.Duration) <-chan error {
	out := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		out <- p.Close(ctx)
	}()
	return out
}

// Pool.Close knows of a connection that is closing in the background, though the
// pool's maps hold another one by then.
func TestCloseWaitsForAReplacedConnection(t *testing.T) {
	replaced := func(t *testing.T) (*Pool, *forgetfulServer, func(), *Upstream, <-chan answered) {
		t.Helper()
		p, s, answer := newForgetfulPool(t, Options{})
		spec, old, held, finder := loseSessionUnderACall(t, p, s, ScopeShared)
		acquireWithin(t, p, spec)
		require.ErrorIs(t, within(t, finder, "the call that found the session gone").err, ErrSessionReset)
		return p, s, answer, old, held
	}

	t.Run("its call finishes within the limit", func(t *testing.T) {
		p, _, answer, old, held := replaced(t)
		closed := startClose(p, time.Minute)
		within(t, old.gate.stop, "Close to reach the old connection")
		assert.Empty(t, closed)

		answer()
		require.NoError(t, within(t, held, "the old call").err)
		require.NoError(t, within(t, closed, "Close"))
		assert.True(t, old.quiet())
		requireNoLeak(t)
	})

	t.Run("its call is cancelled past the limit", func(t *testing.T) {
		p, _, _, old, held := replaced(t)

		require.NoError(t, within(t, startClose(p, 100*time.Millisecond), "Close"))
		require.ErrorIs(t, within(t, held, "the old call").err, ErrPoolClosed)
		assert.True(t, old.quiet())
		requireNoLeak(t)
	})

	t.Run("it is named if it does not end", func(t *testing.T) {
		p, s, _, old, held := replaced(t)
		s.hangDelete.Store(true)

		err := within(t, startClose(p, 100*time.Millisecond), "Close")
		require.ErrorIs(t, err, ErrNotClosed)
		require.ErrorContains(t, err, "not closed in time: held")
		require.Error(t, within(t, held, "the old call").err)
		require.Eventually(t, old.quiet, 5*time.Second, time.Millisecond)
		requireNoLeak(t)
	})
}

// A plain 404 ends the connection with the other call on it still waiting for
// the server. Close waits for that call too.
func TestCloseWaitsForACallOnABrokenConnection(t *testing.T) {
	broken := func(t *testing.T, scope string) (*Pool, func(), <-chan answered) {
		t.Helper()
		p, s, answer := newForgetfulPool(t, Options{})
		s.plain.Store(true)
		spec, old, held, finder := loseSessionUnderACall(t, p, s, scope)
		require.ErrorIs(t, within(t, finder, "the call that found the session gone").err, ErrSessionReset)
		// The connection ends on its own and leaves the pool without being closed.
		within(t, old.monDone, "the connection to end")
		within(t, old.sessionClosed, "the session to close")
		// A start drops what has ended from the connections Close waits for.
		acquireWithin(t, p, spec)
		return p, answer, held
	}

	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope+"/its call finishes within the limit", func(t *testing.T) {
			p, answer, held := broken(t, scope)
			closed := startClose(p, time.Minute)
			select {
			case err := <-closed:
				t.Fatalf("Close returned %v while a call ran", err)
			case <-time.After(200 * time.Millisecond):
			}

			answer()
			require.ErrorIs(t, within(t, held, "the old call").err, ErrSessionReset)
			require.NoError(t, within(t, closed, "Close"))
			requireNoLeak(t)
		})

		t.Run(scope+"/its call is cancelled past the limit", func(t *testing.T) {
			p, _, held := broken(t, scope)

			require.NoError(t, within(t, startClose(p, 100*time.Millisecond), "Close"))
			require.ErrorIs(t, within(t, held, "the old call").err, ErrPoolClosed)
			requireNoLeak(t)
		})
	}
}

// Another connection starting at that moment would drop a quiet one, and Close
// would not know of the close still to run.
func TestAReplacedConnectionIsNotQuietBeforeItsCloseBegins(t *testing.T) {
	// With one processor the close does not begin until this goroutine waits.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	p, s, _ := newForgetfulPool(t, Options{})
	u := acquireWithin(t, p, UpstreamSpec{Name: "held", Transport: TransportHTTP, URL: s.URL, Scope: ScopeShared})
	require.NoError(t, u.session.Close())
	<-u.monDone
	require.True(t, u.quiet(), "nothing but the close can keep it")

	u.retire()
	assert.False(t, u.quiet())
	require.Eventually(t, u.quiet, 5*time.Second, time.Millisecond)
}

// Two processes of one command server can fight over files or ports.
func TestACommandServerEndsBeforeItsReplacementStarts(t *testing.T) {
	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: time.Second})
			dir := t.TempDir()
			// The held call is never answered: it ends with its process.
			answer, begin, starts := filepath.Join(dir, "answer"), filepath.Join(dir, "begin"), filepath.Join(dir, "starts")
			exists := func(path string) func() bool {
				return func() bool {
					_, err := os.Stat(path)
					return err == nil
				}
			}
			old := acquireWithin(t, p, mockSpec(t, "one", scope, "slow"))
			held := make(chan error, 1)
			go func() {
				_, err := old.CallTool(context.Background(), "sleep", json.RawMessage(fmt.Sprintf(`{"until":%q}`, answer)))
				held <- err
			}()
			require.Eventually(t, exists(answer+".entered"), 5*time.Second, time.Millisecond)

			// The replacement notes that it has started, then waits to go on.
			spec := mockSpec(t, "one", scope, "normal", "--starts-file", starts, "--start-after", begin)
			replaced := make(chan error, 1)
			go func() {
				_, err := p.Acquire(context.Background(), "s", "", spec)
				replaced <- err
			}()
			require.Eventually(t, exists(starts), 10*time.Second, time.Millisecond)

			assert.True(t, testutil.ProcessGone(old.pgid), "the old process still runs beside the new one")
			require.NoError(t, os.WriteFile(begin, nil, 0o600))
			require.NoError(t, within(t, replaced, "the replacement"))
			require.Error(t, within(t, held, "the old call"))
		})
	}
}
