package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// forgetful is a server that can forget the sessions it knows. A request naming a forgotten one gets
// refuse, and so does every call of the tool "bad", and every list read while badList is set. Its
// tools count their runs.
type forgetful struct {
	*hubtest.Server
	runs, sessions, pings atomic.Int64
	known, gone           sync.Map // session IDs
	badList               atomic.Bool
	release               chan struct{} // ends the calls of the tool "hold"
}

func newForgetful(t *testing.T, refuse http.HandlerFunc) *forgetful {
	t.Helper()
	f := &forgetful{release: make(chan struct{})}
	tool := func(name string) hubtest.Tool {
		return hubtest.Tool{Definition: &mcp.Tool{Name: name}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			f.runs.Add(1)
			if name == "hold" {
				<-f.release
			}
			return &mcp.CallToolResult{}, nil
		}}
	}
	f.Server = hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{tool("t"), tool("hold"), tool("bad")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			var msg struct {
				Method string
				Params struct{ Name string }
			}
			_ = json.Unmarshal(body, &msg)
			switch msg.Method {
			case "initialize":
				f.sessions.Add(1)
			case "ping":
				f.pings.Add(1)
			}
			session := r.Header.Get("Mcp-Session-Id")
			if session == "" {
				return false
			}
			_, gone := f.gone.Load(session)
			if gone || msg.Params.Name == "bad" || (msg.Method == "tools/list" && f.badList.Load()) {
				refuse(w, r)
				return true
			}
			f.known.Store(session, true)
			return false
		},
	})
	return f
}

func (f *forgetful) forget() {
	f.known.Range(func(session, _ any) bool {
		f.gone.Store(session, true)
		return true
	})
}

func status(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

// badRequest is a 400 with a JSON-RPC error. id is its "id" member as written; "own" is the
// request's, and "" leaves the member out.
func badRequest(id string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var msg struct{ ID json.RawMessage }
		_ = json.NewDecoder(r.Body).Decode(&msg)
		member := `"id":` + id + `,`
		switch id {
		case "own":
			member = `"id":` + string(msg.ID) + `,`
		case "":
			member = ""
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0",`+member+`"error":{"code":-32600,"message":"Bad Request"}}`)
	}
}

func runTool(t *testing.T, h *hub.Hub, tool string) error {
	t.Helper()
	_, err := call(t, h, "fake__"+tool, "")
	return err
}

// The other calls learn of a lost session from the connection, not from the server: theirs were not
// sent, so each is made once on the new one.
func TestCallsAtOnceSurviveALostSession(t *testing.T) {
	for range 20 {
		f := newForgetful(t, status(http.StatusNotFound))
		h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
		require.NoError(t, runTool(t, h, "t"))
		f.forget()

		var wg sync.WaitGroup
		errs := make([]error, 6)
		for i := range errs {
			wg.Go(func() { _, errs[i] = h.Call(t.Context(), hub.CallRequest{ID: "fake__t"}) })
		}
		wg.Wait()

		for _, err := range errs {
			require.NoError(t, err)
		}
		require.EqualValues(t, 7, f.runs.Load())
	}
}

// go-sdk ends a connection over a status that answers nothing, and is some time about it while
// another call runs on it. A call made then never leaves.
func TestACallOnAConnectionThatIsEndingIsSentOnANewOne(t *testing.T) {
	deleted := make(chan struct{})
	var once sync.Once
	f := newForgetful(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			once.Do(func() { close(deleted) })
			time.Sleep(300 * time.Millisecond)
		}
		w.WriteHeader(http.StatusBadRequest)
	})
	h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
	release := sync.OnceFunc(func() { close(f.release) })
	t.Cleanup(release) // a test that fails leaves a call held
	require.NoError(t, runTool(t, h, "t"))
	held, first := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__hold"})
		held <- err
	}()
	require.Eventually(t, func() bool { return f.runs.Load() == 2 }, 5*time.Second, time.Millisecond)
	f.forget()
	go func() {
		_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__t"})
		first <- err
	}()
	<-deleted // go-sdk is ending the session

	require.NoError(t, runTool(t, h, "t"))
	require.EqualValues(t, 3, f.runs.Load())
	require.ErrorContains(t, <-first, "it may have run")
	release()
	require.Error(t, <-held)
	require.EqualValues(t, 3, f.runs.Load()) // what had left is not made again
}

// A load that began on the connection before it lost the session gives that one back: to a call that
// was refused there, and to one that was still being decided.
func TestALoadFromBeforeTheLossIsNotTakenForANewConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var runs atomic.Int64
		tool := func(name string) hubtest.Tool {
			return hubtest.Tool{Definition: &mcp.Tool{Name: name}, Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				runs.Add(1)
				return &mcp.CallToolResult{}, nil
			}}
		}
		var holdCall, holdLoad, wait atomic.Bool
		lose, finishLoad, decide := make(chan struct{}), make(chan struct{}), make(chan struct{})
		server := hubtest.NewServer(t, hubtest.ServerOptions{
			Tools: []hubtest.Tool{tool("t")},
			Intercept: func(w http.ResponseWriter, r *http.Request) bool {
				body, _ := io.ReadAll(r.Body)
				if bytes.Contains(body, []byte(`"tools/call"`)) && holdCall.CompareAndSwap(true, false) {
					<-lose
					w.WriteHeader(http.StatusNotFound)
					return true
				}
				return false
			},
		})
		h := newHub(t, hub.Options{
			Limits: hub.Limits{Tools: 1, Fresh: time.Minute, Decide: time.Hour},
			Policy: func(ctx context.Context, c hub.PolicyCall) hub.Verdict {
				if wait.CompareAndSwap(true, false) {
					<-decide
				}
				return allow(ctx, c)
			},
			// A load says that it leaves tools out before it is done.
			Log: func(_ hub.Level, msg string, _ ...any) {
				if strings.HasPrefix(msg, "tools left out") && holdLoad.CompareAndSwap(true, false) {
					<-finishLoad
				}
			},
		}, fake(server))
		_, err := call(t, h, "fake__t", "")
		require.NoError(t, err)
		start := func() chan error {
			done := make(chan error, 1)
			go func() {
				_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__t"})
				done <- err
			}()
			synctest.Wait()
			return done
		}

		wait.Store(true)
		undecided := start()
		holdCall.Store(true)
		refused := start() // at the server
		time.Sleep(2 * time.Minute)
		server.SetTools(tool("t"), tool("u"))
		holdLoad.Store(true)
		looked := make(chan error, 1)
		go func() {
			_, err := h.Tool(t.Context(), "fake__t")
			looked <- err
		}()
		synctest.Wait()
		require.False(t, holdLoad.Load(), "no load is held")
		close(lose)
		synctest.Wait()
		close(decide)
		synctest.Wait()
		close(finishLoad)

		require.NoError(t, <-refused)
		require.NoError(t, <-undecided)
		require.NoError(t, <-looked)
		require.EqualValues(t, 3, runs.Load())
	})
}

// A server that loses every session gets a call twice, not for as long as the call may take.
func TestACallHasOneMoreTry(t *testing.T) {
	var calls atomic.Int64
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{named("t", "")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			if !bytes.Contains(body, []byte(`"tools/call"`)) || calls.Add(1) > 2 {
				return false // a third try would run, and the call succeed
			}
			w.WriteHeader(http.StatusNotFound)
			return true
		},
	})
	h := newHub(t, hub.Options{Policy: allow}, fake(server))

	_, err := call(t, h, "fake__t", "")

	require.ErrorContains(t, err, "it lost the session")
	require.EqualValues(t, 2, calls.Load())
}

// What the caller is told of a call that was sent again is what became of the second try.
func TestACallSentAgainIsReportedByItsSecondTry(t *testing.T) {
	var calls atomic.Int64
	server := hubtest.NewServer(t, hubtest.ServerOptions{
		Tools: []hubtest.Tool{named("t", "")},
		Intercept: func(w http.ResponseWriter, r *http.Request) bool {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if !bytes.Contains(body, []byte(`"tools/call"`)) {
				return false
			}
			if calls.Add(1) == 1 {
				w.WriteHeader(http.StatusNotFound) // the session is lost: nothing ran
			} else {
				w.WriteHeader(http.StatusInternalServerError) // it may have run
			}
			return true
		},
	})
	h := newHub(t, hub.Options{Policy: allow}, fake(server))

	_, err := call(t, h, "fake__t", "")

	var failed *hub.CallError
	require.ErrorAs(t, err, &failed)
	require.True(t, failed.Sent)
	require.EqualValues(t, 2, calls.Load())
}

// Some servers refuse a session they forgot with an error whose ID is no request's.
func TestASessionRefusedWithAnErrorForNoRequestIsStartedAgain(t *testing.T) {
	for name, id := range map[string]string{
		"another text":   `"server-error"`,
		"another number": `999999`,
		"null":           `null`,
		"none":           "",
	} {
		t.Run(name, func(t *testing.T) {
			f := newForgetful(t, badRequest(id))
			h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
			require.NoError(t, runTool(t, h, "t"))
			f.forget()

			require.ErrorContains(t, runTool(t, h, "t"), "it may have run")

			require.NoError(t, runTool(t, h, "t"))
			require.EqualValues(t, 2, f.runs.Load())
			require.EqualValues(t, 2, f.sessions.Load())
		})
	}
}

// A connection that is not over is not opened again for what failed on it without leaving: a call
// that found the server unreachable, or a list read that the server refused.
func TestNothingIsMadeAgainWhileTheConnectionStays(t *testing.T) {
	t.Run("a call", func(t *testing.T) {
		var calls, readsAfter atomic.Int64
		server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("t", "")}})
		s := fake(server)
		s.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				switch {
				case bytes.Contains(body, []byte(`"tools/call"`)):
					calls.Add(1)
					nextTick() // or a connection taken now reads no list
					return nil, &net.OpError{Op: "dial", Err: errors.New("unreachable")}
				case bytes.Contains(body, []byte(`"tools/list"`)) && calls.Load() > 0:
					readsAfter.Add(1)
				}
			}
			return server.Transport().RoundTrip(r)
		})
		// The list is read again at every use of a connection.
		h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Fresh: time.Nanosecond}}, s)

		_, err := call(t, h, "fake__t", "")

		require.ErrorContains(t, err, "it cannot be reached")
		require.EqualValues(t, 1, calls.Load())
		require.Zero(t, readsAfter.Load())
	})
	t.Run("a list read", func(t *testing.T) {
		var refusing atomic.Bool
		var reads atomic.Int64
		server := hubtest.NewServer(t, hubtest.ServerOptions{
			Tools: []hubtest.Tool{named("t", "")},
			Intercept: func(w http.ResponseWriter, r *http.Request) bool {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				if !bytes.Contains(body, []byte(`"tools/list"`)) {
					return false
				}
				nextTick() // or the list is not old at its next use
				// A call reads the list as it looks the tool up and as it takes the connection, and then
				// once more before the request: that one is refused.
				if !refusing.Load() || reads.Add(1) < 3 {
					return false
				}
				var msg struct{ ID json.RawMessage }
				_ = json.Unmarshal(body, &msg)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"error":{"code":-32603,"message":"no"}}`)
				return true
			},
		})
		h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Fresh: time.Nanosecond}}, fake(server))
		_, err := call(t, h, "fake__t", "")
		require.NoError(t, err)
		refusing.Store(true)
		nextTick()

		_, err = call(t, h, "fake__t", "")

		require.ErrorContains(t, err, "call fake__t")
		require.EqualValues(t, 3, reads.Load())
	})
}

// A ping that is answered in any other way says nothing of the session.
func TestOnlyTheSameRefusalOfThePingEndsTheSession(t *testing.T) {
	refuse := badRequest(`"server-error"`)
	f := newForgetful(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"ping"`)) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":"server-error","error":{"code":-32603,"message":"busy"}}`)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		refuse(w, r)
	})
	h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
	require.NoError(t, runTool(t, h, "t"))
	f.forget()

	require.Error(t, runTool(t, h, "t"))
	require.Error(t, runTool(t, h, "t"))

	require.EqualValues(t, 1, f.sessions.Load())
	require.EqualValues(t, 2, f.pings.Load())
}

// Where a list read meets the refusal, nothing of the call has left: it runs at once.
func TestASessionRefusedToAListReadIsStartedAgain(t *testing.T) {
	f := newForgetful(t, badRequest(`"server-error"`))
	h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Fresh: time.Nanosecond}}, fake(f.Server))
	require.NoError(t, runTool(t, h, "t"))
	f.forget()
	nextTick()

	require.NoError(t, runTool(t, h, "t"))
	require.EqualValues(t, 2, f.runs.Load())
	require.EqualValues(t, 2, f.sessions.Load())
}

// A live session may get the same answer to one bad request. It is kept, with the calls on it, where
// a ping on it is answered. An error with the request's own ID asks for no ping.
func TestALiveSessionIsKeptOverOneBadRequest(t *testing.T) {
	for name, c := range map[string]struct {
		id    string
		pings int64
	}{
		"an error for no request": {`"server-error"`, 1},
		"an error for this one":   {"own", 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newForgetful(t, badRequest(c.id))
				h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
				release := sync.OnceFunc(func() { close(f.release) })
				t.Cleanup(release) // a test that fails leaves a call held
				require.NoError(t, runTool(t, h, "t"))
				held := make(chan error, 1)
				go func() {
					_, err := h.Call(t.Context(), hub.CallRequest{ID: "fake__hold"})
					held <- err
				}()
				synctest.Wait()

				err := runTool(t, h, "bad")
				require.ErrorContains(t, err, "it may have run")
				var failed *hub.ServerError
				require.ErrorAs(t, err, &failed)
				require.Equal(t, http.StatusBadRequest, failed.HTTPStatus) // the call's own, not the ping's

				require.NoError(t, runTool(t, h, "t"))
				release()
				require.NoError(t, <-held)
				require.EqualValues(t, 3, f.runs.Load())
				require.EqualValues(t, 1, f.sessions.Load())
				require.Equal(t, c.pings, f.pings.Load())
			})
		})
	}
}

// The failure says what the request met, not what the ping that followed it met.
func TestARefusedListReadKeepsItsOwnStatus(t *testing.T) {
	f := newForgetful(t, badRequest(`"server-error"`))
	h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
	require.NoError(t, runTool(t, h, "t"))
	f.badList.Store(true)

	_, err := h.Tool(t.Context(), "fake__other") // a name the list does not hold has it read again

	var failed *hub.ServerError
	require.ErrorAs(t, err, &failed)
	require.Equal(t, http.StatusBadRequest, failed.HTTPStatus)
	require.EqualValues(t, 1, f.pings.Load())
}

// Only the status of that answer is needed: a server may leave the stream it answers on open.
func TestAPingAnsweredOnAStreamLeftOpenHoldsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refuse := badRequest(`"server-error"`)
		f := newForgetful(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if bytes.Contains(body, []byte(`"ping"`)) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			refuse(w, r)
		})
		h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
		require.NoError(t, runTool(t, h, "t"))
		f.forget()
		start := time.Now()

		require.ErrorContains(t, runTool(t, h, "t"), "it may have run")

		require.Zero(t, time.Since(start))
		require.EqualValues(t, 1, f.pings.Load())
	})
}

// The request waits for the ping, so the ping ends where the call is given up.
func TestACallGivenUpIsNotHeldByThePing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refuse := badRequest(`"server-error"`)
		f := newForgetful(t, func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if bytes.Contains(body, []byte(`"ping"`)) {
				<-r.Context().Done() // no answer
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			refuse(w, r)
		})
		h := newHub(t, hub.Options{Policy: allow}, fake(f.Server))
		require.NoError(t, runTool(t, h, "t"))
		f.forget()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()

		_, err := h.Call(ctx, hub.CallRequest{ID: "fake__t"})

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, time.Second, time.Since(start))
	})
}
