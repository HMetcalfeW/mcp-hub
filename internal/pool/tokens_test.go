package pool

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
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
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// replaced is a source whose first token the server no longer takes.
type replaced struct {
	mu       sync.Mutex
	token    string
	refusals []int
}

func (s *replaced) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token, nil
}

func (s *replaced) Rejected(_ context.Context, _ string, r auth.Rejection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.token, s.refusals = "second", append(s.refusals, r.Status)
	return nil
}

func TestTokensOptionGivesAServersToken(t *testing.T) {
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer second" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	source := &replaced{token: "first"}
	var asked []string
	p := newTestPool(t, Options{Tokens: func(spec UpstreamSpec) auth.TokenSource {
		asked = append(asked, spec.Name)
		return source
	}})

	_, err := p.Acquire(t.Context(), "", "", bearerSpec(ts.URL))
	require.NoError(t, err)

	assert.Equal(t, []string{"srv"}, asked)
	source.mu.Lock()
	defer source.mu.Unlock()
	assert.Equal(t, []int{http.StatusUnauthorized}, source.refusals)
}

// The line about a stream that a server refuses names the variable to look at.
func TestARefusedEventStreamNamesTheVariable(t *testing.T) {
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if r.Method == http.MethodGet || bytes.Contains(body, []byte(`"subscriptions/listen"`)) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	var logs lockedBuffer
	p := newTestPool(t, Options{
		Logger:    slog.New(slog.NewTextHandler(&logs, nil)),
		EnvLookup: func(string) (string, bool) { return "tok", true },
		Events:    &UpstreamEventCallbacks{OnToolListChanged: func(string, string) {}},
	})

	_, err := p.Acquire(t.Context(), "", "", bearerSpec(ts.URL))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "event stream not received") },
		5*time.Second, 10*time.Millisecond)
	assert.Contains(t, logs.String(), "TOK")
	assert.NotContains(t, logs.String(), "reason=Unauthorized")
}

// fixedToken is a source with one token, which no refusal changes.
type fixedToken string

func (s fixedToken) Token(context.Context) (string, error) { return string(s), nil }

func (fixedToken) Rejected(context.Context, string, auth.Rejection) error { return nil }

// oauthTokens gives source to servers with auth "oauth" and leaves the others to
// the pool.
func oauthTokens(opts Options, source auth.TokenSource) func(UpstreamSpec) auth.TokenSource {
	return func(spec UpstreamSpec) auth.TokenSource {
		if spec.Auth == AuthOAuth {
			return source
		}
		return opts.DefaultTokens(spec)
	}
}

// What a server answers a token with that it does not take.
func TestBearerTransportRefusals(t *testing.T) {
	spec := bearerSpec("https://api.example.com/mcp")
	answered := func(t *testing.T, resp *http.Response, sendErr error) error {
		t.Helper()
		base := testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) { return resp, sendErr })
		source := auth.EnvTokens{Server: spec.Name, Variable: "TOK", Lookup: func(string) (string, bool) { return "tok", true }}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, spec.URL, nil)
		require.NoError(t, err)
		got, err := tokenTransport(spec.URL, source, base, newHTTPStatusObserver(spec, nil)).RoundTrip(req)
		if got != nil && got.Body != nil {
			_ = got.Body.Close()
		}
		assert.Nil(t, got)
		return err
	}

	for name, tc := range map[string]struct {
		status    int
		challenge string
		want      error
	}{
		"401":                    {status: http.StatusUnauthorized, want: auth.ErrAuthRequired},
		"403":                    {status: http.StatusForbidden, want: auth.ErrForbidden},
		"403 insufficient_scope": {status: http.StatusForbidden, challenge: `Bearer error="insufficient_scope"`, want: auth.ErrAuthRequired},
	} {
		t.Run(name, func(t *testing.T) {
			header := http.Header{}
			header.Set("WWW-Authenticate", tc.challenge)
			body := testutil.NewTrackingReadCloser("error body")
			err := answered(t, &http.Response{StatusCode: tc.status, Header: header, Body: body}, nil)
			require.ErrorIs(t, err, tc.want)
			assert.True(t, body.Closed())
			assert.Equal(t, int64(len("error body")), body.BytesRead())
		})
	}

	t.Run("no body", func(t *testing.T) {
		require.Error(t, answered(t, &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}}, nil))
	})

	t.Run("a large body is read up to a bound", func(t *testing.T) {
		body := testutil.NewTrackingReadCloser(string(bytes.Repeat([]byte("a"), 128<<10)))
		require.Error(t, answered(t, &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: body}, nil))
		assert.True(t, body.Closed())
		assert.Equal(t, netutil.DefaultMaxDrainBytes, body.BytesRead())
	})

	t.Run("a failed send", func(t *testing.T) {
		reset := errors.New("connection reset")
		require.ErrorIs(t, answered(t, nil, reset), reset)
	})
}

func TestErrorsNameAServerByItsLabel(t *testing.T) {
	refused := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	for name, tc := range map[string]struct {
		spec UpstreamSpec
		want string
	}{
		"no token": {
			UpstreamSpec{Transport: TransportHTTP, URL: refused.URL, Auth: AuthBearer, AuthEnv: "TOK"},
			`server "s": environment variable TOK is not set`,
		},
		"HTTP server":        {UpstreamSpec{Transport: TransportHTTP, URL: refused.URL}, "connect HTTP upstream s"},
		"no such command":    {UpstreamSpec{Command: "/nonexistent/server"}, "start upstream s"},
		"command that stops": {UpstreamSpec{Command: os.Args[0], Args: []string{"-test.run=^$"}}, "connect upstream s"},
	} {
		t.Run(name, func(t *testing.T) {
			tc.spec.Name, tc.spec.Label, tc.spec.Scope = "key", "s", ScopeShared
			_, err := newTestPool(t, Options{EnvLookup: func(string) (string, bool) { return "", false }}).
				Acquire(t.Context(), "", "", tc.spec)
			require.ErrorContains(t, err, tc.want)
			assert.NotContains(t, err.Error(), "key")
		})
	}
}

// Nobody waits for the end of a session, and the event stream is asked for again
// for as long as the connection lasts: a server that refuses their token spends
// no refresh token.
func TestARefusedStreamOrSessionEndSpendsNoRefreshToken(t *testing.T) {
	const refreshes, signIn = "the next call refreshes the token, or says to sign in", "hub login"
	for name, tc := range map[string]struct {
		status               int
		challenge, says, not string
	}{
		"401":                    {http.StatusUnauthorized, "", "HTTP 401 Unauthorized; " + refreshes, signIn},
		"403 insufficient_scope": {http.StatusForbidden, `Bearer error="insufficient_scope"`, signIn, refreshes},
	} {
		t.Run(name, func(t *testing.T) {
			defer requireNoLeak(t)
			fastStream(t)
			handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return newTestHTTPMCPServer(nil) }, nil)
			var asked, gets, deletes atomic.Int32
			refuse := func(w http.ResponseWriter, seen *atomic.Int32) {
				seen.Add(1)
				w.Header().Set("WWW-Authenticate", tc.challenge)
				w.WriteHeader(tc.status)
			}
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/token":
					asked.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"access_token":"new","refresh_token":"r","token_type":"Bearer","expires_in":3600}`)
				case r.Method == http.MethodGet:
					refuse(w, &gets)
				case r.Method == http.MethodDelete:
					refuse(w, &deletes)
				default:
					handler.ServeHTTP(w, r)
				}
			}))
			store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
			require.NoError(t, store.Put(auth.TokenRecord{
				Server: "srv", Endpoint: ts.URL + "/mcp", ClientID: "c", TokenURL: ts.URL + "/token",
				Token:     &oauth2.Token{AccessToken: "first", RefreshToken: "r", Expiry: time.Now().Add(time.Hour)},
				UpdatedAt: time.Now().Add(-2 * time.Minute), // old enough to be refreshed
			}))
			var logs lockedBuffer
			p := New(Options{TokenStore: store, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			_, err := p.Acquire(t.Context(), "", "", UpstreamSpec{
				Name: "srv", Transport: TransportHTTP, URL: ts.URL + "/mcp", Auth: AuthOAuth,
			})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return gets.Load() >= 5 }, 5*time.Second, 10*time.Millisecond)
			err = p.Close(context.Background())
			require.ErrorIs(t, err, auth.ErrAuthRequired, "the DELETE is refused")
			for _, said := range []string{logs.String(), err.Error()} {
				assert.Contains(t, said, tc.says)
				assert.NotContains(t, said, tc.not)
			}

			assert.EqualValues(t, 1, deletes.Load())
			assert.Zero(t, asked.Load(), "requests to the token endpoint")
		})
	}
}
