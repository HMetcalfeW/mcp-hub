package daemon

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// A server that refuses a token with time left, seen at the HTTP API.

const refreshedAfterARefusal = `"msg":"the server refused the access token; it has been refreshed"`

// httpTransports says, for each HTTP transport, whether the server has only the
// older one.
var httpTransports = map[string]bool{"streamable": false, "older SSE": true}

// startOverTransport is a server that takes "first", and a door to it.
func startOverTransport(t *testing.T, older bool) (*tokenedServer, *tokenDoor) {
	t.Helper()
	srv := startTokenedServer(t, "first")
	srv.older = older
	return srv, startTokenDoor(t, oauthServer(srv.url), pool.Options{})
}

// agedRecord is a sign-in of two minutes ago whose access token, "first", has
// time left: one that a refusal can have refreshed.
func (s *tokenedServer) agedRecord() auth.TokenRecord {
	rec := s.record("first", time.Now().Add(time.Hour))
	rec.UpdatedAt = time.Now().Add(-2 * time.Minute)
	return rec
}

// requireRefreshed checks that the one token request brought the token the
// server now has, and that nobody was told to sign in.
func requireRefreshed(t *testing.T, srv *tokenedServer, d *tokenDoor) {
	t.Helper()
	assert.EqualValues(t, 1, srv.asked.Load(), "token requests")
	assert.Equal(t, "Bearer renewed-1", srv.last(http.MethodPost))
	assert.Equal(t, "running", d.state(t))
	stored, err := d.store.Get("s")
	require.NoError(t, err)
	assert.Equal(t, "renewed-1", stored.Token.AccessToken)
	lines := d.lines.calls(t)
	assert.Equal(t, "ok", lines[len(lines)-1]["outcome"])
	assert.Equal(t, 1, strings.Count(d.lines.text(), refreshedAfterARefusal))
	assert.NotContains(t, d.lines.text(), "renewed-1")
	assert.NotContains(t, d.lines.text(), "Bearer ")
	assert.NotContains(t, d.lines.text(), StateAuthRequired)
	assert.NotContains(t, d.lines.text(), "sign_in_required")
}

func TestTokenRevokedDuringASessionIsRefreshed(t *testing.T) {
	t.Parallel()
	for name, older := range httpTransports {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, d := startOverTransport(t, older)
			require.NoError(t, d.store.Put(srv.agedRecord()))
			require.NoError(t, d.call(t.Context()))

			srv.takes("revoked")
			require.NoError(t, d.call(t.Context()), "the call is sent again with a new token")

			requireRefreshed(t, srv, d)
		})
	}
}

func TestTokenRevokedBeforeTheConnectionIsRefreshed(t *testing.T) {
	t.Parallel()
	for name, older := range httpTransports {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, d := startOverTransport(t, older)
			require.NoError(t, d.store.Put(srv.agedRecord()))
			srv.takes("revoked")

			require.NoError(t, d.call(t.Context()))

			requireRefreshed(t, srv, d)
		})
	}
}

func TestServerThatRefusesEveryTokenCostsOneRefresh(t *testing.T) {
	t.Parallel()
	for name, older := range httpTransports {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, d := startOverTransport(t, older)
			require.NoError(t, d.store.Put(srv.agedRecord()))
			require.NoError(t, d.call(t.Context()))
			srv.never = true
			srv.takes("another")

			for range 3 {
				answer, line := d.refused(t)
				assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
				assert.Contains(t, answer.Message, "run `hub login s`")
				assert.Equal(t, "sign_in_required", line["outcome"])
			}

			assert.EqualValues(t, 1, srv.asked.Load(), "token requests")
			assert.Equal(t, StateAuthRequired, d.state(t))
		})
	}
}

// A new token has the same scope, so a 403 that asks for more is left to the
// person.
func TestTokenRefusedForItsScopeIsNotRefreshed(t *testing.T) {
	t.Parallel()
	for name, older := range httpTransports {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv, d := startOverTransport(t, older)
			require.NoError(t, d.store.Put(srv.agedRecord()))
			require.NoError(t, d.call(t.Context()))
			srv.refuses(http.StatusForbidden, `Bearer error="insufficient_scope"`)
			srv.takes("another")

			answer, _ := d.refused(t)

			assert.Equal(t, http.StatusUnauthorized, answer.StatusCode)
			assert.Contains(t, answer.Message, "insufficient_scope")
			assert.Zero(t, srv.asked.Load())
		})
	}
}

// What a refusal is answered with when the refresh token is no help.
func TestRefusedTokenThatCannotBeRefreshed(t *testing.T) {
	t.Parallel()
	const refused = "upstream server returned HTTP 401 Unauthorized; run `hub login s`"
	for name, tc := range map[string]struct {
		status        int // of the token endpoint's answer
		body          string
		change        func(*auth.TokenRecord)
		answered      int // of the call
		first, second string
		state         string
		asked         int // token requests of the two calls
		stored        bool
		cause         any    // in the call log
		logged        string // why the token was not refreshed, where the answer does not say
	}{
		"no refresh token": {
			change:   func(rec *auth.TokenRecord) { rec.Token.RefreshToken = "" },
			answered: http.StatusUnauthorized, first: refused, second: refused, state: StateAuthRequired, stored: true,
			cause: "sign_in",
		},
		"503": {
			status: http.StatusServiceUnavailable, answered: http.StatusBadGateway,
			first:  `refresh token for server "s": token endpoint answered HTTP 503`,
			second: `refresh token for server "s": token endpoint answered HTTP 503`,
			state:  "running", asked: 2, stored: true,
		},
		"invalid_grant": {
			status: http.StatusBadRequest, body: `{"error":"invalid_grant"}`, answered: http.StatusUnauthorized,
			first: refused, second: "no stored OAuth token; run `hub login s`", state: StateAuthRequired, asked: 1,
			cause: "sign_in", logged: "token refresh failed (invalid_grant)",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := startTokenedServer(t, "first")
			d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
			record := srv.agedRecord()
			if tc.change != nil {
				tc.change(&record)
			}
			require.NoError(t, d.store.Put(record))
			require.NoError(t, d.call(t.Context()))
			srv.denies(tc.status, tc.body)
			srv.takes("another")

			for _, want := range []string{tc.first, tc.second} {
				answer, line := d.refused(t)
				assert.Equal(t, tc.answered, answer.StatusCode)
				assert.Contains(t, answer.Message, want)
				assert.Equal(t, false, line["sent"])
				assert.Equal(t, tc.cause, line["cause"])
				assert.Equal(t, tc.state, d.state(t))
			}
			if tc.logged != "" {
				assert.Equal(t, 1, strings.Count(d.lines.text(), tc.logged))
			}
			assert.EqualValues(t, tc.asked, srv.asked.Load())
			stored, err := d.store.Get("s")
			if !tc.stored {
				require.ErrorIs(t, err, auth.ErrTokenNotFound)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "first", stored.Token.AccessToken)
		})
	}
}

func TestCallGivenUpWhileARefusedTokenIsRefreshed(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.agedRecord()))
	require.NoError(t, d.call(t.Context()))

	srv.takes("revoked")
	release := srv.hold(t)
	d.givenUp(t, func() {
		select {
		case <-srv.entered:
		case <-time.After(10 * time.Second):
			assert.Fail(t, "no token request")
		}
	})
	require.Eventually(t, func() bool { return len(d.lines.calls(t)) == 1 }, 10*time.Second, 5*time.Millisecond)
	release()
	require.Eventually(t, func() bool { return len(d.lines.calls(t)) == 2 }, 10*time.Second, 5*time.Millisecond)
	assert.Equal(t, "cancelled", d.lines.calls(t)[1]["outcome"])

	// The token request was finished and saved.
	require.NoError(t, d.call(t.Context()))
	assert.EqualValues(t, 1, srv.asked.Load())
	stored, err := d.store.Get("s")
	require.NoError(t, err)
	assert.Equal(t, "renewed-1", stored.Token.AccessToken)
}

// The stream alone refreshes nothing: the next call does, and the stream comes
// back with the new token.
func TestStreamCutByARevocationComesBackAfterTheNextCall(t *testing.T) {
	t.Parallel()
	srv := startTokenedServer(t, "first")
	d := startTokenDoor(t, oauthServer(srv.url), pool.Options{})
	require.NoError(t, d.store.Put(srv.agedRecord()))
	require.NoError(t, d.call(t.Context()))
	require.Eventually(t, func() bool { return srv.last(http.MethodGet) == "Bearer first" }, 10*time.Second, 5*time.Millisecond)

	refused := make(chan struct{}, 1)
	srv.mu.Lock()
	srv.want = "revoked"
	srv.onRefused = func() {
		select {
		case refused <- struct{}{}:
		default:
		}
	}
	srv.mu.Unlock()
	srv.drop <- struct{}{}
	select {
	case <-refused:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream is not asked for again")
	}
	require.Never(t, func() bool { return srv.asked.Load() > 0 }, 500*time.Millisecond, 10*time.Millisecond,
		"the stream spends the refresh token")
	assert.Equal(t, "running", d.state(t))

	require.NoError(t, d.call(t.Context()))
	requireRefreshed(t, srv, d)
	require.Eventually(t, func() bool { return srv.last(http.MethodGet) == "Bearer renewed-1" }, 20*time.Second, 20*time.Millisecond)
}

// Such a server has no answer for a POST to its address, so the refused request
// is the GET that opens its stream, and a call waits for that one.
func TestOlderServerThatRefusesOnlyTheStreamIsRefreshed(t *testing.T) {
	t.Parallel()
	srv, d := startOverTransport(t, true)
	srv.postless = true
	require.NoError(t, d.store.Put(srv.agedRecord()))
	srv.takes("revoked")

	require.NoError(t, d.call(t.Context()))

	requireRefreshed(t, srv, d)
}
