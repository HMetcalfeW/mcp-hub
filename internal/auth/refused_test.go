package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var unauthorized = Rejection{Status: http.StatusUnauthorized}

// signedInFor is a sign-in whose access token has time left and was saved age
// ago, at a server that takes each refresh token once.
func signedInFor(t *testing.T, age time.Duration) (*rotatingServer, *FileStore) {
	t.Helper()
	issuer, store := startRotatingServer(t)
	rec, err := store.Get(processServer)
	require.NoError(t, err)
	rec.Token.Expiry = time.Now().Add(time.Hour)
	rec.UpdatedAt = time.Now().Add(-age)
	require.NoError(t, store.Put(*rec))
	return issuer, store
}

func tokensIn(store Store) *StoredTokens {
	return NewStoredTokens(StoredTokensOptions{Server: processServer, Store: store})
}

// requireToken checks what the next request is sent with, what the store holds,
// and how often the refresh token was spent.
func requireToken(t *testing.T, tokens *StoredTokens, store *FileStore, issuer *rotatingServer, want string, spent int) {
	t.Helper()
	token, err := tokens.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, want, token)
	rec, err := store.Get(processServer)
	require.NoError(t, err)
	assert.Equal(t, want, rec.Token.AccessToken, "stored")
	succeeded, reused := issuer.counts()
	assert.Equal(t, spent, succeeded, "refreshes")
	assert.Zero(t, reused, "a spent refresh token was sent")
}

func TestARefusedTokenIsRefreshed(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	var logs lockedBuffer
	tokens := NewStoredTokens(StoredTokensOptions{
		Server: processServer, Store: store, Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})

	require.NoError(t, tokens.Rejected(t.Context(), "access-0", unauthorized))

	requireToken(t, tokens, store, issuer, "access-1", 1)
	assert.Contains(t, logs.String(),
		`level=INFO msg="the server refused the access token; it has been refreshed" func=auth.Refresher.refresh server=shared`)
	for _, secret := range []string{"access-0", "access-1", "refresh-0", "refresh-1"} {
		assert.NotContains(t, logs.String(), secret)
	}
}

// The age is the date of the record, which every sign-in and refresh writes, so
// it holds for another process and after a restart.
func TestARefreshedTokenIsLeftAloneForAMinute(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	tokens := tokensIn(store)
	require.NoError(t, tokens.Rejected(t.Context(), "access-0", unauthorized))
	require.NoError(t, tokens.Rejected(t.Context(), "access-1", unauthorized))
	restarted := tokensIn(NewFileStore(store.Path()))
	require.NoError(t, restarted.Rejected(t.Context(), "access-1", unauthorized))

	requireToken(t, restarted, store, issuer, "access-1", 1)
}

// forgetDate takes the date off the stored record, which Put would fill in.
func forgetDate(t *testing.T, store *FileStore) {
	t.Helper()
	data, err := os.ReadFile(store.Path())
	require.NoError(t, err)
	var file map[string]any
	require.NoError(t, json.Unmarshal(data, &file))
	delete(file["tokens"].(map[string]any)[processServer].(map[string]any), "updated_at")
	data, err = json.Marshal(file)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(store.Path(), data, 0o600))
}

func TestARefusedTokenOfNoKnownAgeIsRefreshed(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 0)
	forgetDate(t, store)
	tokens := tokensIn(store)

	require.NoError(t, tokens.Rejected(t.Context(), "access-0", unauthorized))

	requireToken(t, tokens, store, issuer, "access-1", 1)
}

func TestARefusedTokenThatIsNotRefreshed(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		age     time.Duration
		refused string
		with    Rejection
	}{
		"saved less than a minute ago": {age: 50 * time.Second, refused: "access-0", with: unauthorized},
		// The clock has gone back since it was saved.
		"dated later than now":  {age: -time.Hour, refused: "access-0", with: unauthorized},
		"replaced by a new one": {age: 2 * time.Minute, refused: "access-before", with: unauthorized},
		"403 for more scopes": {age: 2 * time.Minute, refused: "access-0", with: Rejection{
			Status: http.StatusForbidden, Challenge: []string{`Bearer error="insufficient_scope"`},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			issuer, store := signedInFor(t, tc.age)
			tokens := tokensIn(store)

			require.NoError(t, tokens.Rejected(t.Context(), tc.refused, tc.with))

			requireToken(t, tokens, store, issuer, "access-0", 0)
		})
	}
}

// changeRecord rewrites the stored record, two minutes old.
func changeRecord(t *testing.T, store *FileStore, change func(*TokenRecord)) {
	t.Helper()
	rec, err := store.Get(processServer)
	require.NoError(t, err)
	rec.UpdatedAt = time.Now().Add(-2 * time.Minute)
	change(rec)
	require.NoError(t, store.Put(*rec))
}

// A sign-in that a refusal cannot renew is left as it is: the refusal stands.
func TestARefusedTokenWithoutARefreshToken(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	changeRecord(t, store, func(rec *TokenRecord) { rec.Token.RefreshToken = "" })
	tokens := tokensIn(store)

	err := tokens.Rejected(t.Context(), "access-0", unauthorized)

	if err != nil { // the layer above hands on the server's answer either way
		require.ErrorIs(t, err, ErrAuthRequired)
		require.NotErrorIs(t, err, ErrLater)
	}
	requireToken(t, tokens, store, issuer, "access-0", 0)
}

func TestARefusedTokenWhoseSignInHasEnded(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	issuer.ended = true
	tokens := tokensIn(store)

	err := tokens.Rejected(t.Context(), "access-0", unauthorized)

	require.ErrorIs(t, err, ErrAuthRequired)
	require.NotErrorIs(t, err, ErrLater)
	require.ErrorContains(t, err, "token refresh failed (invalid_grant)")
	_, err = store.Get(processServer)
	require.ErrorIs(t, err, ErrTokenNotFound)
}

func TestARefusedTokenThatCannotBeRefreshedNow(t *testing.T) {
	t.Parallel()
	_, store := signedInFor(t, 2*time.Minute)
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(busy.Close)
	changeRecord(t, store, func(rec *TokenRecord) { rec.TokenURL = busy.URL })
	tokens := tokensIn(store)

	// The access token has time left, but the server will not take it.
	err := tokens.Rejected(t.Context(), "access-0", unauthorized)

	require.ErrorIs(t, err, ErrLater)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, ErrAuthRequired)
	require.ErrorContains(t, err, "token endpoint answered HTTP 503")
	rec, err := store.Get(processServer)
	require.NoError(t, err)
	assert.Equal(t, "access-0", rec.Token.AccessToken)
	assert.Equal(t, "refresh-0", rec.Token.RefreshToken)
}

// The minute counts from when the token was got, saved or not.
func TestARefreshedTokenThatIsNotSavedYetIsLeftAlone(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	tokens := tokensIn(&failingPutStore{Store: store, putErr: errors.New("disk full")})

	require.NoError(t, tokens.Rejected(t.Context(), "access-0", unauthorized))
	require.NoError(t, tokens.Rejected(t.Context(), "access-1", unauthorized))

	token, err := tokens.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "access-1", token)
	succeeded, reused := issuer.counts()
	assert.Equal(t, 1, succeeded)
	assert.Zero(t, reused)
}

func TestARefusalOfACallThatIsOverSpendsNothing(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	tokens := tokensIn(store)
	over, cancel := context.WithCancel(t.Context())
	cancel()

	// The turn is free, so a call that does not look may take it.
	for range 20 {
		require.ErrorIs(t, tokens.Rejected(over, "access-0", unauthorized), context.Canceled)
	}

	requireToken(t, tokens, store, issuer, "access-0", 0)
}

func TestARefusalStopsWaitingWithItsCaller(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	tokens := tokensIn(store)
	unlock, err := store.lockKey(t.Context(), processServer) // another process
	require.NoError(t, err)
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	started := time.Now()
	err = tokens.Rejected(ctx, "access-0", unauthorized)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(started), 10*time.Second)
	succeeded, _ := issuer.counts()
	assert.Zero(t, succeeded)
}

// gatedServer is a rotating server that holds each request until it is let go.
type gatedServer struct {
	*rotatingServer
	entered chan struct{}
	release func()
}

func gate(t *testing.T, issuer *rotatingServer, store *FileStore) *gatedServer {
	t.Helper()
	held := make(chan struct{})
	g := &gatedServer{
		rotatingServer: issuer, entered: make(chan struct{}, 16),
		release: sync.OnceFunc(func() { close(held) }),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.entered <- struct{}{}
		<-held
		issuer.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(g.release) // first, so that Close does not wait
	rec, err := store.Get(processServer)
	require.NoError(t, err)
	rec.TokenURL = srv.URL
	require.NoError(t, store.Put(*rec)) // the date stays
	return g
}

func TestATokenRequestMadeForARefusalIsFinished(t *testing.T) {
	t.Parallel()
	issuer, store := signedInFor(t, 2*time.Minute)
	held := gate(t, issuer, store)
	tokens := tokensIn(store)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- tokens.Rejected(ctx, "access-0", unauthorized) }()
	within(t, held.entered)

	cancel()
	time.Sleep(100 * time.Millisecond)
	held.release()

	require.NoError(t, within(t, done))
	requireToken(t, tokens, store, issuer, "access-1", 1)
}

// Two stores on one file are two processes as far as the turn and the lock go.
// Not parallel: it looks for the waiting call among all goroutines.
func TestRefusedAtOnceTheRefreshTokenIsSpentOnce(t *testing.T) {
	issuer, store := signedInFor(t, 2*time.Minute)
	held := gate(t, issuer, store)
	other := NewFileStore(store.Path())
	all := []*StoredTokens{tokensIn(store), tokensIn(store), tokensIn(other), tokensIn(other)}

	got := make(chan tokenOrError, len(all))
	for _, tokens := range all {
		go func() {
			if err := tokens.Rejected(t.Context(), "access-0", unauthorized); err != nil {
				got <- tokenOrError{err: err}
				return
			}
			token, err := tokens.Token(t.Context())
			got <- tokenOrError{token, err}
		}()
	}
	// One store has asked for a new token. The other has read the old record, and
	// waits for the lock.
	within(t, held.entered)
	stacks := make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		return bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("(*FileStore).lockKey("))
	}, 10*time.Second, 5*time.Millisecond)
	held.release()

	for range all {
		assert.Equal(t, tokenOrError{token: "access-1"}, within(t, got))
	}
	requireToken(t, all[0], store, issuer, "access-1", 1)
}
