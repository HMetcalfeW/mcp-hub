package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const testKey = "srv"

// memoryStore is a CredentialStore with faults to order.
type memoryStore struct {
	mu                                     sync.Mutex
	turn                                   chan struct{}
	creds                                  map[string]Credential
	loadErr, saveErr, deleteErr, lockError error
	saveTries                              []time.Time
}

func newMemoryStore(c Credential) *memoryStore {
	return &memoryStore{turn: make(chan struct{}, 1), creds: map[string]Credential{testKey: c}}
}

func (s *memoryStore) Load(_ context.Context, key string) (Credential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadErr != nil {
		return Credential{}, s.loadErr
	}
	c, ok := s.creds[key]
	if !ok {
		return Credential{}, ErrTokenNotFound
	}
	return c, nil
}

func (s *memoryStore) Save(ctx context.Context, key string, c Credential) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveTries = append(s.saveTries, time.Now())
	if s.saveErr != nil {
		return s.saveErr
	}
	s.creds[key] = c
	return nil
}

func (s *memoryStore) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleteErr != nil {
		return s.deleteErr
	}
	delete(s.creds, key)
	return nil
}

func (s *memoryStore) Lock(ctx context.Context, _ string) (func(), error) {
	if err := s.fault(&s.lockError); err != nil {
		return nil, err
	}
	select {
	case s.turn <- struct{}{}:
		return func() { <-s.turn }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *memoryStore) fault(err *error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return *err
}

func (s *memoryStore) set(change func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change()
}

func (s *memoryStore) get() (Credential, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.creds[testKey]
	return c, ok
}

// memoryIssuer is a token endpoint without a network. It rotates refresh tokens.
type memoryIssuer struct {
	mu     sync.Mutex
	seq    int
	sent   []string
	answer func() (*http.Response, error) // replaces the rotation when set
}

func (m *memoryIssuer) client() *http.Client {
	return &http.Client{Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		form, err := url.ParseQuery(string(body))
		if err != nil {
			return nil, err
		}
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.sent = append(m.sent, form.Get("refresh_token"))
		if m.answer != nil {
			return m.answer()
		}
		m.seq++
		n := strconv.Itoa(m.seq)
		return tokenAnswer(http.StatusOK,
			`{"access_token":"access-`+n+`","refresh_token":"refresh-`+n+`","token_type":"Bearer","expires_in":3600}`), nil
	})}
}

func (m *memoryIssuer) requests() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.sent...)
}

func tokenAnswer(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func expiredCredential() Credential {
	return Credential{
		RefreshToken: "refresh-0",
		AccessToken:  "access-0",
		Expiry:       time.Now().Add(-time.Hour),
		ClientID:     "cid",
		TokenURL:     "https://auth.example.com/token",
		AuthStyle:    oauth2.AuthStyleInParams,
	}
}

func testRefresher(store CredentialStore, issuer *memoryIssuer, log io.Writer) *Refresher {
	return NewRefresher(RefresherOptions{
		Server:             testKey,
		Key:                testKey,
		Store:              store,
		HTTPClient:         issuer.client(),
		Logger:             slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		PersistAccessToken: true,
	})
}

func TestRefresherSharesOneRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		r := testRefresher(store, issuer, io.Discard)
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if c, err := r.Token(context.Background()); assert.NoError(t, err) {
					assert.Equal(t, "access-1", c.AccessToken)
				}
			})
		}
		wg.Wait()
		assert.Len(t, issuer.requests(), 1)
	})
}

func TestRefresherWaitsWithinTheCallersContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		unlock, err := store.Lock(context.Background(), testKey)
		require.NoError(t, err)
		r := testRefresher(store, issuer, io.Discard)

		first := make(chan error, 1)
		go func() {
			_, err := r.Token(context.Background())
			first <- err
		}()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = r.Token(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// A holder that never lets go ends the wait, and nothing is sent.
		require.ErrorIs(t, <-first, context.DeadlineExceeded)
		assert.Empty(t, issuer.requests())
		unlock()
	})
}

func TestRefresherSavesAgainAfterAFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		store.saveErr = errors.New("entry too large")
		var log bytes.Buffer
		r := testRefresher(store, issuer, &log)

		start := time.Now()
		c, err := r.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "access-1", c.AccessToken)
		assert.True(t, r.SavePending())

		time.Sleep(8 * time.Second)
		synctest.Wait()
		var after []time.Duration
		store.set(func() {
			for _, at := range store.saveTries {
				after = append(after, at.Sub(start))
			}
		})
		assert.Equal(t, []time.Duration{0, time.Second, 3 * time.Second, 7 * time.Second}, after)
		assert.Equal(t, 1, strings.Count(log.String(), "level=WARN"), "a person is told once")

		store.set(func() { store.saveErr = nil })
		time.Sleep(8 * time.Second)
		synctest.Wait()
		assert.False(t, r.SavePending())
		saved, _ := store.get()
		assert.Equal(t, "refresh-1", saved.RefreshToken)
		require.NoError(t, r.Flush(context.Background()))
	})
}

func TestRefresherNeverSendsASpentTokenAfterAFailedSave(t *testing.T) {
	t.Parallel()
	for name, loadFails := range map[string]bool{"the store reads": false, "the store cannot be read either": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
				store.saveErr = errors.New("disk full")
				r := testRefresher(store, issuer, io.Discard)

				_, err := r.Token(context.Background())
				require.NoError(t, err)
				if loadFails {
					store.set(func() { store.loadErr = errors.New("unreadable") })
				}
				time.Sleep(2 * time.Hour)
				c, err := r.Token(context.Background())
				require.NoError(t, err)
				assert.Equal(t, "access-2", c.AccessToken)
				assert.Equal(t, []string{"refresh-0", "refresh-1"}, issuer.requests())

				require.Error(t, r.Flush(context.Background()), "the token is still only in memory")
				store.set(func() { store.saveErr, store.loadErr = nil, nil })
				require.NoError(t, r.Flush(context.Background()))
				saved, _ := store.get()
				assert.Equal(t, "refresh-2", saved.RefreshToken)
			})
		})
	}
}

func TestRefresherSavesAtTheNextRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		store.saveErr = errors.New("locked keyring")
		r := testRefresher(store, issuer, io.Discard)
		_, err := r.Token(context.Background())
		require.NoError(t, err)

		time.Sleep(time.Hour) // the retries are a minute apart by now
		synctest.Wait()
		store.set(func() { store.saveErr, store.saveTries = nil, nil })
		_, err = r.Token(context.Background())
		require.NoError(t, err)
		store.set(func() {
			assert.Len(t, store.saveTries, 2, "the pending token, then the new one")
		})
		saved, _ := store.get()
		assert.Equal(t, "refresh-2", saved.RefreshToken)
		assert.False(t, r.SavePending())
	})
}

// A source built before a failed save offers what it read then.
func TestRefresherIgnoresAnOlderRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		older := expiredCredential()
		older.Saved = time.Now().Add(-time.Hour)
		current := expiredCredential()
		current.RefreshToken, current.Saved = "refresh-current", time.Now()
		store, issuer := newMemoryStore(current), &memoryIssuer{}
		store.saveErr = errors.New("disk full")
		r := testRefresher(store, issuer, io.Discard)
		_, err := r.Token(context.Background())
		require.NoError(t, err)

		time.Sleep(2 * time.Hour)
		_, err = r.token(context.Background(), &seed{cred: older})
		require.NoError(t, err)
		assert.Equal(t, []string{"refresh-current", "refresh-1"}, issuer.requests())
		store.set(func() { store.saveErr = nil })
		require.NoError(t, r.Flush(context.Background()))
	})
}

func TestRefresherReadsTheAnswerAfterTheCallerHasGone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		ctx, cancel := context.WithCancel(context.Background())
		client := issuer.client()
		inner := client.Transport
		client.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			cancel()
			return inner.RoundTrip(req)
		})
		r := NewRefresher(RefresherOptions{Key: testKey, Store: store, HTTPClient: client})

		_, err := r.Token(ctx)
		require.NoError(t, err)
		saved, _ := store.get()
		assert.Equal(t, "refresh-1", saved.RefreshToken)
	})
}

// A newer sign-in wins over a token still waiting to be saved.
func TestRefresherYieldsToAnotherWriter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		store.saveErr = errors.New("disk full")
		r := testRefresher(store, issuer, io.Discard)
		_, err := r.Token(context.Background())
		require.NoError(t, err)

		login := expiredCredential()
		login.RefreshToken, login.AccessToken = "refresh-login", "access-login"
		login.Expiry = time.Now().Add(3 * time.Hour)
		store.set(func() { store.saveErr, store.creds[testKey] = nil, login })
		time.Sleep(time.Hour + time.Minute)
		synctest.Wait()

		saved, _ := store.get()
		assert.Equal(t, "refresh-login", saved.RefreshToken)
		unlock, err := store.Lock(context.Background(), testKey)
		require.NoError(t, err, "nothing is pending, so the lock is free")
		unlock()
		c, err := r.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "access-login", c.AccessToken)
		assert.False(t, r.SavePending())
	})
}

func TestRefresherWithoutStoredAccessTokens(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := expiredCredential()
		start.AccessToken, start.Expiry = "", time.Time{}
		store, issuer := newMemoryStore(start), &memoryIssuer{}
		a, b := testRefresher(store, issuer, io.Discard), testRefresher(store, issuer, io.Discard)
		a.opts.PersistAccessToken, b.opts.PersistAccessToken = false, false

		_, err := a.Token(context.Background())
		require.NoError(t, err)
		saved, _ := store.get()
		assert.Empty(t, saved.AccessToken)
		assert.Zero(t, saved.Expiry)

		_, err = b.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, []string{"refresh-0", "refresh-1"}, issuer.requests(), "b spends what a stored")

		time.Sleep(time.Minute)
		c, err := a.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "access-1", c.AccessToken, "a's access token outlives b's rotation")
		assert.Len(t, issuer.requests(), 2)
	})
}

func TestRefresherWhatEndsACredential(t *testing.T) {
	t.Parallel()
	answers := map[string]struct {
		answer func() (*http.Response, error)
		want   error
		ends   bool
	}{
		"invalid_grant": {func() (*http.Response, error) {
			return tokenAnswer(400, `{"error":"invalid_grant"}`), nil
		}, ErrAuthRequired, true},
		"invalid_grant with 200": {func() (*http.Response, error) {
			return tokenAnswer(200, `{"error":"invalid_grant"}`), nil
		}, ErrAuthRequired, true},
		"invalid_client": {func() (*http.Response, error) {
			return tokenAnswer(401, `{"error":"invalid_client"}`), nil
		}, ErrAuthRequired, false},
		"429": {func() (*http.Response, error) { return tokenAnswer(429, ``), nil }, ErrUnavailable, false},
		"503 naming invalid_grant": {func() (*http.Response, error) {
			return tokenAnswer(503, `{"error":"invalid_grant"}`), nil
		}, ErrUnavailable, false},
		"not JSON": {func() (*http.Response, error) { return tokenAnswer(200, `<html>`), nil }, ErrUnavailable, false},
		"no token": {func() (*http.Response, error) { return tokenAnswer(200, `{}`), nil }, ErrUnavailable, false},
		"no answer": {func() (*http.Response, error) {
			return nil, errors.New("connection reset")
		}, ErrUnavailable, false},
	}
	for name, tc := range answers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{answer: tc.answer}
				r := testRefresher(store, issuer, io.Discard)

				_, err := r.Token(context.Background())
				require.ErrorIs(t, err, tc.want)
				assert.Equal(t, errors.Is(tc.want, ErrAuthRequired), errors.Is(err, ErrAuthRequired))
				_, kept := store.get()
				assert.Equal(t, !tc.ends, kept)

				_, err = r.Token(context.Background())
				require.Error(t, err)
				if tc.ends {
					assert.Len(t, issuer.requests(), 1, "an ended token is not sent again")
				} else {
					assert.Len(t, issuer.requests(), 2)
				}
			})
		})
	}
}

func TestRefresherKeepsAnEndedTokenToItself(t *testing.T) {
	t.Parallel()
	rejected := func() *http.Response { return tokenAnswer(400, `{"error":"invalid_grant"}`) }

	t.Run("when the delete fails", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{answer: func() (*http.Response, error) { return rejected(), nil }}
			store.deleteErr = errors.New("read-only")
			r := testRefresher(store, issuer, io.Discard)
			for range 2 {
				_, err := r.Token(context.Background())
				require.ErrorIs(t, err, ErrAuthRequired)
			}
			assert.Len(t, issuer.requests(), 1)
		})
	})

	t.Run("but leaves a newer one in the store", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			store := newMemoryStore(expiredCredential())
			issuer := &memoryIssuer{answer: func() (*http.Response, error) {
				newer := expiredCredential()
				newer.RefreshToken = "refresh-newer"
				store.set(func() { store.creds[testKey] = newer })
				return rejected(), nil
			}}
			_, err := testRefresher(store, issuer, io.Discard).Token(context.Background())
			require.ErrorIs(t, err, ErrAuthRequired)
			kept, ok := store.get()
			require.True(t, ok)
			assert.Equal(t, "refresh-newer", kept.RefreshToken)
		})
	})
}

func TestDaemonHandlerDeletesAnEndedToken(t *testing.T) {
	t.Parallel()
	for name, replaced := range map[string]bool{"the one that failed": false, "not a newer one": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
			rec := withCredential(TokenRecord{Server: testKey}, expiredCredential())
			rec.UpdatedAt = time.Now().Add(-time.Hour)
			require.NoError(t, store.Put(rec))
			issuer := &memoryIssuer{answer: func() (*http.Response, error) {
				if replaced {
					newer := rec
					newer.UpdatedAt = time.Now()
					if err := store.Put(newer); err != nil {
						return nil, err
					}
				}
				return tokenAnswer(400, `{"error":"invalid_grant"}`), nil
			}}
			handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: testKey, Store: store, HTTPClient: issuer.client()})
			source, err := handler.TokenSource(context.Background())
			require.NoError(t, err)
			_, err = source.Token()
			require.ErrorIs(t, err, ErrAuthRequired)

			_, err = store.Get(testKey)
			if replaced {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrTokenNotFound)
			}
		})
	}
}

func TestRefresherServesTheOldTokenWhileItLasts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := expiredCredential()
		start.Expiry = time.Now().Add(5 * time.Second) // inside the margin for a refresh
		issuer := &memoryIssuer{answer: func() (*http.Response, error) { return tokenAnswer(502, ``), nil }}
		r := testRefresher(newMemoryStore(start), issuer, io.Discard)

		c, err := r.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "access-0", c.AccessToken)

		time.Sleep(6 * time.Second)
		_, err = r.Token(context.Background())
		require.ErrorIs(t, err, ErrUnavailable)
	})
}

// With an unknown AuthStyle, x/oauth2 asks a second time after any failure.
func TestRefresherSendsATokenOnce(t *testing.T) {
	t.Parallel()
	answers := map[string]func() (*http.Response, error){
		"no answer":    func() (*http.Response, error) { return nil, errors.New("connection reset") },
		"server error": func() (*http.Response, error) { return tokenAnswer(500, `{"error":"server_error"}`), nil },
		"too many":     func() (*http.Response, error) { return tokenAnswer(429, ``), nil },
		"unreadable":   func() (*http.Response, error) { return tokenAnswer(200, `{`), nil },
		"no token":     func() (*http.Response, error) { return tokenAnswer(200, `{}`), nil },
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := expiredCredential()
			c.AuthStyle = oauth2.AuthStyleAutoDetect
			c.ClientSecret = "client-secret" // without one, the style is not detected
			c.ClientID = "once-" + strconv.FormatInt(autoDetectSeq.Add(1), 10)
			issuer := &memoryIssuer{answer: answer}
			_, err := testRefresher(newMemoryStore(c), issuer, io.Discard).Token(context.Background())
			require.Error(t, err)
			assert.Len(t, issuer.requests(), 1)
		})
	}
}

func TestRefresherNeedsTheStoreBeforeItSpendsAToken(t *testing.T) {
	t.Parallel()
	faults := map[string]func(*memoryStore, error){
		"lock": func(s *memoryStore, err error) { s.lockError = err },
		"load": func(s *memoryStore, err error) { s.loadErr = err },
	}
	for name, fail := range faults {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
			fault := errors.New("keyring is locked")
			fail(store, fault)
			_, err := testRefresher(store, issuer, io.Discard).Token(context.Background())
			require.ErrorIs(t, err, fault)
			assert.Contains(t, err.Error(), name+" OAuth token")
			assert.Empty(t, issuer.requests())
		})
	}
}

func TestNoSecretInErrorsOrLogs(t *testing.T) {
	t.Parallel()
	const (
		refreshSecret = "SECRET-refresh+/=value"
		accessSecret  = "SECRET-access-value"
		clientSecret  = "SECRET-client-value"
		newSecret     = "SECRET-rotated-value"
	)
	echo := refreshSecret + " " + accessSecret + " " + clientSecret + " " + url.QueryEscape(refreshSecret)
	quoting := errors.New("store choked on " + echo)
	quotingNew := func() (*http.Response, error) {
		return tokenAnswer(200, `{"access_token":"`+newSecret+`","refresh_token":"`+newSecret+`","expires_in":3600}`), nil
	}
	cases := map[string]struct {
		status int // of an answer made of body, unless answer is set
		body   string
		answer func() (*http.Response, error)
		fault  func(*memoryStore)
	}{
		"transport error": {answer: func() (*http.Response, error) { return nil, errors.New(echo) }},
		"error code":      {status: 400, body: `{"error":"` + echo + `","error_description":"` + echo + `","error_uri":"` + echo + `"}`},
		"invalid_grant":   {status: 400, body: `{"error":"invalid_grant","error_description":"` + echo + `"}`},
		"server error":    {status: 500, body: echo},
		"unreadable":      {status: 200, body: echo},
		"wrong type":      {status: 200, body: `{"access_token":"a","expires_in":"` + echo + `"}`},
		"redirect": {answer: func() (*http.Response, error) {
			resp := tokenAnswer(307, echo)
			resp.Header.Set("Location", "https://other.example.com/?t="+url.QueryEscape(refreshSecret))
			return resp, nil
		}},
		"lock": {fault: func(s *memoryStore) { s.lockError = quoting }},
		"load": {fault: func(s *memoryStore) { s.loadErr = quoting }},
		"save": {answer: quotingNew, fault: func(s *memoryStore) { s.saveErr = errors.New(quoting.Error() + " " + newSecret) }},
		"delete": {
			status: 400,
			body:   `{"error":"invalid_grant"}`,
			fault:  func(s *memoryStore) { s.deleteErr = quoting },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			start := expiredCredential()
			start.RefreshToken, start.AccessToken, start.ClientSecret = refreshSecret, accessSecret, clientSecret
			store, issuer := newMemoryStore(start), &memoryIssuer{answer: tc.answer}
			if tc.status != 0 {
				issuer.answer = func() (*http.Response, error) { return tokenAnswer(tc.status, tc.body), nil }
			}
			if tc.fault != nil {
				tc.fault(store)
			}
			var log bytes.Buffer
			r := testRefresher(store, issuer, &log)
			// The refresher knows the secrets once it has been offered them.
			_, err := r.token(context.Background(), &seed{cred: start})
			said := log.String()
			if err != nil {
				said += fmt.Sprintf("%v %+v", err, err)
				var answered *oauth2.RetrieveError
				assert.NotErrorAs(t, err, &answered)
				var sent *url.Error
				assert.NotErrorAs(t, err, &sent)
			}
			if closed := r.Flush(context.Background()); closed != nil {
				said += closed.Error() + log.String()
			}
			assert.NotEmpty(t, said)
			assert.NotContains(t, said, "SECRET")
		})
	}
}

func TestFileStoreKeyLock(t *testing.T) {
	t.Parallel()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	unlock, err := store.lockKey(context.Background(), "a")
	require.NoError(t, err)

	other, err := store.lockKey(context.Background(), "b")
	require.NoError(t, err, "another credential is not held up")
	other()
	require.NoError(t, store.Put(TokenRecord{Server: "a", Token: &oauth2.Token{}}), "nor is the token file")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = store.lockKey(ctx, "a")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Sign-out waits for whoever holds the credential.
	signedOut := make(chan error, 1)
	go func() { signedOut <- Logout(store, "a") }()
	select {
	case err := <-signedOut:
		t.Fatal("signed out while a refresh held the credential:", err)
	case <-time.After(100 * time.Millisecond):
	}
	_, err = store.Get("a")
	require.NoError(t, err)
	unlock()
	unlock()
	require.NoError(t, <-signedOut)
	_, err = store.Get("a")
	require.ErrorIs(t, err, ErrTokenNotFound)
}

func TestRecordCredentials(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	creds := &recordCredentials{records: store, endpoint: "https://mcp.example.com/mcp"}

	want := Credential{
		RefreshToken: "r", ClientSecret: "cs", AccessToken: "a", TokenType: "Bearer",
		Expiry: time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC), Saved: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Resource: "res", Issuer: "iss", TokenURL: "tu", RevocationURL: "ru", AuthStyle: oauth2.AuthStyleInParams,
		ClientID: "cid", Dynamic: true, Scopes: []string{"s"},
	}
	require.NoError(t, creds.Save(ctx, "k", want))
	got, err := creds.Load(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, want, got)

	rec, err := store.Get("k")
	require.NoError(t, err)
	rec.AuthURL = "https://auth.example.com/authorize"
	require.NoError(t, store.Put(*rec))
	require.NoError(t, creds.Save(ctx, "k", want))
	rec, err = store.Get("k")
	require.NoError(t, err)
	assert.Equal(t, "https://auth.example.com/authorize", rec.AuthURL, "what a Credential lacks is kept")

	elsewhere := &recordCredentials{records: store, endpoint: "https://other.example.com/mcp"}
	_, err = elsewhere.Load(ctx, "k")
	require.ErrorIs(t, err, ErrTokenNotFound)

	require.NoError(t, creds.Delete(ctx, "k"))
	_, err = creds.Load(ctx, "k")
	require.ErrorIs(t, err, ErrTokenNotFound)
}

// Two handlers of one credential can start at once, while a Flush runs.
func TestKeepSharesOneStateBetweenHandlersThatStartTogether(t *testing.T) {
	t.Parallel()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	for i := range 200 {
		opts := RefresherOptions{Key: strconv.Itoa(i), Store: newMemoryStore(expiredCredential())}
		var (
			wg   sync.WaitGroup
			kept [2]*Refresher
		)
		for n := range kept {
			wg.Go(func() {
				kept[n] = keep(store, NewRefresher(opts))
				_ = kept[n].SavePending()
			})
		}
		wg.Go(func() { _ = store.Flush(t.Context()) })
		wg.Wait()
		require.Same(t, kept[0].state, kept[1].state)
	}
}

// A token that could not be saved outlives the source that received it, and the
// end of the process tries once more to store it.
func TestDaemonHandlerKeepsAnUnsavedToken(t *testing.T) {
	t.Parallel()
	issuer := &memoryIssuer{}
	dir := t.TempDir()
	store := NewFileStore(filepath.Join(dir, "tokens.json"))
	start := expiredCredential()
	require.NoError(t, store.Put(withCredential(TokenRecord{Server: testKey}, start)))

	blocked := &blockedWrites{dir: dir}
	client := issuer.client()
	inner := client.Transport
	client.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		blocked.block(t)
		return inner.RoundTrip(req)
	})
	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: testKey, Store: store, HTTPClient: client})
	source, err := handler.TokenSource(context.Background())
	require.NoError(t, err)
	_, err = source.Token()
	require.NoError(t, err)

	second := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: testKey, Store: store, HTTPClient: client})
	again, err := second.TokenSource(context.Background())
	require.NoError(t, err)
	tok, err := again.Token()
	require.NoError(t, err)
	assert.Equal(t, "access-1", tok.AccessToken)
	assert.Len(t, issuer.requests(), 1)

	handler.CloseIdleConnections()
	second.CloseIdleConnections()
	require.Error(t, store.Flush(context.Background()), "still unwritable")

	blocked.unblock(t)
	require.NoError(t, store.Flush(context.Background()))
	rec, err := store.Get(testKey)
	require.NoError(t, err)
	assert.Equal(t, "refresh-1", rec.Token.RefreshToken)
}

func TestRefresherTakesANewSignInDatedBeforeItsLastWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		r := testRefresher(store, issuer, io.Discard)
		_, err := r.Token(context.Background())
		require.NoError(t, err)

		login := expiredCredential()
		login.RefreshToken, login.AccessToken = "refresh-login", "access-login"
		login.Expiry, login.Saved = time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
		store.set(func() { store.creds[testKey] = login })

		c, err := r.token(context.Background(), &seed{cred: login})
		require.NoError(t, err)
		assert.Equal(t, "access-login", c.AccessToken)
	})
}

func TestRefresherDatesEachSaveAfterTheLast(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ahead := expiredCredential()
		ahead.Saved = time.Now().Add(time.Hour) // the clock has gone back since
		store := newMemoryStore(ahead)
		_, err := testRefresher(store, &memoryIssuer{}, io.Discard).Token(context.Background())
		require.NoError(t, err)
		saved, _ := store.get()
		assert.True(t, saved.Saved.After(ahead.Saved), saved.Saved)
	})
}

// A program that takes no lock saves over the record only while it is there.
func TestRefresherLetsAWriterWithoutTheLockFinish(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := newMemoryStore(expiredCredential())
		issuer := &memoryIssuer{answer: func() (*http.Response, error) {
			go func() {
				time.Sleep(500 * time.Millisecond)
				store.set(func() {
					if _, there := store.creds[testKey]; there {
						newer := expiredCredential()
						newer.RefreshToken = "refresh-newer"
						store.creds[testKey] = newer
					}
				})
			}()
			return tokenAnswer(400, `{"error":"invalid_grant"}`), nil
		}}
		_, err := testRefresher(store, issuer, io.Discard).Token(context.Background())
		require.ErrorIs(t, err, ErrAuthRequired)
		time.Sleep(time.Second)
		kept, there := store.get()
		require.True(t, there, "deleted before the other writer saved")
		assert.Equal(t, "refresh-newer", kept.RefreshToken)
	})
}

func TestFlushWaitsForARefreshInFlight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := newMemoryStore(expiredCredential())
		store.saveErr = errors.New("disk full")
		answer := make(chan struct{})
		issuer := &memoryIssuer{answer: func() (*http.Response, error) {
			<-answer
			return tokenAnswer(200, `{"access_token":"a","refresh_token":"r","expires_in":3600}`), nil
		}}
		r := testRefresher(store, issuer, io.Discard)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := r.Token(context.Background())
			assert.NoError(t, err)
		})
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.ErrorIs(t, r.Flush(ctx), context.DeadlineExceeded)
		flushed := make(chan error, 1)
		go func() { flushed <- r.Flush(context.Background()) }()
		synctest.Wait()
		assert.Empty(t, flushed)
		close(answer)
		require.ErrorContains(t, <-flushed, "not saved")
		wg.Wait()

		store.set(func() { store.saveErr = nil })
		require.NoError(t, r.Flush(context.Background()))
	})
}

// A reload lets a handler go without waiting. The refresh it started goes on,
// and the end of the process waits for it, for every credential at once.
func TestFlushAtExitCoversHandlersThatAreGone(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		store := NewFileStore(filepath.Join(dir, "tokens.json"))
		client := &http.Client{Transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
			time.Sleep(3 * time.Second)
			return tokenAnswer(200, `{"access_token":"a","refresh_token":"new","expires_in":3600}`), nil
		})}
		start := time.Now()
		var wg sync.WaitGroup
		servers := []string{"one", "two", "three"}
		for _, server := range servers {
			require.NoError(t, store.Put(withCredential(TokenRecord{Server: server}, expiredCredential())))
			handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: server, Store: store, HTTPClient: client})
			source, err := handler.TokenSource(context.Background())
			require.NoError(t, err)
			wg.Go(func() {
				_, err := source.Token()
				assert.NoError(t, err)
			})
			synctest.Wait()
			handler.CloseIdleConnections()
		}
		assert.Zero(t, time.Since(start), "letting a handler go waits for nothing")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, store.Flush(ctx))
		assert.Equal(t, 3*time.Second, time.Since(start), "the three are waited for within the one limit")
		for _, server := range servers {
			rec, err := store.Get(server)
			require.NoError(t, err)
			assert.Equal(t, "new", rec.Token.RefreshToken, server)
		}
		wg.Wait()
	})
}

func TestFlushAtExitGivesUpAtItsLimit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		store := NewFileStore(filepath.Join(dir, "tokens.json"))
		require.NoError(t, store.Put(withCredential(TokenRecord{Server: testKey}, expiredCredential())))
		client := &http.Client{Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		})}
		handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: testKey, Store: store, HTTPClient: client})
		source, err := handler.TokenSource(context.Background())
		require.NoError(t, err)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := source.Token()
			assert.ErrorIs(t, err, ErrUnavailable)
		})
		synctest.Wait()

		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.ErrorIs(t, store.Flush(ctx), context.DeadlineExceeded)
		assert.Equal(t, 5*time.Second, time.Since(start))
		wg.Wait()
	})
}

// Two Refreshers with states of their own stand for two processes.
func TestRefresherHoldsTheLockWhileASaveIsPending(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store, issuer := newMemoryStore(expiredCredential()), &memoryIssuer{}
		store.saveErr = errors.New("disk full")
		first, other := testRefresher(store, issuer, io.Discard), testRefresher(store, issuer, io.Discard)
		_, err := first.Token(context.Background())
		require.NoError(t, err)

		_, err = other.Token(context.Background())
		require.ErrorIs(t, err, ErrUnavailable)
		require.NotErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "try again")
		assert.NotContains(t, err.Error(), ErrUnavailable.Error())
		assert.Equal(t, []string{"refresh-0"}, issuer.requests())

		store.set(func() { store.saveErr = nil })
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		c, err := other.Token(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "access-1", c.AccessToken)
		assert.Len(t, issuer.requests(), 1)
	})
}

// A server that takes the client's name in the body only. A first try in the
// header may spend the token, whatever it answers.
func TestRefresherSendsAPublicClientInTheBody(t *testing.T) {
	t.Parallel()
	answers := map[string]struct {
		status int
		body   string
	}{
		"invalid_grant":    {400, `{"error":"invalid_grant"}`},
		"403":              {403, ``},
		"500":              {500, ``},
		"200 with a error": {200, `{"error":"invalid_request"}`},
	}
	for name, wrong := range answers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := expiredCredential()
			c.AuthStyle = oauth2.AuthStyleAutoDetect
			c.ClientID = "public-" + strconv.FormatInt(autoDetectSeq.Add(1), 10)
			issuer := &memoryIssuer{}
			client := issuer.client()
			inner := client.Transport
			client.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if _, _, inHeader := req.BasicAuth(); inHeader {
					return tokenAnswer(wrong.status, wrong.body), nil
				}
				return inner.RoundTrip(req)
			})
			store := newMemoryStore(c)
			got, err := NewRefresher(RefresherOptions{Key: testKey, Store: store, HTTPClient: client}).Token(context.Background())
			require.NoError(t, err)
			assert.Equal(t, "access-1", got.AccessToken)
		})
	}
}

func TestRefresherSaysWhyALockFileStopsIt(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "tokens.json")
	store := NewFileStore(path)
	require.NoError(t, store.Put(withCredential(TokenRecord{Server: testKey}, expiredCredential())))
	require.NoError(t, os.Mkdir(keyLockPath(path, testKey), 0o700))
	issuer := &memoryIssuer{}
	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: testKey, Store: store, HTTPClient: issuer.client()})
	source, err := handler.TokenSource(context.Background())
	require.NoError(t, err)

	_, err = source.Token()
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Contains(t, err.Error(), "another process could spend the same refresh token")
	assert.Empty(t, issuer.requests())
}

func TestFileStoreKeyLockIsPrivate(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows ignores modes; the folder's access list protects the file")
	}
	path := filepath.Join(t.TempDir(), "tokens.json")
	unlock, err := NewFileStore(path).lockKey(context.Background(), testKey)
	require.NoError(t, err)
	unlock()
	info, err := os.Stat(keyLockPath(path, testKey))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

// blockedWrites makes the token file unwritable and leaves it readable, by
// putting a directory where the file lock goes.
type blockedWrites struct{ dir string }

func (b *blockedWrites) path() string { return filepath.Join(b.dir, "tokens.json.lock") }

func (b *blockedWrites) block(t *testing.T) {
	t.Helper()
	assert.NoError(t, os.Remove(b.path()))
	assert.NoError(t, os.Mkdir(b.path(), 0o700))
}

func (b *blockedWrites) unblock(t *testing.T) {
	t.Helper()
	require.NoError(t, os.Remove(b.path()))
}

// With a client secret, only a second try shows which way the server wants it.
// A first answer that turns the request down has spent nothing.
func TestRefresherTriesTheOtherStyleForAClientWithASecret(t *testing.T) {
	t.Parallel()
	answers := map[string]struct {
		status int
		body   string
	}{
		"invalid_grant":    {400, `{"error":"invalid_grant"}`},
		"invalid_client":   {401, `{"error":"invalid_client"}`},
		"403":              {403, ``},
		"200 with a error": {200, `{"error":"invalid_grant"}`},
	}
	for name, wrong := range answers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := expiredCredential()
			c.AuthStyle = oauth2.AuthStyleAutoDetect
			c.ClientSecret = "client-secret"
			c.ClientID = "secret-" + strconv.FormatInt(autoDetectSeq.Add(1), 10)
			issuer := &memoryIssuer{}
			client := issuer.client()
			inner := client.Transport
			client.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if _, _, inHeader := req.BasicAuth(); inHeader {
					return tokenAnswer(wrong.status, wrong.body), nil
				}
				return inner.RoundTrip(req)
			})
			store := newMemoryStore(c)
			got, err := NewRefresher(RefresherOptions{Key: testKey, Store: store, HTTPClient: client}).Token(context.Background())
			require.NoError(t, err)
			assert.Equal(t, "access-1", got.AccessToken)
			_, kept := store.get()
			assert.True(t, kept)
		})
	}
}
