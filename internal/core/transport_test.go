package core

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// go-sdk posts more on the context of a call than the call, and in any order.
func TestOnlyTheCallIsRecorded(t *testing.T) {
	var status int
	wire := &tokenTransport{next: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody}, nil
	})}
	a := &Attempt{}
	post := func(message string, answer int) {
		t.Helper()
		status = answer
		ctx := context.WithValue(t.Context(), attemptKey{}, a)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/mcp", strings.NewReader(message))
		require.NoError(t, err)
		req.Header.Set("Mcp-Session-Id", "one")
		resp, err := wire.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	post(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"change"}}`, http.StatusOK)

	post(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`, http.StatusNotFound)
	assert.Equal(t, http.StatusOK, a.status)
	assert.False(t, a.SessionLost())
	_, last := wire.signedOut()
	assert.Equal(t, http.StatusOK, last)

	post(`{"jsonrpc":"2.0","id":3,"method":"subscriptions/listen"}`, http.StatusUnauthorized)
	_, last = wire.signedOut()
	assert.Equal(t, http.StatusOK, last)

	// The reply to a ping of the server's.
	post(`{"jsonrpc":"2.0","id":4,"result":{}}`, http.StatusUnauthorized)
	_, last = wire.signedOut()
	assert.Equal(t, http.StatusOK, last)

	// A read of the list is the server's, not the call's.
	post(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, http.StatusUnauthorized)
	assert.Equal(t, http.StatusOK, a.status)
	_, last = wire.signedOut()
	assert.Equal(t, http.StatusUnauthorized, last)
}

// A call that was given up does not keep out the refusal of one sent before it.
func TestACallGivenUpDoesNotHideAnEarlierRefusal(t *testing.T) {
	wire := &tokenTransport{}
	wire.record(2, nil, context.Canceled)
	wire.record(1, &http.Response{StatusCode: http.StatusUnauthorized}, nil)
	signedOut, status := wire.signedOut()
	assert.True(t, signedOut)
	assert.Equal(t, http.StatusUnauthorized, status)
}

// lockProbe is an error that notes whether mu was held while it was read.
type lockProbe struct {
	mu         *sync.Mutex
	read, held *bool
}

func (lockProbe) Error() string { return "probe" }

func (p lockProbe) As(any) bool {
	*p.read = true
	if p.mu.TryLock() {
		p.mu.Unlock()
	} else {
		*p.held = true
	}
	return false
}

// A Transport's error runs the program's methods while it is read.
func TestAnAttemptIsNotLockedWhileItsErrorIsRead(t *testing.T) {
	var ran, held bool
	a := &Attempt{posted: true}
	a.answered(nil, nil, lockProbe{mu: &a.mu, read: &ran, held: &held})
	assert.True(t, ran, "the error was not read")
	assert.False(t, held)
}

// justOver is a context whose deadline has passed before its timer has run, as a
// source sees it that puts the deadline on a socket.
type justOver struct{ context.Context }

func (justOver) Deadline() (time.Time, bool) { return time.Now().Add(-time.Nanosecond), true }

type noTokens struct{}

func (noTokens) Token(context.Context) (string, error)                  { return "", errors.New("i/o timeout") }
func (noTokens) Rejected(context.Context, string, auth.Rejection) error { return nil }

func TestATokenThatCameTooLateIsNotASignIn(t *testing.T) {
	const url = "http://server.invalid/mcp"
	wire := &tokenTransport{tokens: auth.NewTokenLayer(url, noTokens{})}
	get := func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		require.NoError(t, err)
		resp, err := wire.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		return err
	}
	err := get(justOver{t.Context()})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.False(t, auth.NeedsSignIn(err))

	err = get(t.Context())
	assert.True(t, auth.NeedsSignIn(err))
}

// The guard below the token layer: what an address elsewhere refuses is not a
// sign-in.
func TestARefusalFromElsewhereIsNotASignIn(t *testing.T) {
	wire := newTransport(Server{Spec: pool.UpstreamSpec{Name: "a", URL: "https://a.example/mcp"}, Tokens: auth.EnvTokens{Server: "a", Variable: "TOK", Lookup: func(string) (string, bool) { return "tok", true }}},
		testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody}, nil
		}))
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://elsewhere.example/messages",
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`))
	require.NoError(t, err)
	resp, err := wire.RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, auth.ErrOffOrigin)
	signedOut, _ := wire.signedOut()
	require.False(t, signedOut)
}
