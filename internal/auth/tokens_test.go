package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const tokenEndpoint = "https://api.example.com/mcp"

// authorization sends one request through a layer over source and returns the
// Authorization header it left with.
func authorization(t *testing.T, source TokenSource) (string, error) {
	t.Helper()
	var sent string
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, tokenEndpoint, nil)
	require.NoError(t, err)
	req.Header.Set("X-Custom", "keep")
	resp, err := NewTokenLayer(tokenEndpoint, source).Over(testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent = r.Header.Get("Authorization")
		assert.Equal(t, "keep", r.Header.Get("X-Custom"))
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})).RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	assert.Empty(t, req.Header.Get("Authorization"), "the caller's request must not be changed")
	return sent, err
}

func TestEnvTokens(t *testing.T) {
	t.Parallel()

	t.Run("read for every request, without the spaces around it", func(t *testing.T) {
		t.Parallel()
		value := "  secret-tok-123  "
		source := EnvTokens{Server: "api", Variable: "API_TOKEN", Lookup: func(name string) (string, bool) {
			assert.Equal(t, "API_TOKEN", name)
			return value, true
		}}
		sent, err := authorization(t, source)
		require.NoError(t, err)
		assert.Equal(t, "Bearer secret-tok-123", sent)

		value = "changed"
		sent, err = authorization(t, source)
		require.NoError(t, err)
		assert.Equal(t, "Bearer changed", sent)
	})

	for name, tc := range map[string]struct {
		variable, value, want string
		set                   bool
	}{
		"no variable named": {
			want: `authentication required for server "api": bearer auth_env is not configured; configure auth_env for bearer authentication`,
		},
		"unset": {
			variable: "MY_TOKEN",
			want:     `authentication required for server "api": environment variable MY_TOKEN is not set; set environment variable MY_TOKEN`,
		},
		"only spaces": {
			variable: "MY_TOKEN", value: "   ", set: true,
			want: `authentication required for server "api": environment variable MY_TOKEN is not set; set environment variable MY_TOKEN`,
		},
	} {
		t.Run(name+": nothing is sent", func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, tokenEndpoint, nil)
			require.NoError(t, err)
			body := testutil.NewTrackingReadCloser("{}")
			req.Body = body
			source := EnvTokens{
				Server: "api", Variable: tc.variable,
				Lookup: func(string) (string, bool) { return tc.value, tc.set },
			}
			resp, err := NewTokenLayer(tokenEndpoint, source).Over(testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				t.Error("the request was sent")
				return nil, errors.New("sent")
			})).RoundTrip(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			require.ErrorIs(t, err, ErrAuthRequired)
			var needed *AuthRequiredError
			require.ErrorAs(t, err, &needed)
			assert.Equal(t, tc.want, err.Error())
			assert.True(t, body.Closed())
		})
	}
}

func TestEnvTokensReadsTheProcessEnvironment(t *testing.T) {
	t.Setenv("MCP_HUB_TEST_BEARER_TOKEN", "env-default-tok")
	sent, err := authorization(t, EnvTokens{Server: "local", Variable: "MCP_HUB_TEST_BEARER_TOKEN"})
	require.NoError(t, err)
	assert.Equal(t, "Bearer env-default-tok", sent)
}

// refusals is a source that counts the refusals reported to it.
type refusals struct {
	err      error // of Token
	rejected atomic.Int32
}

func (s *refusals) Token(context.Context) (string, error) { return "secret-tok", s.err }

func (s *refusals) Rejected(context.Context, string, Rejection) error {
	s.rejected.Add(1)
	return nil
}

// Nothing below the layer here keeps the token on the server's origin, so what
// stays off the other server is the layer's doing.
func TestTokenLayerAddsNothingToAnotherOrigin(t *testing.T) {
	t.Parallel()
	seen := make(chan string, 2)
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(other.Close)
	server := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	t.Cleanup(server.Close)

	source := &refusals{}
	client := &http.Client{Transport: NewTokenLayer(server.URL, source).Over(http.DefaultTransport)}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Empty(t, <-seen)
	assert.Zero(t, source.rejected.Load(), "another server's refusal says nothing of the token")
}

// Only an error this package made is shown: a source's own may quote the token.
func TestTokenErrorKeepsASourcesWordsToItself(t *testing.T) {
	t.Parallel()
	needed := NewAuthRequiredError("api", tokenEndpoint, "hint", "reason")
	for name, own := range map[string]error{
		"its own":           errors.New("secret-tok was refused"),
		"one that wraps it": fmt.Errorf("secret-tok: %w", needed),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := authorization(t, &refusals{err: own})
			require.ErrorIs(t, err, own)
			require.ErrorIs(t, err, ErrAuthRequired)
			assert.Equal(t, "no access token", err.Error())
		})
	}
}

// renewing gives "new" once "old" was refused.
type renewing struct {
	token string
	err   error // of Rejected
	told  []Rejection
}

func (s *renewing) Token(context.Context) (string, error) { return s.token, nil }

func (s *renewing) Rejected(_ context.Context, _ string, r Rejection) error {
	s.told = append(s.told, r)
	s.token = "new"
	return s.err
}

func TestTokenLayerSendsOnceMore(t *testing.T) {
	t.Parallel()
	const scope = `Bearer error="insufficient_scope"`
	for name, tc := range map[string]struct {
		status    int
		challenge string
		once      bool  // the body cannot be read again
		later     error // of Rejected
		sent      []string
		told      int
	}{
		"401":                              {status: 401, challenge: "Bearer", sent: []string{"Bearer old", "Bearer new"}, told: 1},
		"403 for a scope":                  {status: 403, challenge: scope, sent: []string{"Bearer old", "Bearer new"}, told: 1},
		"403":                              {status: 403, challenge: `Bearer error="invalid_token"`, sent: []string{"Bearer old"}},
		"a body that cannot be read again": {status: 401, challenge: "Bearer", once: true, sent: []string{"Bearer old"}, told: 1},
		"no token now":                     {status: 401, challenge: "Bearer", later: ErrLater, sent: []string{"Bearer old"}, told: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, tokenEndpoint, strings.NewReader("{}"))
			require.NoError(t, err)
			if tc.once {
				req.GetBody = nil
			}
			first := testutil.NewTrackingReadCloser("no")
			var sent []string
			source := &renewing{token: "old", err: tc.later}
			resp, err := NewTokenLayer(tokenEndpoint, source).Over(testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				sent = append(sent, r.Header.Get("Authorization"))
				body, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				assert.Equal(t, "{}", string(body))
				if len(sent) > 1 {
					assert.True(t, first.Closed(), "the first answer is closed before the second send")
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
				}
				return &http.Response{StatusCode: tc.status, Header: http.Header{"Www-Authenticate": {tc.challenge}}, Body: first}, nil
			})).RoundTrip(req)

			assert.Equal(t, tc.sent, sent)
			require.Len(t, source.told, tc.told)
			if tc.told > 0 {
				assert.Equal(t, Rejection{Status: tc.status, Challenge: []string{tc.challenge}}, source.told[0])
			}
			if tc.later != nil {
				require.ErrorIs(t, err, tc.later)
				assert.True(t, first.Closed())
				return
			}
			require.NoError(t, err)
			_ = resp.Body.Close()
			if len(tc.sent) == 1 {
				assert.Equal(t, tc.status, resp.StatusCode, "the server's answer stands")
			}
		})
	}
}

// always has another token after each refusal, or err.
type always struct {
	asked, told int
	err         error // of Rejected
}

func (s *always) Token(context.Context) (string, error) {
	s.asked++
	return strconv.Itoa(s.told), nil
}

func (s *always) Rejected(context.Context, string, Rejection) error {
	s.told++
	return s.err
}

// The server's answer stands when it refuses the second token too, and when the
// source says to sign in: nothing is sent without a token.
func TestTokenLayerSendsNoMoreThanOnceMore(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err  error
		sent []string
	}{
		"refused again":    {sent: []string{"Bearer 0", "Bearer 1"}},
		"sign-in required": {err: errors.New("signed out"), sent: []string{"Bearer 0"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, tokenEndpoint, nil)
			require.NoError(t, err)
			var sent []string
			source := &always{err: tc.err}
			resp, err := NewTokenLayer(tokenEndpoint, source).Over(testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				sent = append(sent, r.Header.Get("Authorization"))
				status := http.StatusUnauthorized
				if len(sent) > 2 {
					status = http.StatusOK // so that a layer that goes on ends
				}
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody}, nil
			})).RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			assert.Equal(t, tc.sent, sent)
			assert.Equal(t, len(tc.sent), source.asked, "one token for each send")
			assert.Equal(t, 1, source.told)
		})
	}
}

// The source is asked for every request, and one without a token sends nothing,
// also to an address the server named elsewhere.
func TestNoTokenSendsNothingToAnotherOrigin(t *testing.T) {
	t.Parallel()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://elsewhere.example.com/messages", nil)
	require.NoError(t, err)
	resp, err := NewTokenLayer(tokenEndpoint, &refusals{err: context.Canceled}).Over(testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("the request was sent")
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})).RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, ErrAuthRequired)
}

// A call that ends between its token and its send leaves no body open.
func TestACallThatEndsBeforeItIsSentClosesItsBody(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	body := testutil.NewTrackingReadCloser("{}")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenEndpoint, body)
	require.NoError(t, err)
	resp, err := NewTokenLayer(tokenEndpoint, endsTheCall{cancel}).Over(testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("the request was sent")
		return nil, errors.New("sent")
	})).RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, body.Closed())
}

// endsTheCall has a token, and the call is over once it is given.
type endsTheCall struct{ cancel context.CancelFunc }

func (s endsTheCall) Token(context.Context) (string, error) {
	s.cancel()
	return "tok", nil
}

func (endsTheCall) Rejected(context.Context, string, Rejection) error { return nil }
