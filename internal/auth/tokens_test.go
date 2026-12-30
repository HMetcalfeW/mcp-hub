package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	seen := make(chan string, 1)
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
