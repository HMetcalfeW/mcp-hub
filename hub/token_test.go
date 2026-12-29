package hub_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

// tokens hands out its first token until one is rejected.
type tokens struct {
	mu       sync.Mutex
	list     []string
	err      error
	rejectOK error // what Rejected returns
	rejected []hub.Rejection
	panics   bool
}

func (s *tokens) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.panics {
		panic("token")
	}
	if s.err != nil {
		return "", s.err
	}
	return s.list[0], nil
}

func (s *tokens) Rejected(_ context.Context, token string, r hub.Rejection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejected = append(s.rejected, r)
	if s.rejectOK == nil && len(s.list) > 1 && token == s.list[0] {
		s.list = s.list[1:]
	}
	return s.rejectOK
}

func secured(t *testing.T, s *spy, valid string) *hubtest.Server {
	t.Helper()
	return hubtest.NewServer(t, hubtest.ServerOptions{
		Tools:     []hubtest.Tool{s.tool("change")},
		Authorize: func(token string) bool { return token == valid },
	})
}

func withTokens(s *hubtest.Server, src hub.TokenSource) hub.Server {
	server := fake(s)
	server.Tokens = src
	return server
}

func TestRefusedTokenIsReplacedOnce(t *testing.T) {
	var s spy
	server := secured(t, &s, "new")
	src := &tokens{list: []string{"old", "new"}}
	h := newHub(t, hub.Options{Policy: allow}, withTokens(server, src))
	_, err := call(t, h, "fake__change", "")
	require.NoError(t, err)
	assert.Len(t, s.calls(), 1)
	require.Len(t, src.rejected, 1)
	assert.Equal(t, http.StatusUnauthorized, src.rejected[0].Status)
	assert.NotEmpty(t, src.rejected[0].Challenge)
}

func TestRefusedCallTokenDoesNotRunTwice(t *testing.T) {
	var s spy
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{s.tool("change")}})
	src := &tokens{list: []string{"old", "new"}}
	h := newHub(t, hub.Options{Policy: allow}, withTokens(server, src))
	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	server.Fail(hubtest.FaultReject, 1)
	_, err = call(t, h, "fake__change", "")
	require.NoError(t, err)
	assert.Len(t, s.calls(), 1)

	// The same token again is not worth sending.
	server.Fail(hubtest.FaultReject, 1)
	_, err = call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrSignInRequired)
	assert.Len(t, s.calls(), 1)
}

// The server refused the first token and may have run the call that came with
// the next one.
func TestACallSentAgainWithANewTokenMayHaveRun(t *testing.T) {
	w := newWire(t)
	w.on(func(rw http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer old" {
			rw.WriteHeader(http.StatusUnauthorized)
			return
		}
		rw.WriteHeader(http.StatusInternalServerError)
	})
	h := newHub(t, hub.Options{Policy: allow},
		hub.Server{Name: "fake", URL: w.URL, Tokens: &tokens{list: []string{"old", "new"}}})
	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrNoAnswer)
	ce := callError(t, err)
	assert.True(t, ce.Sent)
	assert.Equal(t, http.StatusInternalServerError, ce.HTTPStatus)
	assert.Equal(t, int32(2), w.calls.Load())
}

// slowRenewal has the new token only once the caller has given up.
type slowRenewal struct{ *tokens }

func (s slowRenewal) Rejected(ctx context.Context, token string, r hub.Rejection) error {
	<-ctx.Done()
	return s.tokens.Rejected(ctx, token, r)
}

func TestACallGivenUpBeforeItIsSentAgainHasNotRun(t *testing.T) {
	w := newWire(t)
	w.on(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusUnauthorized) })
	h := newHub(t, hub.Options{Policy: allow, Limits: hub.Limits{Call: 200 * time.Millisecond}},
		hub.Server{Name: "fake", URL: w.URL, Tokens: slowRenewal{&tokens{list: []string{"old", "new"}}}})
	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.False(t, callError(t, err).Sent)
	assert.Equal(t, int32(1), w.calls.Load())
}

func TestSignInRequired(t *testing.T) {
	for name, src := range map[string]*tokens{
		"refused":             {list: []string{"bad"}},
		"source cannot renew": {list: []string{"bad", "good"}, rejectOK: errors.New("SECRET")},
		"source has none":     {err: errors.New("SECRET")},
		"source panics":       {panics: true},
	} {
		t.Run(name, func(t *testing.T) {
			var s spy
			server := secured(t, &s, "good")
			h := newHub(t, hub.Options{Policy: allow}, withTokens(server, src))
			_, err := call(t, h, "fake__change", "")
			require.ErrorIs(t, err, hub.ErrSignInRequired)
			assert.Equal(t, `server "fake": sign-in required; sign in to it and call again`, err.Error())
			assert.Empty(t, s.calls())
			assert.Equal(t, hub.StateSignInRequired, h.Status()[0].State)
		})
	}
}

func TestTokenThatCannotBeHadNowIsNotASignIn(t *testing.T) {
	var s spy
	server := secured(t, &s, "good")
	h := newHub(t, hub.Options{Policy: allow}, withTokens(server, &tokens{err: hub.ErrUnavailable}))
	_, err := call(t, h, "fake__change", "")
	require.ErrorIs(t, err, hub.ErrUnavailable)
	assert.NotErrorIs(t, err, hub.ErrSignInRequired)
}

// received keeps the Authorization headers a server on another port was sent.
type received struct {
	mu      sync.Mutex
	headers []string
}

func (r *received) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.headers = append(r.headers, req.Header.Get("Authorization"))
	w.WriteHeader(http.StatusOK)
}

func TestTokenStaysOnItsOrigin(t *testing.T) {
	var other received
	elsewhere := httptest.NewServer(&other)
	t.Cleanup(elsewhere.Close)
	redirect := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	t.Cleanup(redirect.Close)

	var s spy
	first := secured(t, &s, "for-first")
	second := secured(t, &s, "for-second")
	one, two := withTokens(first, &tokens{list: []string{"for-first"}}), withTokens(second, &tokens{list: []string{"for-second"}})
	two.Name = "two"
	h := newHub(t, hub.Options{Policy: allow}, one, two,
		hub.Server{Name: "moved", URL: redirect.URL, Tokens: &tokens{list: []string{"for-moved"}}})
	_, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)

	assert.Empty(t, other.headers, "a redirect to another origin is not followed")
	for server, token := range map[*hubtest.Server]string{first: "for-first", second: "for-second"} {
		require.NotEmpty(t, server.Requests())
		for _, r := range server.Requests() {
			assert.Equal(t, "Bearer "+token, r.Header.Get("Authorization"))
		}
	}
}

// Errors and log lines are what a program prints. An address can hold a key.
func TestNothingSecretIsLoggedOrSaid(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Error(w, "BODYSECRET", http.StatusInternalServerError)
	}))
	t.Cleanup(ts.Close)
	var (
		mu    sync.Mutex
		lines []any
	)
	h := newHub(t, hub.Options{Log: func(l hub.Level, msg string, kv ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(append(lines, l, msg), kv...)
	}}, hub.Server{Name: "fake", URL: ts.URL + "/mcp?key=URLSECRET", Tokens: &tokens{list: []string{"TOKENSECRET"}}})
	_, err := h.Tool(t.Context(), "fake__change")
	require.ErrorIs(t, err, hub.ErrUnavailable)

	// The hub logs after it has answered the callers, so the line may still be on its way.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(lines, any("server not usable"))
	}, 10*time.Second, time.Millisecond)

	var printed strings.Builder
	printed.WriteString(err.Error())
	mu.Lock()
	defer mu.Unlock()
	for _, v := range lines {
		fmt.Fprintf(&printed, " %+v", v)
	}
	for _, secret := range []string{"URLSECRET", "TOKENSECRET", "BODYSECRET"} {
		assert.NotContains(t, printed.String(), secret)
	}
}

func TestRefusedInvalidServerSetChangesNothing(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{{Definition: &mcp.Tool{Name: "change"}}}})
	h := newHub(t, hub.Options{}, fake(server))
	for name, set := range map[string][]hub.Server{
		"name":     {{Name: "a__b", URL: "https://example.com"}},
		"address":  {{Name: "a", URL: "http://example.com/?key=URLSECRET"}},
		"userinfo": {{Name: "a", URL: "https://u:URLSECRET@example.com"}},
		"twice":    {{Name: "a", URL: "https://example.com"}, {Name: "a", URL: "https://example.org"}},
	} {
		err := h.SetServers(set)
		require.ErrorIs(t, err, hub.ErrInvalidServer, name)
		assert.NotContains(t, err.Error(), "URLSECRET")
	}
	require.Len(t, h.Status(), 1)
	assert.Equal(t, "fake", h.Status()[0].Name)

	_, err := hub.New(hub.Options{Name: "x"})
	require.Error(t, err)
}

// A server of the older transport names the address for messages itself.
func TestTokenStaysOffAnAddressTheServerNames(t *testing.T) {
	var other received
	elsewhere := httptest.NewServer(&other)
	t.Cleanup(elsewhere.Close)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: endpoint\ndata: "+elsewhere.URL+"/messages\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(ts.Close)
	h := newHub(t, hub.Options{Limits: hub.Limits{Connect: 500 * time.Millisecond}},
		hub.Server{Name: "old", URL: ts.URL, Tokens: &tokens{list: []string{"TOKENSECRET"}}})
	_, err := h.Tool(t.Context(), "old__a")
	require.ErrorIs(t, err, hub.ErrUnavailable)

	other.mu.Lock()
	defer other.mu.Unlock()
	require.NotEmpty(t, other.headers, "the message went where the server said")
	for _, header := range other.headers {
		assert.Empty(t, header)
	}
}
