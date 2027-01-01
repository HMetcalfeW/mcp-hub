package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

const keyedAddress = "http://h/p-K3y/mcp?k=K3y"

// What a server wrote can look like what net/url or the HTTP client writes.
const itsOwnWords = `failed to parse "deploy.yaml": did not find expected key at line 3, column 7
Hint, indent the list; Get "https://api.test/repos/x": 404`

func TestCleanErrorLeavesAServersAnswer(t *testing.T) {
	answered := &jsonrpc.Error{Code: -32000, Message: itsOwnWords, Data: json.RawMessage(`{"a":1}`)}
	err := fmt.Errorf(`calling "tools/call": %w`, answered)

	assert.Same(t, err, cleanError(err, keyedAddress))
}

func TestCleanErrorCutsTheAddressAServerEchoes(t *testing.T) {
	answered := &jsonrpc.Error{
		Code:    -32000,
		Message: itsOwnWords + " at " + keyedAddress,
		Data:    json.RawMessage(`{"at":"/p-K3y/mcp?k=K3y"}`),
	}
	sent := &url.Error{Op: "Post", URL: keyedAddress, Err: context.Canceled}
	err := fmt.Errorf("sending: %w: %w", answered, sent)

	// Cleaning what is already clean changes nothing: connecting does it again.
	clean := cleanError(cleanError(err, keyedAddress), keyedAddress)

	want := itsOwnWords + " at http://h"
	require.EqualError(t, clean, "sending: "+want+`: Post "http://h": context canceled`)
	require.ErrorIs(t, clean, context.Canceled)
	require.ErrorIs(t, clean, answered)
	var found *jsonrpc.Error
	require.ErrorAs(t, fmt.Errorf("list: %w", clean), &found)
	assert.Equal(t, want, found.Message)
	assert.Equal(t, answered.Data, found.Data, "the data is for the caller")
	assert.Contains(t, answered.Message, "K3y", "the server's error itself is not written to")
}

func TestCleanErrorCutsWhatStandsBeforeAServersWords(t *testing.T) {
	answered := &jsonrpc.Error{Code: -32000, Message: itsOwnWords}

	clean := cleanError(fmt.Errorf(`Post "http://elsewhere/K3y": %w`, answered), keyedAddress)

	require.EqualError(t, clean, `Post "http://elsewhere": `+itsOwnWords)
}

// A path can decode to bytes that are not UTF-8. Connecting to an older server
// has an error on the way, which the address is cut from.
func TestConnectToAnAddressWhosePathIsNotUTF8(t *testing.T) {
	server := newTestHTTPMCPServer(new(atomic.Int32))
	inner := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"server/discover"`)) {
			http.Error(w, "no such method", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		inner.ServeHTTP(w, r)
	}))

	_, err := newTestPool(t, Options{}).Acquire(t.Context(), "", "",
		UpstreamSpec{Name: "latin", Transport: "http", URL: ts.URL + "/caf%E9/mcp", Scope: ScopeShared})

	require.NoError(t, err)
}

// The data of this error holds the link a person opens to sign in.
func TestCleanErrorKeepsTheLinksToOpen(t *testing.T) {
	for _, link := range []string{
		"http://host/github/mcp?user=1",
		"https://login.test/oauth/github/authorize",
	} {
		answered := &jsonrpc.Error{
			Code:    mcp.CodeURLElicitationRequired,
			Message: "sign in at http://host/github/mcp/connect",
			Data:    json.RawMessage(`{"elicitations":[{"mode":"url","url":"` + link + `"}]}`),
		}

		var found *jsonrpc.Error
		require.ErrorAs(t, cleanError(fmt.Errorf("call: %w", answered), "http://host/github/mcp"), &found)

		assert.Equal(t, answered.Data, found.Data)
		assert.Equal(t, "sign in at http://host", found.Message)
	}
}

func TestCleanErrorOfACommandChangesNothing(t *testing.T) {
	err := errors.New(itsOwnWords)
	assert.Same(t, err, cleanError(err, ""))
	require.NoError(t, cleanError(nil, keyedAddress))
}

func TestCleanErrorWithoutJSONRPCError(t *testing.T) {
	t.Run("strips address from non-JSON-RPC error", func(t *testing.T) {
		err := errors.New("dial failed: " + keyedAddress)
		clean := cleanError(err, keyedAddress)
		require.EqualError(t, clean, "dial failed: http://h")
		var rpc *jsonrpc.Error
		assert.NotErrorAs(t, clean, &rpc)
	})

	t.Run("leaves clean non-JSON-RPC error intact", func(t *testing.T) {
		err := errors.New("plain failure")
		assert.Same(t, err, cleanError(err, keyedAddress))
	})
}

func TestCleanErrorTypedNilJSONRPCError(t *testing.T) {
	t.Run("direct typed-nil JSON-RPC error does not panic", func(t *testing.T) {
		var typedNil *jsonrpc.Error
		assert.Same(t, typedNil, cleanError(typedNil, keyedAddress))
	})

	t.Run("wrapped typed-nil JSON-RPC error does not panic", func(t *testing.T) {
		var typedNil *jsonrpc.Error
		err := fmt.Errorf("wrap: %w", typedNil)
		clean := cleanError(err, keyedAddress)
		assert.Same(t, err, clean)
		assert.EqualError(t, clean, "wrap: <nil>")
	})

	t.Run("wrapped typed-nil JSON-RPC error still strips address", func(t *testing.T) {
		var typedNil *jsonrpc.Error
		err := fmt.Errorf("wrap %s: %w", keyedAddress, typedNil)
		clean := cleanError(err, keyedAddress)
		require.EqualError(t, clean, "wrap http://h: <nil>")
		var rpc *jsonrpc.Error
		require.ErrorAs(t, clean, &rpc)
		assert.Nil(t, rpc)
	})
}

func TestQuotingHandlerCleansWhatIsLogged(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(quotingHandler{slog.NewTextHandler(&out, nil), keyedAddress})
	for name, l := range map[string]*slog.Logger{
		"plain": logger, "with": logger.With("a", 1), "group": logger.WithGroup("g"),
	} {
		out.Reset()
		l.Error(`failed to connect: Get "http://h/K3y": EOF, no page at `+keyedAddress,
			"error", &url.Error{Op: "Get", URL: "http://h/K3y", Err: io.EOF})

		assert.NotContains(t, out.String(), "K3y", name)
		assert.Contains(t, out.String(), "failed to connect", name)
	}
}

func TestStreamTokenErrorKeepsTheKeyOut(t *testing.T) {
	source := &changingToken{}
	source.set("", &url.Error{Op: "Post", URL: keyedAddress, Err: io.EOF})
	client := &http.Client{Transport: auth.NewTokenLayer(keyedAddress, source).Over(http.DefaultTransport)}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, keyedAddress, nil)
	require.NoError(t, err)

	g := &standaloneStreamGuard{}
	resp, _, why := g.open(t.Context(), func() {}, client, req, "", time.Second) //nolint:bodyclose // there is none

	require.Nil(t, resp)
	assert.Equal(t, `Get "http://h": no access token`, why)
}
