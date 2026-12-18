// Package testutil provides shared HTTP, SSE, and OAuth 2.1 mock servers and
// transport helpers for mcp-hub tests. It has zero dependencies on internal/*
// packages and must only be imported by *_test.go files.
package testutil

import (
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

// ShortTempDir creates a short temporary directory under /tmp so macOS Unix
// domain socket paths never exceed the 104-byte sun_path limit, and registers
// removal with tb.Cleanup.
func ShortTempDir(tb testing.TB, prefix string) string {
	tb.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	require.NoError(tb, err)
	tb.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

// RoundTripFunc adapts a function to http.RoundTripper.
type RoundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip invokes f(req).
func (f RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// TrackingReadCloser wraps an io.Reader and atomically records bytes read and Close calls.
type TrackingReadCloser struct {
	r      io.Reader
	closed atomic.Bool
	readN  atomic.Int64
}

// NewTrackingReadCloser constructs a TrackingReadCloser backed by body.
func NewTrackingReadCloser(body string) *TrackingReadCloser {
	return &TrackingReadCloser{r: strings.NewReader(body)}
}

// Read reads from the underlying body and atomically adds the read byte count.
func (c *TrackingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.readN.Add(int64(n))
	return n, err
}

// Close records that the body was closed.
func (c *TrackingReadCloser) Close() error {
	c.closed.Store(true)
	return nil
}

// BytesRead returns the total number of bytes read so far.
func (c *TrackingReadCloser) BytesRead() int64 {
	return c.readN.Load()
}

// Closed reports whether Close has been called.
func (c *TrackingReadCloser) Closed() bool {
	return c.closed.Load()
}

// LegacySSEHandler wraps sse so initial Streamable HTTP POST probes (without
// a sessionid query parameter) return postRejectCode (default 405) to trigger
// legacy SSE fallback.
func LegacySSEHandler(sse *mcp.SSEHandler, postRejectCode int) http.Handler {
	if postRejectCode <= 0 {
		postRejectCode = http.StatusMethodNotAllowed
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
			http.Error(w, http.StatusText(postRejectCode), postRejectCode)
			return
		}
		sse.ServeHTTP(w, r)
	})
}

// RequireBearerAuth enforces "Authorization: Bearer <expectedToken>" on next.
// When expectedToken is empty, next is returned unchanged.
func RequireBearerAuth(expectedToken string, next http.Handler) http.Handler {
	if expectedToken == "" {
		return next
	}
	wantHeader := "Bearer " + expectedToken
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != wantHeader {
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
