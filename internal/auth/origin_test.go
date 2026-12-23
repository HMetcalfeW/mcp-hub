package auth

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// statusBase records what reached it and answers with status.
type statusBase struct {
	status int
	got    []*http.Request
}

func (b *statusBase) RoundTrip(req *http.Request) (*http.Response, error) {
	b.got = append(b.got, req)
	return &http.Response{StatusCode: b.status, Body: http.NoBody}, nil
}

func originRequest(t *testing.T, target string) *http.Request {
	t.Helper()
	u, err := url.Parse(target)
	require.NoError(t, err)
	return &http.Request{Method: http.MethodPost, URL: u, Header: http.Header{"Authorization": {"Bearer secret"}}}
}

func TestOriginRoundTripper(t *testing.T) {
	tests := []struct {
		endpoint, target string
		same             bool
	}{
		{"https://mcp.example.com/mcp", "https://mcp.example.com/other?q=1", true},
		{"https://mcp.example.com/mcp", "https://MCP.Example.COM/mcp", true},
		{"https://mcp.example.com/mcp", "HTTPS://mcp.example.com/mcp", true},
		{"https://mcp.example.com/mcp", "https://mcp.example.com:443/mcp", true},
		{"https://mcp.example.com:443/mcp", "https://mcp.example.com/mcp", true},
		{"http://localhost/mcp", "http://localhost:80/mcp", true},
		{"http://[::1]:8080/mcp", "http://[::1]:8080/x", true},
		{"https://mcp.example.com/mcp", "https://user@mcp.example.com/mcp", true},

		{"https://mcp.example.com/mcp", "https://evil.example.com/mcp", false},
		{"https://mcp.example.com/mcp", "https://sub.mcp.example.com/mcp", false},
		{"https://mcp.example.com/mcp", "https://mcp.example.com.evil.test/mcp", false},
		{"https://mcp.example.com/mcp", "https://mcp.example.com./mcp", false},
		{"https://mcp.example.com/mcp", "https://mcp.example.com:8443/mcp", false},
		{"https://mcp.example.com/mcp", "http://mcp.example.com/mcp", false},
		{"https://mcp.example.com/mcp", "http://mcp.example.com:443/mcp", false},
		{"https://mcp.example.com/mcp", "https://mcp.example.com@evil.example.com/mcp", false},
		{"https://mcp.example.com/mcp", "https://mcp.example.com:443@evil.example.com/mcp", false},
		{"http://localhost:8080/mcp", "http://127.0.0.1:8080/mcp", false},
		// Unicode case folding calls these equal. DNS does not.
		{"https://status.example.com/mcp", "https://\u017ftatus.example.com/mcp", false},
		{"https://key.example.com/mcp", "https://\u212Aey.example.com/mcp", false},
		{"://bad", "https://mcp.example.com/mcp", false},
	}
	for _, tc := range tests {
		base := &statusBase{status: http.StatusAccepted}
		rt := NewOriginRoundTripper("srv", tc.endpoint, base)
		req := originRequest(t, tc.target)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Len(t, base.got, 1)
		want := ""
		if tc.same {
			want = "Bearer secret"
		}
		assert.Equal(t, want, base.got[0].Header.Get("Authorization"), "%s -> %s", tc.endpoint, tc.target)
		assert.Equal(t, "Bearer secret", req.Header.Get("Authorization"), "the caller's request is left alone")
	}
}

func TestOriginRoundTripperBlamesTheAddress(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		rt := NewOriginRoundTripper("srv", "https://mcp.example.com/mcp", &statusBase{status: status})
		_, err := rt.RoundTrip(originRequest(t, "https://u:p@other.example.com:8443/messages?session=secret")) //nolint:bodyclose // an error
		require.ErrorIs(t, err, ErrOffOrigin)
		require.NotErrorIs(t, err, ErrAuthRequired)
		assert.EqualError(t, err, fmt.Sprintf(`request outside the server's origin: server "srv" named the message address `+
			`https://other.example.com:8443, which was sent no token and answered HTTP %d`, status))
	}
}

func TestOriginRoundTripperRedirects(t *testing.T) {
	const endpoint = "https://mcp.example.com/mcp"
	tests := []struct {
		name, from, to string
		refused        bool
	}{
		{"within the server", endpoint, "https://mcp.example.com/mcp/", false},
		{"within a named address", "https://other.example.com/a", "https://other.example.com/a/", false},
		{"away from the server", endpoint, "https://other.example.com/x?code=secret", true},
		{"back to the server", "https://other.example.com/a", endpoint, true},
		// An unknown origin of the redirect counts as the server's.
		{"from nowhere", "", "https://other.example.com/x", true},
	}
	for _, tc := range tests {
		base := &statusBase{status: http.StatusAccepted}
		req := originRequest(t, tc.to)
		req.Response = &http.Response{}
		if tc.from != "" {
			req.Response.Request = originRequest(t, tc.from)
		}
		body := &closeRecorder{Reader: strings.NewReader("secret-body")}
		req.Body = body
		resp, err := NewOriginRoundTripper("srv", endpoint, base).RoundTrip(req)
		if !tc.refused {
			require.NoError(t, err, tc.name)
			require.NoError(t, resp.Body.Close())
			continue
		}
		require.ErrorIs(t, err, ErrOffOrigin, tc.name)
		assert.NotContains(t, err.Error(), "secret", tc.name)
		assert.Empty(t, base.got, tc.name)
		assert.True(t, body.closed, tc.name)
	}
}

type closeRecorder struct {
	*strings.Reader
	closed bool
}

func (c *closeRecorder) Close() error { c.closed = true; return nil }
