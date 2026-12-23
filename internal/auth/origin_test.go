package auth

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingBase struct{ calls int }

func (b *countingBase) RoundTrip(*http.Request) (*http.Response, error) {
	b.calls++
	return nil, errors.New("sent")
}

func TestOriginRoundTripper(t *testing.T) {
	tests := []struct {
		endpoint, target string
		sent             bool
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
		base := &countingBase{}
		rt := NewOriginRoundTripper("srv", tc.endpoint, base)
		target, err := url.Parse(tc.target)
		require.NoError(t, err)
		body := &closeRecorder{Reader: strings.NewReader("secret-body")}
		req := &http.Request{Method: http.MethodPost, URL: target, Header: http.Header{}, Body: body}
		_, err = rt.RoundTrip(req) //nolint:bodyclose // the base never returns a response
		require.Error(t, err)
		if tc.sent {
			assert.Equal(t, 1, base.calls, "%s -> %s", tc.endpoint, tc.target)
			continue
		}
		assert.Zero(t, base.calls, "%s -> %s", tc.endpoint, tc.target)
		assert.True(t, body.closed)
		assert.EqualError(t, err, `server "srv": request refused: it leaves the server's origin`)
	}
}

type closeRecorder struct {
	*strings.Reader
	closed bool
}

func (c *closeRecorder) Close() error { c.closed = true; return nil }
