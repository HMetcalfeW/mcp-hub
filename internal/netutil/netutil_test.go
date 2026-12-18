package netutil

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateHTTPURL(t *testing.T) {
	t.Parallel()
	valid := []string{
		"https://mcp.example.com/v1",
		"HTTPS://MCP.EXAMPLE.COM:8443/mcp?mode=stream",
		"http://localhost:8080/mcp",
		"http://LOCALHOST:8080/mcp",
		"HTTP://LocalHost/mcp",
		"http://127.0.0.1:8080/mcp",
		"http://127.0.0.2:9000/mcp",
		"http://[::1]:8080/mcp",
		"http://[::1]/mcp",
		"http://[::ffff:127.0.0.1]:8080/mcp",
	}
	for _, raw := range valid {
		t.Run("valid/"+raw, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateHTTPURL(raw))
		})
	}

	invalid := []struct {
		name, raw, errMsg string
		substr            bool
		redact            []string
	}{
		{"empty", "", "http url is required", false, nil},
		{"whitespace only", "   \t\n ", "http url is required", false, nil},
		{"trailing space", "https://example.com/mcp ", "http url must not contain whitespace", false, nil},
		{"embedded space", "https://example.com/a b", "http url must not contain whitespace", false, nil},
		{"embedded tab", "https://example.com/\tmcp", "http url must not contain whitespace", false, nil},
		{"malformed", "http://[::1", "invalid http url:", true, nil},
		{"malformed secret redacted", "https://alice:super-secret-malformed@[::1", "invalid http url:", true, []string{"super-secret-malformed", "alice"}},
		{"control char secret redacted", "https://alice:ctrl-secret@example.com/\x7f", "invalid http url:", true, []string{"ctrl-secret", "alice"}},
		{"user:pass redacted", "https://user:super-secret-pass@example.com/mcp", "http url must not contain embedded credentials", false, []string{"super-secret-pass", "user"}},
		{"user only redacted", "https://secretuser@example.com/mcp", "http url must not contain embedded credentials", false, []string{"secretuser"}},
		{"pass only redacted", "https://:only-secret@example.com/mcp", "http url must not contain embedded credentials", false, []string{"only-secret"}},
		{"fragment", "https://example.com/mcp#section", "http url must not contain a fragment", false, nil},
		{"empty trailing hash", "https://example.com/mcp#", "http url must not contain a fragment", false, nil},
		{"missing host", "https:///mcp", "http url requires a host", false, nil},
		{"relative path", "/mcp", "http url requires a host", false, nil},
		{"http domain", "http://example.com/mcp", `http url requires https or loopback http host, got "example.com"`, false, nil},
		{"http lookalike", "http://localhost.evil.com/mcp", `http url requires https or loopback http host, got "localhost.evil.com"`, false, nil},
		{"http private ip", "http://10.0.0.1/mcp", `http url requires https or loopback http host, got "10.0.0.1"`, false, nil},
		{"http unspecified", "http://0.0.0.0:8080/mcp", `http url requires https or loopback http host, got "0.0.0.0"`, false, nil},
		{"http non-loopback ipv6", "http://[2001:db8::1]:8080/mcp", `http url requires https or loopback http host, got "2001:db8::1"`, false, nil},
		{"http mapped private ipv6", "http://[::ffff:10.0.0.1]:8080/mcp", `http url requires https or loopback http host, got "::ffff:10.0.0.1"`, false, nil},
		{"ws scheme", "ws://localhost:8080/mcp", `unsupported http url scheme "ws" (must be https, or http for loopback)`, false, nil},
		{"ftp scheme", "ftp://localhost/mcp", `unsupported http url scheme "ftp" (must be https, or http for loopback)`, false, nil},
		{"missing scheme", "//localhost:8080/mcp", `unsupported http url scheme "" (must be https, or http for loopback)`, false, nil},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateHTTPURL(tc.raw)
			if tc.substr {
				require.ErrorContains(t, err, tc.errMsg)
			} else {
				require.EqualError(t, err, tc.errMsg)
			}
			for _, secret := range tc.redact {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func TestIsLoopbackHost(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"localhost", "LOCALHOST", "LocalHost", "127.0.0.1", "127.0.0.2", "127.255.255.254", "::1", "0:0:0:0:0:0:0:1", "::ffff:127.0.0.1"} {
		t.Run("true/"+host, func(t *testing.T) {
			t.Parallel()
			assert.True(t, IsLoopbackHost(host))
		})
	}
	for _, host := range []string{"", "example.com", "localhost.evil.com", "sub.localhost", "localhost.", "0.0.0.0", "10.0.0.1", "::", "2001:db8::1", "::ffff:10.0.0.1", "[::1]", "127.0.0.1:8080"} {
		t.Run("false/"+host, func(t *testing.T) {
			t.Parallel()
			assert.False(t, IsLoopbackHost(host))
		})
	}
}

func TestValidateEnvVarName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"A", "z", "_", "_FOO_1", "API_TOKEN", "a1_B2_c3"} {
		t.Run("valid/"+name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, ValidateEnvVarName("env", name))
		})
	}
	invalid := []struct {
		name, field, envName, errExact string
		redact                         []string
	}{
		{"key=value", "auth_env", "KEY=supersecret", `auth_env for "KEY" must be a variable name only (no '=')`, []string{"supersecret"}},
		{"multi equals", "env", "TOKEN=part1=supersecret", `env for "TOKEN" must be a variable name only (no '=')`, []string{"part1", "supersecret"}},
		{"leading equals", "auth_env", "=supersecret", `auth_env for "" must be a variable name only (no '=')`, []string{"supersecret"}},
		{"empty", "env", "", `invalid env variable name ""`, nil},
		{"leading digit", "env", "1BAD", `invalid env variable name "1BAD"`, nil},
		{"hyphen", "auth_env", "BAD-NAME", `invalid auth_env variable name "BAD-NAME"`, nil},
		{"dot", "env", "BAD.NAME", `invalid env variable name "BAD.NAME"`, nil},
		{"space", "env", "BAD NAME", `invalid env variable name "BAD NAME"`, nil},
		{"non-ascii", "env", "CAFÉ", `invalid env variable name "CAFÉ"`, nil},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateEnvVarName(tc.field, tc.envName)
			require.EqualError(t, err, tc.errExact)
			for _, secret := range tc.redact {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func TestValidateEnvVarNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, field string
		names       []string
		errExact    string
		redact      []string
	}{
		{"nil slice", "env", nil, "", nil},
		{"empty slice", "env", []string{}, "", nil},
		{"unique valid", "env", []string{"_FOO_1", "API_TOKEN", "lower_2"}, "", nil},
		{"duplicate", "env", []string{"FOO", "BAR", "FOO"}, `duplicate env variable "FOO"`, nil},
		{"invalid entry", "env", []string{"FOO", "1BAD"}, `invalid env variable name "1BAD"`, nil},
		{"key=value redacted", "env", []string{"FOO", "API_KEY=supersecret-val"}, `env for "API_KEY" must be a variable name only (no '=')`, []string{"supersecret-val"}},
		{"invalid before dup", "auth_env", []string{"BAD-VAR", "FOO", "FOO"}, `invalid auth_env variable name "BAD-VAR"`, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateEnvVarNames(tc.field, tc.names)
			if tc.errExact == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.errExact)
			for _, secret := range tc.redact {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

type fakeReadCloser struct {
	remaining, readBytes int64
	closed               bool
	readErr, closeErr    error
}

func (f *fakeReadCloser) Read(p []byte) (int, error) {
	if f.remaining <= 0 {
		if f.readErr != nil {
			return 0, f.readErr
		}
		return 0, io.EOF
	}
	n := min(int64(len(p)), f.remaining)
	f.remaining -= n
	f.readBytes += n
	return int(n), nil
}

func (f *fakeReadCloser) Close() error {
	f.closed = true
	return f.closeErr
}

func TestDrainAndClose(t *testing.T) {
	t.Parallel()
	t.Run("nil body is no-op", func(t *testing.T) {
		t.Parallel()
		assert.NotPanics(t, func() {
			DrainAndClose(nil, 0)
			DrainAndClose(nil, 128)
		})
	})

	tests := []struct {
		name              string
		size, maxB, wantN int64
		readErr, closeErr error
	}{
		{"small body", 128, 0, 128, nil, nil},
		{"empty body", 0, 0, 0, nil, nil},
		{"128 KiB capped at default 64 KiB (max=0)", 128 << 10, 0, DefaultMaxDrainBytes, nil, nil},
		{"128 KiB capped at default 64 KiB (max<0)", 128 << 10, -1, DefaultMaxDrainBytes, nil, nil},
		{"128 KiB custom cap", 128 << 10, 1024, 1024, nil, nil},
		{"read error still closes", 64, 0, 64, errors.New("boom read"), nil},
		{"close error ignored", 32, 0, 32, nil, errors.New("boom close")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := &fakeReadCloser{remaining: tc.size, readErr: tc.readErr, closeErr: tc.closeErr}
			DrainAndClose(body, tc.maxB)
			assert.Equal(t, tc.wantN, body.readBytes)
			assert.True(t, body.closed)
		})
	}
}
