package netutil

import (
	"errors"
	"io"
	"net/http"
	"strings"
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
		{"http zoned ipv6 loopback", "http://[::1%25lo0]:8080/mcp", `http url requires https or loopback http host, got "::1%lo0"`, false, nil},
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
	for _, host := range []string{
		"localhost", "LOCALHOST", "LocalHost",
		"127.0.0.0", "127.0.0.1", "127.0.0.2", "127.255.255.254", "127.255.255.255",
		"::1", "0:0:0:0:0:0:0:1", "::ffff:127.0.0.1",
	} {
		t.Run("true/"+host, func(t *testing.T) {
			t.Parallel()
			assert.True(t, IsLoopbackHost(host))
		})
	}
	for _, host := range []string{
		"", "example.com", "localhost.evil.com", "sub.localhost", "localhost.",
		"127.0.0.1.nip.io", "0.0.0.0", "10.0.0.1", "192.168.1.5",
		"::", "2001:db8::1", "::ffff:10.0.0.1",
		"::1%lo0", "::1%eth0", "::1%25lo0", "0:0:0:0:0:0:0:1%lo0", "::ffff:127.0.0.1%lo0", "::1%",
		"[::1]", "127.0.0.1:8080",
	} {
		t.Run("false/"+host, func(t *testing.T) {
			t.Parallel()
			assert.False(t, IsLoopbackHost(host))
		})
	}
}

func TestValidateLoopbackListenAddr(t *testing.T) {
	t.Parallel()
	valid := []struct {
		addr, wantHost, wantPort string
	}{
		{"127.0.0.1:0", "127.0.0.1", "0"},
		{"127.0.0.1:8765", "127.0.0.1", "8765"},
		{"127.0.1.1:9000", "127.0.1.1", "9000"},
		{"127.255.255.254:65535", "127.255.255.254", "65535"},
		{"[::1]:0", "::1", "0"},
		{"[::1]:8765", "::1", "8765"},
		{"[0:0:0:0:0:0:0:1]:8080", "0:0:0:0:0:0:0:1", "8080"},
		{"[::ffff:127.0.0.1]:8765", "::ffff:127.0.0.1", "8765"},
		{"localhost:8765", "localhost", "8765"},
		{"LOCALHOST:8080", "LOCALHOST", "8080"},
		{"LocalHost:0", "LocalHost", "0"},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.addr, func(t *testing.T) {
			t.Parallel()
			host, port, err := ValidateLoopbackListenAddr(tc.addr)
			require.NoError(t, err)
			assert.Equal(t, tc.wantHost, host)
			assert.Equal(t, tc.wantPort, port)
		})
	}

	invalid := []struct {
		name, addr, errContains string
	}{
		{"empty", "", "listen address is required"},
		{"whitespace only", "   \t ", "listen address is required"},
		{"leading space", " 127.0.0.1:8080", "must not contain whitespace"},
		{"trailing space", "127.0.0.1:8080 ", "must not contain whitespace"},
		{"embedded space", "127.0.0.1 :8080", "must not contain whitespace"},
		{"empty host", ":8080", "requires an explicit loopback host"},
		{"empty bracketed host", "[]:8080", "requires an explicit loopback host"},
		{"unspecified ipv4", "0.0.0.0:8080", "not a loopback address"},
		{"unspecified ipv4 zero port", "0.0.0.0:0", "not a loopback address"},
		{"unspecified ipv6", "[::]:8080", "IPv6 loopback"},
		{"lan ipv4 192", "192.168.1.5:8080", "not a loopback address"},
		{"lan ipv4 10", "10.0.0.1:8080", "not a loopback address"},
		{"public ipv6", "[2001:db8::1]:8080", "IPv6 loopback"},
		{"domain", "example.com:8080", "not a loopback address"},
		{"dns rebinding nip.io", "127.0.0.1.nip.io:8080", "not a loopback address"},
		{"dns rebinding localhost suffix", "localhost.evil.com:8080", "not a loopback address"},
		{"dns rebinding subdomain", "sub.localhost:8080", "not a loopback address"},
		{"missing port ipv4", "127.0.0.1", "invalid listen address"},
		{"missing port localhost", "localhost", "invalid listen address"},
		{"missing port ipv6", "[::1]", "invalid listen address"},
		{"empty port ipv4", "127.0.0.1:", "port is required"},
		{"empty port ipv6", "[::1]:", "port is required"},
		{"unbracketed ipv6 with port", "::1:8080", "invalid listen address"},
		{"unbracketed ipv6 bare", "::1", "invalid listen address"},
		{"malformed bracket", "[::1", "invalid listen address"},
		{"bracketed localhost", "[localhost]:8080", "IPv6 loopback"},
		{"bracketed ipv4", "[127.0.0.1]:8080", "IPv6 loopback"},
		{"ipv6 zone id", "[::1%lo0]:8080", "IPv6 loopback"},
		{"ipv6 percent-encoded zone", "[::1%25lo0]:8080", "IPv6 loopback"},
		{"ipv4-mapped ipv6 zone id", "[::ffff:127.0.0.1%lo0]:8080", "IPv6 loopback"},
		{"alpha port", "127.0.0.1:abc", "must be numeric"},
		{"named service port", "127.0.0.1:http", "must be numeric"},
		{"negative port", "127.0.0.1:-1", "must be numeric"},
		{"plus-signed port", "127.0.0.1:+80", "must be numeric"},
		{"non-ascii digit port", "127.0.0.1:８０", "must be numeric"},
		{"port above max", "127.0.0.1:65536", "out of range"},
		{"port int overflow", "127.0.0.1:999999999999999999999999", "out of range"},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			host, port, err := ValidateLoopbackListenAddr(tc.addr)
			require.ErrorContains(t, err, tc.errContains)
			assert.Empty(t, host)
			assert.Empty(t, port)
		})
	}
}

func TestValidateLoopbackHostHeader(t *testing.T) {
	t.Parallel()
	valid := []string{
		"localhost",
		"LOCALHOST",
		"LocalHost",
		"localhost:8765",
		"LOCALHOST:1",
		"localhost:65535",
		"127.0.0.1",
		"127.0.0.1:8765",
		"127.0.1.1:80",
		"127.255.255.254:65535",
		"[::1]",
		"[::1]:8765",
		"[0:0:0:0:0:0:0:1]",
		"[::ffff:127.0.0.1]",
		"[::ffff:127.0.0.1]:8765",
	}
	for _, host := range valid {
		t.Run("valid/"+host, func(t *testing.T) {
			t.Parallel()
			assert.NoError(t, ValidateLoopbackHostHeader(host))
		})
	}

	invalid := []struct {
		name, hostHeader, errContains string
	}{
		{"empty", "", "host header is required"},
		{"whitespace only", " \t ", "host header is required"},
		{"embedded space", "127.0.0.1 evil.com", "must not contain whitespace"},
		{"leading space", " localhost", "must not contain whitespace"},
		{"crlf injection", "localhost\r\n", "must not contain whitespace"},
		{"non-loopback domain", "evil.com", "not a loopback address"},
		{"non-loopback domain with port", "evil.com:8765", "not a loopback address"},
		{"dns rebinding nip.io", "127.0.0.1.nip.io:8765", "not a loopback address"},
		{"dns rebinding localhost suffix", "localhost.evil.com", "not a loopback address"},
		{"dns rebinding subdomain", "sub.localhost", "not a loopback address"},
		{"trailing dot localhost", "localhost.", "not a loopback address"},
		{"unspecified ipv4", "0.0.0.0", "not a loopback address"},
		{"unspecified ipv4 with port", "0.0.0.0:8765", "not a loopback address"},
		{"unspecified ipv6", "[::]", "not a loopback address"},
		{"unspecified ipv6 with port", "[::]:8765", "not a loopback address"},
		{"lan ipv4", "192.168.1.5:8765", "not a loopback address"},
		{"public ipv6", "[2001:db8::1]:8765", "not a loopback address"},
		{"empty host with port", ":8765", "requires a loopback host"},
		{"empty brackets", "[]", "requires a loopback host"},
		{"empty brackets with port", "[]:8765", "requires a loopback host"},
		{"unbracketed ipv6 bare", "::1", "invalid host header"},
		{"unbracketed ipv6 with port", "::1:8765", "invalid host header"},
		{"unclosed bracket", "[::1", "invalid host header"},
		{"nested brackets", "[[::1]]", "not a loopback address"},
		{"double closing bracket", "[::1]]", "not a loopback address"},
		{"stray trailing bracket after port", "[::1]:80]", "not a loopback address"},
		{"trailing garbage after bracket", "[::1]extra", "invalid host header"},
		{"bracketed localhost", "[localhost]", "not a loopback address"},
		{"bracketed ipv4", "[127.0.0.1]", "not a loopback address"},
		{"bracketed localhost with port", "[localhost]:8765", "not a loopback address"},
		{"bracketed ipv4 with port", "[127.0.0.1]:8765", "not a loopback address"},
		{"ipv6 zone bare", "[::1%lo0]", "not a loopback address"},
		{"ipv6 zone with port", "[::1%lo0]:8765", "not a loopback address"},
		{"ipv6 encoded zone with port", "[::1%25lo0]:8765", "not a loopback address"},
		{"ipv4-mapped ipv6 zone", "[::ffff:127.0.0.1%lo0]", "not a loopback address"},
		{"zero port", "localhost:0", "out of range"},
		{"ipv6 zero port", "[::1]:0", "out of range"},
		{"port above max", "localhost:99999", "out of range"},
		{"empty port", "localhost:", "port is required"},
		{"ipv6 empty port", "[::1]:", "port is required"},
		{"ipv6 bad port", "[::1]:bad", "must be numeric"},
		{"named service port", "localhost:http", "must be numeric"},
		{"plus-signed port", "localhost:+80", "must be numeric"},
		{"negative port", "localhost:-1", "must be numeric"},
		{"extra colon port", "127.0.0.1:8080:9090", "invalid host header"},
		{"userinfo smuggling", "user@localhost", "not a loopback address"},
		{"path smuggling", "127.0.0.1/mcp", "not a loopback address"},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLoopbackHostHeader(tc.hostHeader)
			require.ErrorContains(t, err, tc.errContains)
		})
	}
}

func TestValidateLoopbackOriginHeader(t *testing.T) {
	t.Parallel()
	valid := []string{
		"http://localhost",
		"https://localhost",
		"http://localhost:3000",
		"HTTP://LOCALHOST:3000",
		"https://127.0.0.1",
		"https://127.0.0.1:8443",
		"http://127.0.1.1:1",
		"http://[::1]",
		"http://[::1]:5173",
		"HTTPS://[::1]:65535",
		"http://[::ffff:127.0.0.1]:8080",
	}
	for _, origin := range valid {
		t.Run("valid/"+origin, func(t *testing.T) {
			t.Parallel()
			assert.NoError(t, ValidateLoopbackOriginHeader(origin))
		})
	}

	invalid := []struct {
		name, origin, errContains string
		redact                    []string
	}{
		{"empty", "", "origin header is required", nil},
		{"whitespace only", "   \t ", "origin header is required", nil},
		{"multiple space-separated origins", "http://localhost:3000 http://evil.com", "must not contain whitespace", nil},
		{"multiple comma-space origins", "http://localhost:3000, http://evil.com", "must not contain whitespace", nil},
		{"multiple comma origins", "http://localhost:3000,http://evil.com", "invalid origin header", nil},
		{"multiple comma bare origins", "http://localhost,http://127.0.0.1", "must not contain a path", nil},
		{"leading space", " http://localhost", "must not contain whitespace", nil},
		{"trailing newline", "http://localhost\n", "must not contain whitespace", nil},
		{"null lowercase", "null", `"null" is not allowed`, nil},
		{"null uppercase", "NULL", `"null" is not allowed`, nil},
		{"null mixed case", "Null", `"null" is not allowed`, nil},
		{"external domain", "https://evil.com", "not a loopback address", nil},
		{"dns rebinding evil suffix", "http://127.0.0.1.evil.com", "not a loopback address", nil},
		{"dns rebinding nip.io", "http://127.0.0.1.nip.io:3000", "not a loopback address", nil},
		{"dns rebinding localhost suffix", "http://localhost.evil.com:3000", "not a loopback address", nil},
		{"unspecified ipv4", "http://0.0.0.0:3000", "not a loopback address", nil},
		{"unspecified ipv6", "http://[::]:3000", "not a loopback address", nil},
		{"lan ipv4", "http://192.168.1.5:3000", "not a loopback address", nil},
		{"file scheme", "file:///etc/passwd", "requires http or https scheme", nil},
		{"ws scheme", "ws://localhost:3000", "requires http or https scheme", nil},
		{"wss scheme", "wss://127.0.0.1:3000", "requires http or https scheme", nil},
		{"ftp scheme", "ftp://localhost", "requires http or https scheme", nil},
		{"javascript scheme", "javascript:alert(1)", "requires http or https scheme", nil},
		{"missing scheme", "//localhost:3000", "requires http or https scheme", nil},
		{"opaque http", "http:localhost", "must not be opaque", nil},
		{"opaque https", "https:127.0.0.1", "must not be opaque", nil},
		{"userinfo redacted", "http://user:super-secret@127.0.0.1", "must not contain embedded credentials", []string{"super-secret", "user"}},
		{"empty userinfo", "http://@localhost", "must not contain embedded credentials", nil},
		{"malformed credential-bearing redacted", "http://alice:super-secret@[::1", "invalid origin header:", []string{"super-secret", "alice"}},
		{"path", "http://127.0.0.1/path", "must not contain a path", nil},
		{"trailing slash", "http://localhost/", "must not contain a path", nil},
		{"query", "http://127.0.0.1?x=1", "must not contain a query", nil},
		{"empty query", "http://127.0.0.1?", "must not contain a query", nil},
		{"fragment", "http://127.0.0.1#frag", "must not contain a fragment", nil},
		{"empty fragment", "http://127.0.0.1#", "must not contain a fragment", nil},
		{"ipv6 raw zone", "http://[::1%lo0]:3000", "invalid origin header:", nil},
		{"ipv6 encoded zone with port", "http://[::1%25lo0]:3000", "not a loopback address", nil},
		{"ipv6 encoded zone bare", "http://[::1%25lo0]", "not a loopback address", nil},
		{"bracketed localhost", "http://[localhost]:3000", "invalid origin header:", nil},
		{"bracketed ipv4", "http://[127.0.0.1]:3000", "invalid origin header:", nil},
		{"missing host", "http://", "host header is required", nil},
		{"empty host with port", "http://:3000", "requires a loopback host", nil},
		{"zero port", "http://localhost:0", "out of range", nil},
		{"ipv6 zero port", "http://[::1]:0", "out of range", nil},
		{"port above max", "http://localhost:65536", "out of range", nil},
		{"empty trailing port", "http://localhost:", "port is required", nil},
		{"ipv6 empty trailing port", "http://[::1]:", "port is required", nil},
		{"alpha port", "http://localhost:abc", "invalid origin header:", nil},
		{"negative port", "http://localhost:-1", "invalid origin header:", nil},
		{"plus-signed port", "http://localhost:+80", "invalid origin header:", nil},
		{"percent-encoded host", "http://%6cocalhost:3000", "invalid origin header:", nil},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLoopbackOriginHeader(tc.origin)
			require.ErrorContains(t, err, tc.errContains)
			for _, secret := range tc.redact {
				assert.NotContains(t, err.Error(), secret)
			}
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

func TestMessageMethod(t *testing.T) {
	for body, want := range map[string]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"method":"no"}}`: "tools/call",
		`{"params":{"method":"no"},"method":"notifications/cancelled"}`:           "notifications/cancelled",
		`{"jsonrpc":"2.0","id":1,"result":{"method":"no"}}`:                       "", // an answer
		`[{"method":"tools/call"}]`:                                               "",
		`{"method":1}`:                                                            "",
		`{"id":`:                                                                  "",
		`{"id" "method"`:                                                          "",
		``:                                                                        "",
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost/mcp", strings.NewReader(body))
		require.NoError(t, err)
		assert.Equal(t, want, MessageMethod(req), body)
		sent, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		assert.Equal(t, body, string(sent), "what is sent")
	}
	assert.Empty(t, MessageMethod(&http.Request{Method: http.MethodPost}))
}
