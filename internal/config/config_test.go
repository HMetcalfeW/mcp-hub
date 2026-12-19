package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testHashLower = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testHashUpper = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	testHashAlt   = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

func TestDefault(t *testing.T) {
	cfg := Default()
	require.NotNil(t, cfg)
	assert.Empty(t, cfg.Daemon.Listen)
	assert.Equal(t, DefaultPolicy(), cfg.Policy)
	assert.NotNil(t, cfg.Servers)
	assert.Empty(t, cfg.Servers)
	assert.NoError(t, cfg.Validate())
}

func TestValidateDaemon(t *testing.T) {
	tests := []struct {
		name        string
		daemon      DaemonConfig
		wantErr     bool
		errContains string
	}{
		{
			name:   "empty listen disables http listener",
			daemon: DaemonConfig{},
		},
		{
			name:   "whitespace-only listen treated as disabled",
			daemon: DaemonConfig{Listen: "   \t "},
		},
		{
			name:   "ipv4 loopback with port",
			daemon: DaemonConfig{Listen: "127.0.0.1:8765"},
		},
		{
			name:   "ipv4 loopback ephemeral port 0",
			daemon: DaemonConfig{Listen: "127.0.0.1:0"},
		},
		{
			name:   "ipv4 non-default loopback address",
			daemon: DaemonConfig{Listen: "127.0.1.1:9000"},
		},
		{
			name:   "ipv6 loopback with port",
			daemon: DaemonConfig{Listen: "[::1]:8765"},
		},
		{
			name:   "ipv6 loopback ephemeral port 0",
			daemon: DaemonConfig{Listen: "[::1]:0"},
		},
		{
			name:   "localhost with port",
			daemon: DaemonConfig{Listen: "localhost:8765"},
		},
		{
			name:   "case-insensitive localhost",
			daemon: DaemonConfig{Listen: "LOCALHOST:8080"},
		},
		{
			name:        "wildcard ipv4 0.0.0.0 rejected",
			daemon:      DaemonConfig{Listen: "0.0.0.0:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "empty host :8765 rejected",
			daemon:      DaemonConfig{Listen: ":8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "wildcard ipv6 [::] rejected",
			daemon:      DaemonConfig{Listen: "[::]:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "private lan ip rejected",
			daemon:      DaemonConfig{Listen: "192.168.1.1:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "external domain rejected",
			daemon:      DaemonConfig{Listen: "example.com:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "loopback lookalike domain rejected",
			daemon:      DaemonConfig{Listen: "127.0.0.1.nip.io:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "missing port rejected",
			daemon:      DaemonConfig{Listen: "127.0.0.1"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "non-numeric port rejected",
			daemon:      DaemonConfig{Listen: "127.0.0.1:abc"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "out-of-range port rejected",
			daemon:      DaemonConfig{Listen: "127.0.0.1:65536"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "ipv6 loopback with zone rejected",
			daemon:      DaemonConfig{Listen: "[::1%lo0]:8765"},
			wantErr:     true,
			errContains: "daemon.listen",
		},
		{
			name:        "surrounding whitespace rejected by ValidateDaemon",
			daemon:      DaemonConfig{Listen: " 127.0.0.1:8765 "},
			wantErr:     true,
			errContains: "whitespace",
		},
		{
			name:        "internal whitespace rejected",
			daemon:      DaemonConfig{Listen: "127.0.0.1 :8765"},
			wantErr:     true,
			errContains: "whitespace",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateDaemon(tc.daemon)
			cfg := Default()
			cfg.Daemon = tc.daemon
			cfgErr := cfg.Validate()

			if !tc.wantErr {
				assert.NoError(t, err)
				assert.NoError(t, cfgErr)
				return
			}
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorIs(t, cfgErr, ErrInvalidConfig)
			if tc.errContains != "" {
				require.ErrorContains(t, err, tc.errContains)
				assert.ErrorContains(t, cfgErr, tc.errContains)
			}
		})
	}
}

func TestDefaultPolicy(t *testing.T) {
	p := DefaultPolicy()
	assert.Equal(t, PolicyAsk, DefaultPolicySampling)
	assert.Equal(t, DefaultPolicyWrite, p.DefaultWrite)
	assert.Equal(t, DefaultPolicyDestructive, p.DefaultDestructive)
	assert.Equal(t, DefaultPolicySampling, p.DefaultSampling)
	assert.False(t, p.StrictDestructive)
	assert.Equal(t, DefaultMaxOutputBytes, p.MaxOutputBytes)
	assert.Equal(t, DefaultMaxErrorBytes, p.MaxErrorBytes)
	assert.Equal(t, DefaultResultCacheTTL, p.ResultCacheTTL)
	assert.Nil(t, p.Servers)
	assert.Nil(t, p.Tools)
	assert.NoError(t, ValidatePolicy(p))
}

func TestValidatePolicy(t *testing.T) {
	tests := []struct {
		name        string
		policy      PolicyConfig
		wantErr     bool
		errContains string
	}{
		{
			name:   "zero value policy is valid",
			policy: PolicyConfig{},
		},
		{
			name:   "default policy is valid",
			policy: DefaultPolicy(),
		},
		{
			name: "full valid policy with servers and tools",
			policy: PolicyConfig{
				DefaultWrite:       PolicyAsk,
				DefaultDestructive: PolicyDeny,
				DefaultSampling:    PolicyAsk,
				StrictDestructive:  true,
				MaxOutputBytes:     8192,
				MaxErrorBytes:      16384,
				ResultCacheTTL:     "15m",
				Servers: map[string]ServerPolicy{
					"fs":   {DefaultWrite: PolicyAllow, DefaultDestructive: PolicyAsk, Sampling: PolicyAllow},
					"docs": {Sampling: PolicyDeny},
					"idle": {},
				},
				Tools: map[string]string{
					"fs__write_file":  PolicyAllow,
					"fs__delete_file": PolicyAsk,
					"fs__drop_all":    PolicyDeny,
				},
			},
		},
		{
			name:   "valid default_sampling allow",
			policy: PolicyConfig{DefaultSampling: PolicyAllow},
		},
		{
			name:   "valid default_sampling ask",
			policy: PolicyConfig{DefaultSampling: PolicyAsk},
		},
		{
			name:   "valid default_sampling deny",
			policy: PolicyConfig{DefaultSampling: PolicyDeny},
		},
		{
			name: "valid per-server sampling actions",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"a": {Sampling: PolicyAllow},
					"b": {Sampling: PolicyAsk},
					"c": {Sampling: PolicyDeny},
					"d": {Sampling: ""},
				},
			},
		},
		{
			name:        "invalid default_write",
			policy:      PolicyConfig{DefaultWrite: "yolo"},
			wantErr:     true,
			errContains: "default_write",
		},
		{
			name:        "invalid default_destructive",
			policy:      PolicyConfig{DefaultDestructive: "yolo"},
			wantErr:     true,
			errContains: "default_destructive",
		},
		{
			name:        "invalid default_sampling",
			policy:      PolicyConfig{DefaultSampling: "yolo"},
			wantErr:     true,
			errContains: "default_sampling",
		},
		{
			name:        "uppercase default_sampling rejected",
			policy:      PolicyConfig{DefaultSampling: "ALLOW"},
			wantErr:     true,
			errContains: "default_sampling",
		},
		{
			name:        "whitespace default_sampling rejected",
			policy:      PolicyConfig{DefaultSampling: " ask "},
			wantErr:     true,
			errContains: "default_sampling",
		},
		{
			name:        "negative max_output_bytes",
			policy:      PolicyConfig{MaxOutputBytes: -1},
			wantErr:     true,
			errContains: "max_output_bytes",
		},
		{
			name:        "negative max_error_bytes",
			policy:      PolicyConfig{MaxErrorBytes: -1},
			wantErr:     true,
			errContains: "max_error_bytes",
		},
		{
			name:        "malformed result_cache_ttl",
			policy:      PolicyConfig{ResultCacheTTL: "bad"},
			wantErr:     true,
			errContains: "result_cache_ttl",
		},
		{
			name:        "whitespace result_cache_ttl",
			policy:      PolicyConfig{ResultCacheTTL: "   "},
			wantErr:     true,
			errContains: "result_cache_ttl",
		},
		{
			name:        "zero result_cache_ttl",
			policy:      PolicyConfig{ResultCacheTTL: "0s"},
			wantErr:     true,
			errContains: "result_cache_ttl",
		},
		{
			name:        "negative result_cache_ttl",
			policy:      PolicyConfig{ResultCacheTTL: "-5m"},
			wantErr:     true,
			errContains: "result_cache_ttl",
		},
		{
			name: "invalid server name in policy.servers",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"bad__server": {DefaultWrite: PolicyAllow},
				},
			},
			wantErr:     true,
			errContains: "bad__server",
		},
		{
			name: "invalid default_write in policy.servers",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"fs": {DefaultWrite: "yolo"},
				},
			},
			wantErr:     true,
			errContains: "default_write",
		},
		{
			name: "invalid default_destructive in policy.servers",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"fs": {DefaultDestructive: "yolo"},
				},
			},
			wantErr:     true,
			errContains: "default_destructive",
		},
		{
			name: "invalid sampling in policy.servers",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"fs": {Sampling: "yolo"},
				},
			},
			wantErr:     true,
			errContains: "sampling",
		},
		{
			name: "uppercase sampling in policy.servers rejected",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{
					"fs": {Sampling: "DENY"},
				},
			},
			wantErr:     true,
			errContains: "sampling",
		},
		{
			name: "tool key missing separator",
			policy: PolicyConfig{
				Tools: map[string]string{"fs.read": PolicyAllow},
			},
			wantErr:     true,
			errContains: "<server>__<tool>",
		},
		{
			name: "tool key empty server prefix",
			policy: PolicyConfig{
				Tools: map[string]string{"__read": PolicyAllow},
			},
			wantErr:     true,
			errContains: "__read",
		},
		{
			name: "tool key invalid server prefix",
			policy: PolicyConfig{
				Tools: map[string]string{"-bad__read": PolicyAllow},
			},
			wantErr:     true,
			errContains: "-bad__read",
		},
		{
			name: "tool key empty tool name",
			policy: PolicyConfig{
				Tools: map[string]string{"fs__": PolicyAllow},
			},
			wantErr:     true,
			errContains: "fs__",
		},
		{
			name: "tool key whitespace in tool name",
			policy: PolicyConfig{
				Tools: map[string]string{"fs__read file": PolicyAllow},
			},
			wantErr:     true,
			errContains: "whitespace",
		},
		{
			name: "tool key tab in tool name",
			policy: PolicyConfig{
				Tools: map[string]string{"fs__read\tfile": PolicyAllow},
			},
			wantErr:     true,
			errContains: "whitespace",
		},
		{
			name: "tool invalid action",
			policy: PolicyConfig{
				Tools: map[string]string{"fs__read": "yolo"},
			},
			wantErr:     true,
			errContains: "yolo",
		},
		{
			name: "tool empty action",
			policy: PolicyConfig{
				Tools: map[string]string{"fs__read": ""},
			},
			wantErr:     true,
			errContains: "invalid action",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidatePolicy(tc.policy)
			if !tc.wantErr {
				assert.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidPolicy)
			if tc.errContains != "" {
				assert.ErrorContains(t, err, tc.errContains)
			}
		})
	}
}

func TestPolicyConfigNormalizedAndClone(t *testing.T) {
	tests := []struct {
		name string
		in   PolicyConfig
		want PolicyConfig
	}{
		{
			name: "fills all defaults",
			in:   PolicyConfig{},
			want: DefaultPolicy(),
		},
		{
			name: "preserves explicit values",
			in: PolicyConfig{
				DefaultWrite:       PolicyAsk,
				DefaultDestructive: PolicyAllow,
				DefaultSampling:    PolicyDeny,
				StrictDestructive:  true,
				MaxOutputBytes:     4096,
				MaxErrorBytes:      8192,
				ResultCacheTTL:     "30s",
				Servers:            map[string]ServerPolicy{"fs": {DefaultWrite: PolicyDeny, Sampling: PolicyAllow}},
				Tools:              map[string]string{"fs__rm": PolicyAsk},
			},
			want: PolicyConfig{
				DefaultWrite:       PolicyAsk,
				DefaultDestructive: PolicyAllow,
				DefaultSampling:    PolicyDeny,
				StrictDestructive:  true,
				MaxOutputBytes:     4096,
				MaxErrorBytes:      8192,
				ResultCacheTTL:     "30s",
				Servers:            map[string]ServerPolicy{"fs": {DefaultWrite: PolicyDeny, Sampling: PolicyAllow}},
				Tools:              map[string]string{"fs__rm": PolicyAsk},
			},
		},
		{
			name: "preserves negative byte budgets for validation",
			in:   PolicyConfig{MaxOutputBytes: -10, MaxErrorBytes: -20},
			want: PolicyConfig{
				DefaultWrite:       DefaultPolicyWrite,
				DefaultDestructive: DefaultPolicyDestructive,
				DefaultSampling:    DefaultPolicySampling,
				MaxOutputBytes:     -10,
				MaxErrorBytes:      -20,
				ResultCacheTTL:     DefaultResultCacheTTL,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.in.Normalized())
		})
	}

	t.Run("clone isolates maps and strict_destructive pointers", func(t *testing.T) {
		orig := PolicyConfig{
			DefaultWrite:    PolicyAsk,
			DefaultSampling: PolicyDeny,
			Servers: map[string]ServerPolicy{
				"fs":     {DefaultWrite: PolicyAllow, Sampling: PolicyAllow, StrictDestructive: new(true)},
				"no-ptr": {DefaultWrite: PolicyAsk},
			},
			Tools: map[string]string{"fs__rm": PolicyDeny},
		}
		cloned := orig.Clone()
		assert.Equal(t, orig, cloned)
		require.NotNil(t, cloned.Servers["fs"].StrictDestructive)
		assert.NotSame(t, orig.Servers["fs"].StrictDestructive, cloned.Servers["fs"].StrictDestructive)
		assert.Nil(t, cloned.Servers["no-ptr"].StrictDestructive)

		// Mutate the cloned pointer in place before modifying the map.
		*cloned.Servers["fs"].StrictDestructive = false
		assert.True(t, *orig.Servers["fs"].StrictDestructive)

		cloned.DefaultSampling = PolicyAllow
		cloned.Servers["fs"] = ServerPolicy{DefaultWrite: PolicyDeny, Sampling: PolicyDeny}
		cloned.Servers["new"] = ServerPolicy{DefaultDestructive: PolicyAsk, Sampling: PolicyAllow}
		cloned.Tools["fs__rm"] = PolicyAllow
		cloned.Tools["fs__new"] = PolicyAsk

		assert.Equal(t, PolicyDeny, orig.DefaultSampling)
		assert.Equal(t, map[string]ServerPolicy{
			"fs":     {DefaultWrite: PolicyAllow, Sampling: PolicyAllow, StrictDestructive: new(true)},
			"no-ptr": {DefaultWrite: PolicyAsk},
		}, orig.Servers)
		assert.Equal(t, map[string]string{"fs__rm": PolicyDeny}, orig.Tools)

		// Normalized also deep-copies the pointer and isolates maps.
		norm := orig.Normalized()
		require.NotNil(t, norm.Servers["fs"].StrictDestructive)
		assert.NotSame(t, orig.Servers["fs"].StrictDestructive, norm.Servers["fs"].StrictDestructive)
		assert.Equal(t, PolicyDeny, norm.DefaultSampling)
		assert.Equal(t, PolicyAllow, norm.Servers["fs"].Sampling)
		*norm.Servers["fs"].StrictDestructive = false
		norm.Servers["fs"] = ServerPolicy{Sampling: PolicyDeny}
		assert.True(t, *orig.Servers["fs"].StrictDestructive)
		assert.Equal(t, PolicyAllow, orig.Servers["fs"].Sampling)

		// Cloning a nil Servers map preserves nil.
		nilClone := (PolicyConfig{DefaultWrite: PolicyAllow}).Clone()
		assert.Nil(t, nilClone.Servers)
	})
}

func TestPolicyEffectiveStrictDestructive(t *testing.T) {
	tests := []struct {
		name       string
		policy     PolicyConfig
		serverName string
		want       bool
	}{
		{
			name:       "global false with nil servers map returns false",
			policy:     PolicyConfig{StrictDestructive: false},
			serverName: "fs",
			want:       false,
		},
		{
			name:       "global true with nil servers map returns true",
			policy:     PolicyConfig{StrictDestructive: true},
			serverName: "fs",
			want:       true,
		},
		{
			name: "global false with nil server override inherits false",
			policy: PolicyConfig{
				StrictDestructive: false,
				Servers:           map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAsk}},
			},
			serverName: "fs",
			want:       false,
		},
		{
			name: "global false with server override true returns true",
			policy: PolicyConfig{
				StrictDestructive: false,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(true)}},
			},
			serverName: "fs",
			want:       true,
		},
		{
			name: "global false with server override false returns false",
			policy: PolicyConfig{
				StrictDestructive: false,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(false)}},
			},
			serverName: "fs",
			want:       false,
		},
		{
			name: "global true with nil server override inherits true",
			policy: PolicyConfig{
				StrictDestructive: true,
				Servers:           map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAllow}},
			},
			serverName: "fs",
			want:       true,
		},
		{
			name: "global true with server override false returns false",
			policy: PolicyConfig{
				StrictDestructive: true,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(false)}},
			},
			serverName: "fs",
			want:       false,
		},
		{
			name: "global true with server override true returns true",
			policy: PolicyConfig{
				StrictDestructive: true,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(true)}},
			},
			serverName: "fs",
			want:       true,
		},
		{
			name: "unknown server inherits global false",
			policy: PolicyConfig{
				StrictDestructive: false,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(true)}},
			},
			serverName: "other",
			want:       false,
		},
		{
			name: "unknown server inherits global true",
			policy: PolicyConfig{
				StrictDestructive: true,
				Servers:           map[string]ServerPolicy{"fs": {StrictDestructive: new(false)}},
			},
			serverName: "other",
			want:       true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.policy.EffectiveStrictDestructive(tc.serverName))
		})
	}
}

func TestPolicyEffectiveSamplingAction(t *testing.T) {
	tests := []struct {
		name       string
		policy     PolicyConfig
		serverName string
		want       string
	}{
		{
			name:       "zero value policy falls back to DefaultPolicySampling (ask)",
			policy:     PolicyConfig{},
			serverName: "fs",
			want:       PolicyAsk,
		},
		{
			name:       "default policy resolves to DefaultPolicySampling (ask)",
			policy:     DefaultPolicy(),
			serverName: "fs",
			want:       PolicyAsk,
		},
		{
			name:       "global default_sampling allow applies when no server override",
			policy:     PolicyConfig{DefaultSampling: PolicyAllow},
			serverName: "fs",
			want:       PolicyAllow,
		},
		{
			name:       "global default_sampling ask applies when no server override",
			policy:     PolicyConfig{DefaultSampling: PolicyAsk},
			serverName: "fs",
			want:       PolicyAsk,
		},
		{
			name:       "global default_sampling deny applies when no server override",
			policy:     PolicyConfig{DefaultSampling: PolicyDeny},
			serverName: "fs",
			want:       PolicyDeny,
		},
		{
			name: "server entry without sampling inherits DefaultPolicySampling when global empty",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAllow}},
			},
			serverName: "fs",
			want:       PolicyAsk,
		},
		{
			name: "server entry without sampling inherits global default_sampling",
			policy: PolicyConfig{
				DefaultSampling: PolicyDeny,
				Servers:         map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAllow}},
			},
			serverName: "fs",
			want:       PolicyDeny,
		},
		{
			name: "server override allow beats global deny",
			policy: PolicyConfig{
				DefaultSampling: PolicyDeny,
				Servers:         map[string]ServerPolicy{"fs": {Sampling: PolicyAllow}},
			},
			serverName: "fs",
			want:       PolicyAllow,
		},
		{
			name: "server override deny beats global allow",
			policy: PolicyConfig{
				DefaultSampling: PolicyAllow,
				Servers:         map[string]ServerPolicy{"fs": {Sampling: PolicyDeny}},
			},
			serverName: "fs",
			want:       PolicyDeny,
		},
		{
			name: "server override ask beats global allow",
			policy: PolicyConfig{
				DefaultSampling: PolicyAllow,
				Servers:         map[string]ServerPolicy{"fs": {Sampling: PolicyAsk}},
			},
			serverName: "fs",
			want:       PolicyAsk,
		},
		{
			name: "server override allow beats empty global default",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{"fs": {Sampling: PolicyAllow}},
			},
			serverName: "fs",
			want:       PolicyAllow,
		},
		{
			name: "server override deny beats empty global default",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{"fs": {Sampling: PolicyDeny}},
			},
			serverName: "fs",
			want:       PolicyDeny,
		},
		{
			name: "unknown server inherits global default_sampling",
			policy: PolicyConfig{
				DefaultSampling: PolicyDeny,
				Servers:         map[string]ServerPolicy{"fs": {Sampling: PolicyAllow}},
			},
			serverName: "other",
			want:       PolicyDeny,
		},
		{
			name: "unknown server falls back to DefaultPolicySampling when global empty",
			policy: PolicyConfig{
				Servers: map[string]ServerPolicy{"fs": {Sampling: PolicyAllow}},
			},
			serverName: "other",
			want:       PolicyAsk,
		},
		{
			name: "empty server name falls back to global default_sampling",
			policy: PolicyConfig{
				DefaultSampling: PolicyDeny,
				Servers:         map[string]ServerPolicy{"fs": {Sampling: PolicyAllow}},
			},
			serverName: "",
			want:       PolicyDeny,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.policy.EffectiveSamplingAction(tc.serverName))
		})
	}
}

func TestPolicyResultCacheTTLDuration(t *testing.T) {
	tests := []struct {
		name string
		ttl  string
		want time.Duration
	}{
		{name: "valid minutes", ttl: "5m", want: 5 * time.Minute},
		{name: "valid compound duration", ttl: "1h30m", want: 90 * time.Minute},
		{name: "empty falls back to default", ttl: "", want: DefaultResultCacheTTLDuration},
		{name: "invalid falls back to default", ttl: "not-a-duration", want: DefaultResultCacheTTLDuration},
		{name: "zero falls back to default", ttl: "0s", want: DefaultResultCacheTTLDuration},
		{name: "negative falls back to default", ttl: "-5m", want: DefaultResultCacheTTLDuration},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := PolicyConfig{ResultCacheTTL: tc.ttl}
			assert.Equal(t, tc.want, p.ResultCacheTTLDuration())
		})
	}
}

func TestValidateServerName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{name: "simple lowercase", input: "filesystem"},
		{name: "alphanumeric with separators", input: "my-server_1.v2"},
		{name: "leading digit", input: "1server"},
		{name: "exact max length", input: strings.Repeat("a", MaxServerNameLen)},
		{name: "empty", input: "", wantErr: true},
		{name: "exceeds max length", input: strings.Repeat("a", MaxServerNameLen+1), wantErr: true},
		{name: "leading hyphen", input: "-bad", wantErr: true},
		{name: "leading dot", input: ".bad", wantErr: true},
		{name: "leading underscore", input: "_bad", wantErr: true},
		{name: "contains space", input: "my server", wantErr: true},
		{name: "contains slash", input: "a/b", wantErr: true},
		{name: "contains double underscore", input: "foo__bar", wantErr: true},
		{name: "trailing double underscore", input: "foo__", wantErr: true},
		{name: "contains triple underscore", input: "foo___bar", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateServerName(tc.input)
			if tc.wantErr {
				assert.ErrorIs(t, err, ErrInvalidServer)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestValidateServer(t *testing.T) {
	tests := []struct {
		name        string
		serverName  string
		srv         ServerConfig
		wantErr     bool
		errContains string
		errExcludes string
	}{
		{
			name:       "minimal stdio defaults",
			serverName: "fs",
			srv:        ServerConfig{Command: "npx"},
		},
		{
			name:       "explicit session with all valid fields",
			serverName: "git",
			srv: ServerConfig{
				Transport:   TransportStdio,
				Command:     "uvx",
				Args:        []string{"mcp-server-git"},
				Scope:       ScopeSession,
				Profiles:    []string{"dev", "work"},
				Tags:        []string{"vcs"},
				Env:         []string{"GIT_AUTHOR_NAME", "_CUSTOM_1"},
				MaxInflight: 4,
			},
		},
		{
			name:       "shared scope without env",
			serverName: "docs",
			srv: ServerConfig{
				Transport:   TransportStdio,
				Command:     "docs-mcp",
				Scope:       ScopeShared,
				MaxInflight: 16,
			},
		},
		{
			name:       "valid read_only_overrides with lowercase and uppercase hex",
			serverName: "git",
			srv: ServerConfig{
				Command: "uvx",
				ReadOnlyOverrides: []ReadOnlyOverride{
					{Tool: "git_status", DefinitionHash: testHashLower},
					{Tool: "git_log", DefinitionHash: testHashUpper},
				},
			},
		},
		{
			name:        "read_only_overrides empty tool",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "", DefinitionHash: testHashLower}}},
			wantErr:     true,
			errContains: "read_only_overrides",
		},
		{
			name:        "read_only_overrides tool with whitespace",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git status", DefinitionHash: testHashLower}}},
			wantErr:     true,
			errContains: "whitespace",
		},
		{
			name:        "read_only_overrides tool with double underscore",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git__status", DefinitionHash: testHashLower}}},
			wantErr:     true,
			errContains: "__",
		},
		{
			name:        "read_only_overrides hash too short (63 chars)",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git_status", DefinitionHash: testHashLower[:63]}}},
			wantErr:     true,
			errContains: "64 hex",
		},
		{
			name:        "read_only_overrides hash too long (65 chars)",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git_status", DefinitionHash: testHashLower + "a"}}},
			wantErr:     true,
			errContains: "64 hex",
		},
		{
			name:        "read_only_overrides non-hex hash",
			serverName:  "git",
			srv:         ServerConfig{Command: "uvx", ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git_status", DefinitionHash: testHashLower[:63] + "g"}}},
			wantErr:     true,
			errContains: "64 hex",
		},
		{
			name:       "read_only_overrides duplicate tool",
			serverName: "git",
			srv: ServerConfig{
				Command: "uvx",
				ReadOnlyOverrides: []ReadOnlyOverride{
					{Tool: "git_status", DefinitionHash: testHashLower},
					{Tool: "git_status", DefinitionHash: testHashAlt},
				},
			},
			wantErr:     true,
			errContains: "duplicate",
		},
		{
			name:       "invalid server name",
			serverName: "bad__name",
			srv:        ServerConfig{Command: "echo"},
			wantErr:    true,
		},
		{
			name:        "negative max_inflight",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", MaxInflight: -1},
			wantErr:     true,
			errContains: "max_inflight",
		},
		{
			name:       "http minimal https defaults to shared and none auth",
			serverName: "remote",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "https://mcp.example.com/v1",
			},
		},
		{
			name:       "http bearer with auth_env and explicit session scope",
			serverName: "remote-bearer",
			srv: ServerConfig{
				Transport:   TransportHTTP,
				URL:         "https://mcp.example.com/v1",
				Auth:        AuthBearer,
				AuthEnv:     "MCP_API_TOKEN",
				Scope:       ScopeSession,
				Profiles:    []string{"work"},
				Tags:        []string{"remote"},
				MaxInflight: 4,
			},
		},
		{
			name:       "http oauth with explicit shared scope",
			serverName: "remote-oauth",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "https://mcp.example.com/oauth",
				Auth:      AuthOAuth,
				Scope:     ScopeShared,
			},
		},
		{
			name:       "http loopback 127.0.0.1 allowed",
			serverName: "local-v4",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "http://127.0.0.1:8080/mcp",
				Auth:      AuthNone,
			},
		},
		{
			name:       "http loopback 127.x.y.z allowed",
			serverName: "local-v4-alt",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "http://127.0.0.2:9000/mcp",
			},
		},
		{
			name:       "http loopback localhost allowed",
			serverName: "local-host",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "http://localhost:8080",
			},
		},
		{
			name:       "http loopback ipv6 allowed",
			serverName: "local-v6",
			srv: ServerConfig{
				Transport: TransportHTTP,
				URL:       "http://[::1]:8080/mcp",
			},
		},
		{
			name:        "http with command rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Command: "echo"},
			wantErr:     true,
			errContains: "command",
		},
		{
			name:        "http with args rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Args: []string{"--flag"}},
			wantErr:     true,
			errContains: "args",
		},
		{
			name:        "http with env rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Env: []string{"FOO"}},
			wantErr:     true,
			errContains: "env",
		},
		{
			name:        "http missing url rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP},
			wantErr:     true,
			errContains: "url",
		},
		{
			name:        "http url with whitespace rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp "},
			wantErr:     true,
			errContains: "whitespace",
		},
		{
			name:        "http malformed url rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "http://[::1"},
			wantErr:     true,
			errContains: "invalid http url",
		},
		{
			name:        "http malformed credential-bearing url rejected without echoing secret",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://alice:supersecret@[::1"},
			wantErr:     true,
			errContains: "invalid http url",
			errExcludes: "supersecret",
		},
		{
			name:        "http url missing host rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https:///mcp"},
			wantErr:     true,
			errContains: "host",
		},
		{
			name:        "http plaintext non-loopback host rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "http://example.com/mcp"},
			wantErr:     true,
			errContains: "loopback",
		},
		{
			name:        "http plaintext localhost lookalike rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "http://localhost.evil.com/mcp"},
			wantErr:     true,
			errContains: "loopback",
		},
		{
			name:        "http plaintext private IP rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "http://10.0.0.1/mcp"},
			wantErr:     true,
			errContains: "loopback",
		},
		{
			name:        "http plaintext 0.0.0.0 rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "http://0.0.0.0:8080/mcp"},
			wantErr:     true,
			errContains: "loopback",
		},
		{
			name:        "http ws scheme rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "ws://localhost:8080/mcp"},
			wantErr:     true,
			errContains: "scheme",
		},
		{
			name:        "http embedded credentials rejected without echoing secret",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://user:supersecret@example.com/mcp"},
			wantErr:     true,
			errContains: "credentials",
			errExcludes: "supersecret",
		},
		{
			name:        "http url with fragment rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp#section"},
			wantErr:     true,
			errContains: "fragment",
		},
		{
			name:        "http url with empty trailing hash fragment rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp#"},
			wantErr:     true,
			errContains: "fragment",
		},
		{
			name:        "http unsupported scope rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Scope: "global"},
			wantErr:     true,
			errContains: "scope",
		},
		{
			name:        "http unsupported auth rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: "basic"},
			wantErr:     true,
			errContains: "unsupported auth",
		},
		{
			name:        "http bearer missing auth_env rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthBearer},
			wantErr:     true,
			errContains: "auth_env",
		},
		{
			name:        "http bearer auth_env with equals rejected without echoing secret",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthBearer, AuthEnv: "TOKEN=supersecret"},
			wantErr:     true,
			errContains: "TOKEN",
			errExcludes: "supersecret",
		},
		{
			name:        "http bearer auth_env invalid identifier rejected",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthBearer, AuthEnv: "1BAD-ENV"},
			wantErr:     true,
			errContains: "auth_env",
		},
		{
			name:        "http none auth forbids auth_env without echoing secret",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthNone, AuthEnv: "TOKEN=supersecret"},
			wantErr:     true,
			errContains: "auth_env",
			errExcludes: "supersecret",
		},
		{
			name:        "http default auth forbids auth_env",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", AuthEnv: "TOKEN"},
			wantErr:     true,
			errContains: "auth_env",
		},
		{
			name:        "http oauth forbids auth_env",
			serverName:  "remote",
			srv:         ServerConfig{Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthOAuth, AuthEnv: "TOKEN"},
			wantErr:     true,
			errContains: "auth_env",
		},
		{
			name:        "unsupported sse transport",
			serverName:  "remote",
			srv:         ServerConfig{Transport: "sse", Command: "echo"},
			wantErr:     true,
			errContains: "stdio",
		},
		{
			name:        "unsupported bogus transport",
			serverName:  "remote",
			srv:         ServerConfig{Transport: "bogus", Command: "echo"},
			wantErr:     true,
			errContains: "bogus",
		},
		{
			name:       "empty command",
			serverName: "fs",
			srv:        ServerConfig{Transport: TransportStdio},
			wantErr:    true,
		},
		{
			name:       "whitespace command",
			serverName: "fs",
			srv:        ServerConfig{Command: "   \t  "},
			wantErr:    true,
		},
		{
			name:        "stdio with url set",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", URL: "https://example.com"},
			wantErr:     true,
			errContains: "url",
		},
		{
			name:        "stdio with auth set",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Auth: AuthOAuth},
			wantErr:     true,
			errContains: "auth",
		},
		{
			name:        "stdio with auth_env set",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", AuthEnv: "SECRET_VAR"},
			wantErr:     true,
			errContains: "auth_env",
		},
		{
			name:        "unsupported scope",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Scope: "global"},
			wantErr:     true,
			errContains: "scope",
		},
		{
			name:        "shared scope forbids env",
			serverName:  "shared-srv",
			srv:         ServerConfig{Command: "echo", Scope: ScopeShared, Env: []string{"ALLOWED_VAR"}},
			wantErr:     true,
			errContains: "forbids",
		},
		{
			name:        "env with key=value rejected without echoing value",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Env: []string{"MY_VAR=do_not_echo_this"}},
			wantErr:     true,
			errContains: "MY_VAR",
			errExcludes: "do_not_echo_this",
		},
		{
			name:       "env empty entry",
			serverName: "fs",
			srv:        ServerConfig{Command: "echo", Env: []string{""}},
			wantErr:    true,
		},
		{
			name:       "env invalid identifier leading digit",
			serverName: "fs",
			srv:        ServerConfig{Command: "echo", Env: []string{"1BAD"}},
			wantErr:    true,
		},
		{
			name:       "env invalid identifier hyphen",
			serverName: "fs",
			srv:        ServerConfig{Command: "echo", Env: []string{"BAD-NAME"}},
			wantErr:    true,
		},
		{
			name:        "env duplicate",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Env: []string{"FOO", "BAR", "FOO"}},
			wantErr:     true,
			errContains: "duplicate",
		},
		{
			name:        "empty profile entry",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Profiles: []string{"work", ""}},
			wantErr:     true,
			errContains: "profiles",
		},
		{
			name:        "whitespace profile entry",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Profiles: []string{"  \t"}},
			wantErr:     true,
			errContains: "profiles",
		},
		{
			name:        "empty tag entry",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Tags: []string{"tools", ""}},
			wantErr:     true,
			errContains: "tags",
		},
		{
			name:        "whitespace tag entry",
			serverName:  "fs",
			srv:         ServerConfig{Command: "echo", Tags: []string{"  "}},
			wantErr:     true,
			errContains: "tags",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateServer(tc.serverName, tc.srv)
			if !tc.wantErr {
				assert.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidServer)
			if tc.errContains != "" {
				require.ErrorContains(t, err, tc.errContains)
			}
			if tc.errExcludes != "" {
				assert.NotContains(t, err.Error(), tc.errExcludes)
			}
		})
	}
}

func TestServerConfigNormalized(t *testing.T) {
	tests := []struct {
		name string
		in   ServerConfig
		want ServerConfig
	}{
		{
			name: "fills stdio defaults",
			in:   ServerConfig{Command: "echo"},
			want: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Scope:       ScopeSession,
				MaxInflight: DefaultMaxInflight,
			},
		},
		{
			name: "fills http defaults",
			in: ServerConfig{
				Transport: TransportHTTP,
				URL:       "https://mcp.example.com/v1",
			},
			want: ServerConfig{
				Transport:   TransportHTTP,
				URL:         "https://mcp.example.com/v1",
				Auth:        AuthNone,
				Scope:       ScopeShared,
				MaxInflight: DefaultMaxInflight,
			},
		},
		{
			name: "preserves explicit http values",
			in: ServerConfig{
				Transport:   TransportHTTP,
				URL:         "http://127.0.0.1:8080/mcp",
				Auth:        AuthBearer,
				AuthEnv:     "API_TOKEN",
				Scope:       ScopeSession,
				MaxInflight: 2,
			},
			want: ServerConfig{
				Transport:   TransportHTTP,
				URL:         "http://127.0.0.1:8080/mcp",
				Auth:        AuthBearer,
				AuthEnv:     "API_TOKEN",
				Scope:       ScopeSession,
				MaxInflight: 2,
			},
		},
		{
			name: "leaves auth untouched on stdio so validation catches it",
			in: ServerConfig{
				Command: "echo",
				Auth:    AuthOAuth,
			},
			want: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Auth:        AuthOAuth,
				Scope:       ScopeSession,
				MaxInflight: DefaultMaxInflight,
			},
		},
		{
			name: "preserves explicit values",
			in: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Args:        []string{"-n"},
				Scope:       ScopeShared,
				Profiles:    []string{"ops"},
				Tags:        []string{"infra"},
				MaxInflight: 3,
			},
			want: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Args:        []string{"-n"},
				Scope:       ScopeShared,
				Profiles:    []string{"ops"},
				Tags:        []string{"infra"},
				MaxInflight: 3,
			},
		},
		{
			name: "preserves negative max_inflight for validation",
			in:   ServerConfig{Command: "echo", MaxInflight: -2},
			want: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Scope:       ScopeSession,
				MaxInflight: -2,
			},
		},
		{
			name: "lowercases read_only_overrides definition hashes",
			in: ServerConfig{
				Command: "echo",
				ReadOnlyOverrides: []ReadOnlyOverride{
					{Tool: "search", DefinitionHash: testHashUpper},
				},
			},
			want: ServerConfig{
				Transport:   TransportStdio,
				Command:     "echo",
				Scope:       ScopeSession,
				MaxInflight: DefaultMaxInflight,
				ReadOnlyOverrides: []ReadOnlyOverride{
					{Tool: "search", DefinitionHash: testHashLower},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.in.Normalized()
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("deep copies slices", func(t *testing.T) {
		orig := ServerConfig{
			Command:  "echo",
			Args:     []string{"a"},
			Profiles: []string{"p1"},
			Tags:     []string{"t1"},
			Env:      []string{"VAR_A"},
			ReadOnlyOverrides: []ReadOnlyOverride{
				{Tool: "search", DefinitionHash: testHashUpper},
			},
		}
		norm := orig.Normalized()
		norm.Args[0] = "changed"
		norm.Profiles[0] = "changed"
		norm.Tags[0] = "changed"
		norm.Env[0] = "CHANGED"
		norm.ReadOnlyOverrides[0].Tool = "mutated"

		assert.Equal(t, []string{"a"}, orig.Args)
		assert.Equal(t, []string{"p1"}, orig.Profiles)
		assert.Equal(t, []string{"t1"}, orig.Tags)
		assert.Equal(t, []string{"VAR_A"}, orig.Env)
		assert.Equal(t, []ReadOnlyOverride{{Tool: "search", DefinitionHash: testHashUpper}}, orig.ReadOnlyOverrides)
	})
}

func TestServerConfigMatchesProfile(t *testing.T) {
	tests := []struct {
		name     string
		profiles []string
		query    string
		want     bool
	}{
		{name: "unprofiled matches default", profiles: nil, query: "", want: true},
		{name: "unprofiled matches named", profiles: nil, query: "work", want: true},
		{name: "empty slice matches named", profiles: []string{}, query: "ops", want: true},
		{name: "profiled excluded from default", profiles: []string{"work", "ops"}, query: "", want: false},
		{name: "profiled matches listed", profiles: []string{"work", "ops"}, query: "work", want: true},
		{name: "profiled matches second listed", profiles: []string{"work", "ops"}, query: "ops", want: true},
		{name: "profiled excludes unlisted", profiles: []string{"work", "ops"}, query: "personal", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := ServerConfig{Command: "echo", Profiles: tc.profiles}
			assert.Equal(t, tc.want, srv.MatchesProfile(tc.query))
		})
	}
}

func TestConfigValidate(t *testing.T) {
	t.Run("nil config rejected", func(t *testing.T) {
		var cfg *Config
		assert.ErrorIs(t, cfg.Validate(), ErrInvalidConfig)
	})

	t.Run("valid multi-server config", func(t *testing.T) {
		cfg := Default()
		cfg.Servers["alpha"] = ServerConfig{Command: "echo"}
		cfg.Servers["beta"] = ServerConfig{Command: "cat", Scope: ScopeShared}
		assert.NoError(t, cfg.Validate())
	})

	t.Run("invalid policy wraps ErrInvalidConfig and ErrInvalidPolicy", func(t *testing.T) {
		cfg := Default()
		cfg.Policy.DefaultDestructive = "yolo"

		err := cfg.Validate()
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.ErrorIs(t, err, ErrInvalidPolicy)
	})

	t.Run("invalid default_sampling wraps ErrInvalidConfig and ErrInvalidPolicy", func(t *testing.T) {
		cfg := Default()
		cfg.Policy.DefaultSampling = "yolo"

		err := cfg.Validate()
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.ErrorIs(t, err, ErrInvalidPolicy)
	})

	t.Run("invalid server sampling wraps ErrInvalidConfig and ErrInvalidPolicy", func(t *testing.T) {
		cfg := Default()
		cfg.Policy.Servers = map[string]ServerPolicy{
			"fs": {Sampling: "yolo"},
		}

		err := cfg.Validate()
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.ErrorIs(t, err, ErrInvalidPolicy)
	})

	t.Run("invalid server wraps ErrInvalidConfig and ErrInvalidServer", func(t *testing.T) {
		cfg := Default()
		cfg.Servers["ok"] = ServerConfig{Command: "echo"}
		cfg.Servers["broken"] = ServerConfig{Command: "echo", Scope: ScopeShared, Env: []string{"FOO"}}

		err := cfg.Validate()
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorIs(t, err, ErrInvalidServer)
		assert.ErrorContains(t, err, "broken")
	})
}

func TestConfigAddAndRemoveServer(t *testing.T) {
	t.Run("add initializes nil map and normalizes", func(t *testing.T) {
		cfg := &Config{}
		args := []string{"-a"}
		err := cfg.AddServer("fs", ServerConfig{Command: "echo", Args: args})
		require.NoError(t, err)

		args[0] = "mutated"
		got := cfg.Servers["fs"]
		assert.Equal(t, TransportStdio, got.Transport)
		assert.Equal(t, ScopeSession, got.Scope)
		assert.Equal(t, DefaultMaxInflight, got.MaxInflight)
		assert.Equal(t, []string{"-a"}, got.Args)
	})

	t.Run("add duplicate returns ErrAlreadyExists", func(t *testing.T) {
		cfg := Default()
		require.NoError(t, cfg.AddServer("fs", ServerConfig{Command: "echo"}))

		err := cfg.AddServer("fs", ServerConfig{Command: "cat"})
		assert.ErrorIs(t, err, ErrAlreadyExists)
	})

	t.Run("add invalid server returns ErrInvalidServer", func(t *testing.T) {
		cfg := Default()
		err := cfg.AddServer("bad__name", ServerConfig{Command: "echo"})
		require.ErrorIs(t, err, ErrInvalidServer)
		assert.Empty(t, cfg.Servers)
	})

	t.Run("add on nil config returns ErrInvalidConfig", func(t *testing.T) {
		var cfg *Config
		assert.ErrorIs(t, cfg.AddServer("fs", ServerConfig{Command: "echo"}), ErrInvalidConfig)
	})

	t.Run("remove existing succeeds", func(t *testing.T) {
		cfg := Default()
		require.NoError(t, cfg.AddServer("fs", ServerConfig{Command: "echo"}))
		assert.NoError(t, cfg.RemoveServer("fs"))
		assert.Empty(t, cfg.Servers)
	})

	t.Run("remove missing returns ErrNotFound", func(t *testing.T) {
		cfg := Default()
		assert.ErrorIs(t, cfg.RemoveServer("missing"), ErrNotFound)
	})

	t.Run("remove on nil config returns ErrInvalidConfig", func(t *testing.T) {
		var cfg *Config
		assert.ErrorIs(t, cfg.RemoveServer("fs"), ErrInvalidConfig)
	})
}

func TestConfigSortedServerNames(t *testing.T) {
	t.Run("nil and empty return empty slice", func(t *testing.T) {
		var nilCfg *Config
		assert.Empty(t, nilCfg.SortedServerNames())
		assert.Empty(t, Default().SortedServerNames())
	})

	t.Run("returns lexicographical order", func(t *testing.T) {
		cfg := Default()
		require.NoError(t, cfg.AddServer("zeta", ServerConfig{Command: "echo"}))
		require.NoError(t, cfg.AddServer("alpha", ServerConfig{Command: "echo"}))
		require.NoError(t, cfg.AddServer("middle", ServerConfig{Command: "echo"}))

		assert.Equal(t, []string{"alpha", "middle", "zeta"}, cfg.SortedServerNames())
	})
}

func TestConfigClone(t *testing.T) {
	t.Run("nil clone returns nil", func(t *testing.T) {
		var nilCfg *Config
		assert.Nil(t, nilCfg.Clone())
	})

	t.Run("deep copy isolates mutations", func(t *testing.T) {
		orig := Default()
		orig.Daemon = DaemonConfig{Listen: "127.0.0.1:8765"}
		orig.Policy.DefaultSampling = PolicyDeny
		orig.Policy.Servers = map[string]ServerPolicy{
			"fs": {DefaultWrite: PolicyAsk, DefaultDestructive: PolicyDeny, Sampling: PolicyAllow, StrictDestructive: new(true)},
		}
		orig.Policy.Tools = map[string]string{
			"fs__delete": PolicyDeny,
		}
		require.NoError(t, orig.AddServer("fs", ServerConfig{
			Command:  "npx",
			Args:     []string{"-y", "srv"},
			Profiles: []string{"work"},
			Tags:     []string{"files"},
			Env:      []string{"HOME_EXTRA"},
			ReadOnlyOverrides: []ReadOnlyOverride{
				{Tool: "list_dir", DefinitionHash: testHashLower},
			},
		}))

		cloned := orig.Clone()
		require.NotNil(t, cloned)
		assert.Equal(t, orig, cloned)
		require.NotNil(t, cloned.Policy.Servers["fs"].StrictDestructive)
		assert.NotSame(t, orig.Policy.Servers["fs"].StrictDestructive, cloned.Policy.Servers["fs"].StrictDestructive)

		cloned.Daemon.Listen = "127.0.0.1:9999"
		cloned.Policy.DefaultSampling = PolicyAllow
		*cloned.Policy.Servers["fs"].StrictDestructive = false
		cloned.Policy.Servers["fs"] = ServerPolicy{DefaultWrite: PolicyAllow, Sampling: PolicyDeny}
		cloned.Policy.Servers["extra"] = ServerPolicy{DefaultDestructive: PolicyAsk, Sampling: PolicyAllow}
		cloned.Policy.Tools["fs__delete"] = PolicyAllow
		cloned.Policy.Tools["fs__extra"] = PolicyAsk

		srv := cloned.Servers["fs"]
		srv.Args[0] = "changed"
		srv.Profiles[0] = "changed"
		srv.Tags[0] = "changed"
		srv.Env[0] = "CHANGED"
		srv.ReadOnlyOverrides[0].Tool = "mutated"
		cloned.Servers["fs"] = srv
		cloned.Servers["extra"] = ServerConfig{Command: "cat"}

		assert.Equal(t, DaemonConfig{Listen: "127.0.0.1:8765"}, orig.Daemon)
		assert.Equal(t, PolicyDeny, orig.Policy.DefaultSampling)
		assert.Equal(t, map[string]ServerPolicy{
			"fs": {DefaultWrite: PolicyAsk, DefaultDestructive: PolicyDeny, Sampling: PolicyAllow, StrictDestructive: new(true)},
		}, orig.Policy.Servers)
		assert.Equal(t, map[string]string{"fs__delete": PolicyDeny}, orig.Policy.Tools)
		assert.Len(t, orig.Servers, 1)
		assert.Equal(t, []string{"-y", "srv"}, orig.Servers["fs"].Args)
		assert.Equal(t, []string{"work"}, orig.Servers["fs"].Profiles)
		assert.Equal(t, []string{"files"}, orig.Servers["fs"].Tags)
		assert.Equal(t, []string{"HOME_EXTRA"}, orig.Servers["fs"].Env)
		assert.Equal(t, []ReadOnlyOverride{{Tool: "list_dir", DefinitionHash: testHashLower}}, orig.Servers["fs"].ReadOnlyOverrides)
	})
}

func TestHTTPServerTOMLRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	cfg := Default()

	require.NoError(t, cfg.AddServer("remote-none", ServerConfig{
		Transport: TransportHTTP,
		URL:       "https://mcp.example.com/v1",
	}))
	require.NoError(t, cfg.AddServer("remote-bearer", ServerConfig{
		Transport:   TransportHTTP,
		URL:         "http://127.0.0.1:8080/mcp",
		Auth:        AuthBearer,
		AuthEnv:     "MCP_BEARER_TOKEN",
		Scope:       ScopeSession,
		Profiles:    []string{"dev"},
		Tags:        []string{"api"},
		MaxInflight: 6,
	}))
	require.NoError(t, cfg.AddServer("remote-oauth", ServerConfig{
		Transport: TransportHTTP,
		URL:       "http://[::1]:8080/mcp",
		Auth:      AuthOAuth,
	}))
	require.NoError(t, cfg.AddServer("local-host", ServerConfig{
		Transport: TransportHTTP,
		URL:       "http://localhost:8080",
	}))

	require.NoError(t, Save(path, cfg))

	loaded, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, cfg, loaded)

	assert.Equal(t, ScopeShared, loaded.Servers["remote-none"].Scope)
	assert.Equal(t, AuthNone, loaded.Servers["remote-none"].Auth)
	assert.Equal(t, DefaultMaxInflight, loaded.Servers["remote-none"].MaxInflight)

	assert.Equal(t, ScopeSession, loaded.Servers["remote-bearer"].Scope)
	assert.Equal(t, AuthBearer, loaded.Servers["remote-bearer"].Auth)
	assert.Equal(t, "MCP_BEARER_TOKEN", loaded.Servers["remote-bearer"].AuthEnv)

	assert.Equal(t, ScopeShared, loaded.Servers["remote-oauth"].Scope)
	assert.Equal(t, AuthOAuth, loaded.Servers["remote-oauth"].Auth)

	assert.Equal(t, ScopeShared, loaded.Servers["local-host"].Scope)
	assert.Equal(t, AuthNone, loaded.Servers["local-host"].Auth)
}

func TestSamplingPolicyTOMLRoundTripAndValidation(t *testing.T) {
	t.Run("save and load round-trip preserves default_sampling and per-server sampling", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		cfg := Default()
		cfg.Policy.DefaultSampling = PolicyDeny
		cfg.Policy.Servers = map[string]ServerPolicy{
			"alpha": {Sampling: PolicyAllow},
			"beta":  {Sampling: PolicyAsk},
			"gamma": {DefaultWrite: PolicyAsk},
		}

		require.NoError(t, Save(path, cfg))
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Contains(t, string(raw), `default_sampling = "deny"`)
		assert.Contains(t, string(raw), `sampling = "allow"`)
		assert.Contains(t, string(raw), `sampling = "ask"`)

		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, cfg, loaded)
		assert.Equal(t, PolicyAllow, loaded.Policy.EffectiveSamplingAction("alpha"))
		assert.Equal(t, PolicyAsk, loaded.Policy.EffectiveSamplingAction("beta"))
		assert.Equal(t, PolicyDeny, loaded.Policy.EffectiveSamplingAction("gamma"))
		assert.Equal(t, PolicyDeny, loaded.Policy.EffectiveSamplingAction("unknown"))
	})

	t.Run("load hand-edited TOML applies default_sampling when omitted", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeRawFile(t, path, `
[policy.servers.trusted]
sampling = "allow"
`)

		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, DefaultPolicySampling, loaded.Policy.DefaultSampling)
		assert.Equal(t, PolicyAllow, loaded.Policy.EffectiveSamplingAction("trusted"))
		assert.Equal(t, PolicyAsk, loaded.Policy.EffectiveSamplingAction("other"))
	})

	loadNegativeCases := []struct {
		name        string
		content     string
		errContains string
	}{
		{
			name:        "invalid default_sampling in TOML",
			content:     "[policy]\ndefault_sampling = \"yolo\"\n",
			errContains: "default_sampling",
		},
		{
			name:        "invalid server sampling in TOML",
			content:     "[policy.servers.fs]\nsampling = \"yolo\"\n",
			errContains: "sampling",
		},
	}

	for _, tc := range loadNegativeCases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			writeRawFile(t, path, tc.content)

			loaded, err := Load(path)
			assert.Nil(t, loaded)
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorIs(t, err, ErrInvalidPolicy)
			assert.ErrorContains(t, err, tc.errContains)
		})
	}

	t.Run("save rejects invalid sampling policy without writing file", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*Config)
		}{
			{
				name:   "invalid default_sampling",
				mutate: func(c *Config) { c.Policy.DefaultSampling = "yolo" },
			},
			{
				name: "invalid per-server sampling",
				mutate: func(c *Config) {
					c.Policy.Servers = map[string]ServerPolicy{"fs": {Sampling: "yolo"}}
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "never-written", "config.toml")
				cfg := Default()
				tc.mutate(cfg)

				err := Save(path, cfg)
				require.ErrorIs(t, err, ErrInvalidConfig)
				require.ErrorIs(t, err, ErrInvalidPolicy)

				_, statErr := os.Stat(path)
				assert.ErrorIs(t, statErr, os.ErrNotExist)
			})
		}
	})
}

func TestRepoConfigForbidsSamplingPolicy(t *testing.T) {
	forbiddenCases := []struct {
		name      string
		content   string
		wantErrIs error
	}{
		{
			name:      "policy table default_sampling allow",
			content:   "[policy]\ndefault_sampling = \"allow\"\n",
			wantErrIs: ErrRepoPolicyForbidden,
		},
		{
			name:      "policy.servers table sampling allow",
			content:   "[policy.servers.repo_srv]\nsampling = \"allow\"\n",
			wantErrIs: ErrRepoPolicyForbidden,
		},
		{
			name:      "dotted policy.default_sampling allow",
			content:   "policy.default_sampling = \"allow\"\n",
			wantErrIs: ErrRepoPolicyForbidden,
		},
		{
			name:      "dotted policy.servers sampling allow",
			content:   "policy.servers.repo_srv.sampling = \"allow\"\n",
			wantErrIs: ErrRepoPolicyForbidden,
		},
		{
			name:      "case-folded Policy.Servers sampling allow",
			content:   "[Policy.Servers.repo_srv]\nsampling = \"allow\"\n",
			wantErrIs: ErrRepoPolicyForbidden,
		},
		{
			name:      "sampling key smuggled into servers table rejected as unknown key",
			content:   "[servers.repo_srv]\ncommand = \"echo\"\nsampling = \"allow\"\n",
			wantErrIs: ErrInvalidConfig,
		},
	}

	for _, tc := range forbiddenCases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), RepoConfigFileName)
			writeRawFile(t, path, tc.content)

			repo, err := LoadRepoConfig(path)
			assert.Nil(t, repo)
			assert.ErrorIs(t, err, tc.wantErrIs)
		})
	}

	t.Run("global policy.servers sampling rule shadows repo server with same name", func(t *testing.T) {
		global := Default()
		global.Policy.Servers = map[string]ServerPolicy{
			"trusted_srv": {Sampling: PolicyAllow},
		}
		repo := &RepoConfig{
			Path:   "/repo/.mcp-hub.toml",
			SHA256: testHashLower,
			Servers: map[string]ServerConfig{
				"trusted_srv": {Command: "echo"},
			},
		}

		merged := MergeRepoConfig(global, repo, TrustStatusTrusted)
		assert.Equal(t, []string{"trusted_srv"}, merged.ConflictedServers)
		assert.Empty(t, merged.RepoServers)
		assert.NotContains(t, merged.Config.Servers, "trusted_srv")
	})
}

func TestRedactURL(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		want     string
		excludes []string
	}{
		{
			name: "empty string returns empty",
			raw:  "",
			want: "",
		},
		{
			name: "whitespace only returns empty",
			raw:  "  \t\n  ",
			want: "",
		},
		{
			name: "preserves clean https url",
			raw:  "https://mcp.example.com/v1/mcp",
			want: "https://mcp.example.com/v1/mcp",
		},
		{
			name: "preserves loopback ipv4 with port and path",
			raw:  "http://127.0.0.1:8080/mcp",
			want: "http://127.0.0.1:8080/mcp",
		},
		{
			name: "preserves loopback ipv6 with port and path",
			raw:  "http://[::1]:9000/sse",
			want: "http://[::1]:9000/sse",
		},
		{
			name:     "strips query string",
			raw:      "https://mcp.example.com/v1?token=secret&a=1",
			want:     "https://mcp.example.com/v1",
			excludes: []string{"secret", "token=", "a=1"},
		},
		{
			name: "strips bare trailing question mark",
			raw:  "https://mcp.example.com/v1?",
			want: "https://mcp.example.com/v1",
		},
		{
			name:     "strips fragment",
			raw:      "https://mcp.example.com/v1#section",
			want:     "https://mcp.example.com/v1",
			excludes: []string{"#", "section"},
		},
		{
			name:     "strips percent-encoded raw fragment",
			raw:      "https://mcp.example.com/v1#sec%20tion",
			want:     "https://mcp.example.com/v1",
			excludes: []string{"#", "sec"},
		},
		{
			name:     "strips trailing empty hash fragment",
			raw:      "https://mcp.example.com/v1#",
			want:     "https://mcp.example.com/v1",
			excludes: []string{"#"},
		},
		{
			name:     "strips userinfo with password while preserving port",
			raw:      "https://alice:supersecret@mcp.example.com:8443/v1",
			want:     "https://mcp.example.com:8443/v1",
			excludes: []string{"alice", "supersecret"},
		},
		{
			name:     "strips username-only userinfo",
			raw:      "https://alice@mcp.example.com/v1",
			want:     "https://mcp.example.com/v1",
			excludes: []string{"alice"},
		},
		{
			name:     "strips userinfo query and fragment together",
			raw:      "https://user:pass@mcp.example.com:8443/v1/mcp?api_key=tok123#frag",
			want:     "https://mcp.example.com:8443/v1/mcp",
			excludes: []string{"user", "pass", "tok123", "frag"},
		},
		{
			name:     "trims leading and trailing whitespace before redacting userinfo",
			raw:      "  https://user:secret@host/mcp",
			want:     "https://host/mcp",
			excludes: []string{"user", "secret"},
		},
		{
			name:     "schemeless credential-bearing url returns sentinel without leaking secrets",
			raw:      "user:secret@host/mcp",
			want:     redactedInvalidURL,
			excludes: []string{"user", "secret", "host"},
		},
		{
			name:     "opaque https credential-bearing url returns sentinel without leaking secrets",
			raw:      "https:user:secret@host/mcp",
			want:     redactedInvalidURL,
			excludes: []string{"user", "secret", "host"},
		},
		{
			name:     "non-http scheme with credentials returns sentinel without leaking secrets",
			raw:      "ftp://user:secret@host/mcp",
			want:     redactedInvalidURL,
			excludes: []string{"user", "secret", "host", "ftp"},
		},
		{
			name:     "hostless https url returns sentinel",
			raw:      "https:///mcp?tok=secret",
			want:     redactedInvalidURL,
			excludes: []string{"secret", "tok"},
		},
		{
			name:     "protocol-relative credential-bearing url returns sentinel",
			raw:      "//user:secret@host/mcp",
			want:     redactedInvalidURL,
			excludes: []string{"user", "secret", "host"},
		},
		{
			name:     "malformed credential-bearing url returns sentinel without leaking secrets",
			raw:      "https://user:supersecret@[::1:bad?tok=abc",
			want:     redactedInvalidURL,
			excludes: []string{"supersecret", "abc", "user"},
		},
		{
			name:     "malformed url with control char returns sentinel without leaking secrets",
			raw:      "https://user:secret@example.com/mcp\x7f?k=tok999",
			want:     redactedInvalidURL,
			excludes: []string{"secret", "tok999"},
		},
		{
			name:     "malformed url with invalid port returns sentinel without leaking secrets",
			raw:      "https://user:pw@example.com:notaport/mcp?q=leak",
			want:     redactedInvalidURL,
			excludes: []string{"pw", "leak"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := RedactURL(tc.raw)
			assert.Equal(t, tc.want, got)
			for _, forbidden := range tc.excludes {
				assert.NotContains(t, got, forbidden)
			}
		})
	}
}
