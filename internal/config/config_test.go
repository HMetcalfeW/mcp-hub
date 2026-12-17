package config

import (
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
	assert.Equal(t, DefaultPolicy(), cfg.Policy)
	assert.NotNil(t, cfg.Servers)
	assert.Empty(t, cfg.Servers)
	assert.NoError(t, cfg.Validate())
}

func TestDefaultPolicy(t *testing.T) {
	p := DefaultPolicy()
	assert.Equal(t, DefaultPolicyWrite, p.DefaultWrite)
	assert.Equal(t, DefaultPolicyDestructive, p.DefaultDestructive)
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
				StrictDestructive:  true,
				MaxOutputBytes:     8192,
				MaxErrorBytes:      16384,
				ResultCacheTTL:     "15m",
				Servers: map[string]ServerPolicy{
					"fs":   {DefaultWrite: PolicyAllow, DefaultDestructive: PolicyAsk},
					"docs": {},
				},
				Tools: map[string]string{
					"fs__write_file":  PolicyAllow,
					"fs__delete_file": PolicyAsk,
					"fs__drop_all":    PolicyDeny,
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
				StrictDestructive:  true,
				MaxOutputBytes:     4096,
				MaxErrorBytes:      8192,
				ResultCacheTTL:     "30s",
				Servers:            map[string]ServerPolicy{"fs": {DefaultWrite: PolicyDeny}},
				Tools:              map[string]string{"fs__rm": PolicyAsk},
			},
			want: PolicyConfig{
				DefaultWrite:       PolicyAsk,
				DefaultDestructive: PolicyAllow,
				StrictDestructive:  true,
				MaxOutputBytes:     4096,
				MaxErrorBytes:      8192,
				ResultCacheTTL:     "30s",
				Servers:            map[string]ServerPolicy{"fs": {DefaultWrite: PolicyDeny}},
				Tools:              map[string]string{"fs__rm": PolicyAsk},
			},
		},
		{
			name: "preserves negative byte budgets for validation",
			in:   PolicyConfig{MaxOutputBytes: -10, MaxErrorBytes: -20},
			want: PolicyConfig{
				DefaultWrite:       DefaultPolicyWrite,
				DefaultDestructive: DefaultPolicyDestructive,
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

	t.Run("clone isolates maps", func(t *testing.T) {
		orig := PolicyConfig{
			DefaultWrite: PolicyAsk,
			Servers:      map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAllow}},
			Tools:        map[string]string{"fs__rm": PolicyDeny},
		}
		cloned := orig.Clone()
		assert.Equal(t, orig, cloned)

		cloned.Servers["fs"] = ServerPolicy{DefaultWrite: PolicyDeny}
		cloned.Servers["new"] = ServerPolicy{DefaultDestructive: PolicyAsk}
		cloned.Tools["fs__rm"] = PolicyAllow
		cloned.Tools["fs__new"] = PolicyAsk

		assert.Equal(t, map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAllow}}, orig.Servers)
		assert.Equal(t, map[string]string{"fs__rm": PolicyDeny}, orig.Tools)
	})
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
			name:        "unsupported http transport",
			serverName:  "remote",
			srv:         ServerConfig{Transport: "http", Command: "echo"},
			wantErr:     true,
			errContains: "Milestone 1",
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
		orig.Policy.Servers = map[string]ServerPolicy{
			"fs": {DefaultWrite: PolicyAsk, DefaultDestructive: PolicyDeny},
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

		cloned.Policy.Servers["fs"] = ServerPolicy{DefaultWrite: PolicyAllow}
		cloned.Policy.Servers["extra"] = ServerPolicy{DefaultDestructive: PolicyAsk}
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

		assert.Equal(t, map[string]ServerPolicy{"fs": {DefaultWrite: PolicyAsk, DefaultDestructive: PolicyDeny}}, orig.Policy.Servers)
		assert.Equal(t, map[string]string{"fs__delete": PolicyDeny}, orig.Policy.Tools)
		assert.Len(t, orig.Servers, 1)
		assert.Equal(t, []string{"-y", "srv"}, orig.Servers["fs"].Args)
		assert.Equal(t, []string{"work"}, orig.Servers["fs"].Profiles)
		assert.Equal(t, []string{"files"}, orig.Servers["fs"].Tags)
		assert.Equal(t, []string{"HOME_EXTRA"}, orig.Servers["fs"].Env)
		assert.Equal(t, []ReadOnlyOverride{{Tool: "list_dir", DefinitionHash: testHashLower}}, orig.Servers["fs"].ReadOnlyOverrides)
	})
}
