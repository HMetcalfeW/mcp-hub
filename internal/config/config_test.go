package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefault(t *testing.T) {
	cfg := Default()
	require.NotNil(t, cfg)
	assert.NotNil(t, cfg.Servers)
	assert.Empty(t, cfg.Servers)
	assert.NoError(t, cfg.Validate())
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
		}
		norm := orig.Normalized()
		norm.Args[0] = "changed"
		norm.Profiles[0] = "changed"
		norm.Tags[0] = "changed"
		norm.Env[0] = "CHANGED"

		assert.Equal(t, []string{"a"}, orig.Args)
		assert.Equal(t, []string{"p1"}, orig.Profiles)
		assert.Equal(t, []string{"t1"}, orig.Tags)
		assert.Equal(t, []string{"VAR_A"}, orig.Env)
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
		require.NoError(t, orig.AddServer("fs", ServerConfig{
			Command:  "npx",
			Args:     []string{"-y", "srv"},
			Profiles: []string{"work"},
			Tags:     []string{"files"},
			Env:      []string{"HOME_EXTRA"},
		}))

		cloned := orig.Clone()
		require.NotNil(t, cloned)
		assert.Equal(t, orig, cloned)

		srv := cloned.Servers["fs"]
		srv.Args[0] = "changed"
		srv.Profiles[0] = "changed"
		srv.Tags[0] = "changed"
		srv.Env[0] = "CHANGED"
		cloned.Servers["fs"] = srv
		cloned.Servers["extra"] = ServerConfig{Command: "cat"}

		assert.Len(t, orig.Servers, 1)
		assert.Equal(t, []string{"-y", "srv"}, orig.Servers["fs"].Args)
		assert.Equal(t, []string{"work"}, orig.Servers["fs"].Profiles)
		assert.Equal(t, []string{"files"}, orig.Servers["fs"].Tags)
		assert.Equal(t, []string{"HOME_EXTRA"}, orig.Servers["fs"].Env)
	})
}
