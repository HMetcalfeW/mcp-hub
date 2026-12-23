package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testHashLower = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testHashUpper = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	testHashAlt   = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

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
