package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Pins the bytes Save writes for every persisted field.
func TestPinnedFileFormat(t *testing.T) {
	strict := false
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, Save(path, &Config{
		Daemon: DaemonConfig{Listen: "127.0.0.1:7000"},
		Policy: PolicyConfig{
			DefaultWrite:       PolicyAllow,
			DefaultDestructive: PolicyDeny,
			StrictDestructive:  true,
			Servers: map[string]ServerPolicy{"git": {
				DefaultWrite: PolicyAsk, DefaultDestructive: PolicyDeny,
				Sampling: PolicyDeny, StrictDestructive: &strict,
			}},
			Tools: map[string]string{"git__push": PolicyAsk},
		},
		Servers: map[string]ServerConfig{
			"git": {
				Command: "uvx", Args: []string{"mcp-server-git"}, Profiles: []string{"dev"},
				Tags: []string{"vcs"}, Env: []string{"A_VAR"}, MaxInflight: 2,
				ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "git_log", DefinitionHash: testHashUpper}},
			},
			"web": {Transport: TransportHTTP, URL: "https://example.com/mcp", Auth: AuthBearer, AuthEnv: "TOKEN_VAR"},
		},
	}))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, `[daemon]
  listen = "127.0.0.1:7000"

[policy]
  default_write = "allow"
  default_destructive = "deny"
  default_sampling = "ask"
  strict_destructive = true
  max_output_bytes = 16384
  max_error_bytes = 32768
  result_cache_ttl = "10m"
  [policy.servers]
    [policy.servers.git]
      default_write = "ask"
      default_destructive = "deny"
      sampling = "deny"
      strict_destructive = false
  [policy.tools]
    git__push = "ask"

[servers]
  [servers.git]
    transport = "stdio"
    command = "uvx"
    args = ["mcp-server-git"]
    scope = "session"
    profiles = ["dev"]
    tags = ["vcs"]
    env = ["A_VAR"]
    max_inflight = 2

    [[servers.git.read_only_overrides]]
      tool = "git_log"
      definition_hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  [servers.web]
    transport = "http"
    url = "https://example.com/mcp"
    auth = "bearer"
    auth_env = "TOKEN_VAR"
    scope = "shared"
    max_inflight = 8
`, string(got))
}

// Passthrough holds what a person wrote, so a rewrite of the file must not add
// rules of its own.
func TestSaveWritesNoRuleNobodyWrote(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, Save(path, Default()))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.NotContains(t, string(got), "default_write")
	assert.NotContains(t, string(got), "default_destructive")
	loaded, err := Load(path)
	require.NoError(t, err)
	assert.False(t, loaded.Policy.HasToolRulesFor("srv__tool", "srv"))
}
