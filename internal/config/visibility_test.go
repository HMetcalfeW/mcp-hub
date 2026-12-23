package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToolSettingsAreReadAndKept(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	write := func(body string) {
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	}
	write("[daemon]\nadvertise = \"counts\"\n[servers.srv]\ncommand = \"x\"\nonly_tools = [\"get_*\"]\nhide_tools = [\"get_secret\"]\n")
	_, err := Update(path, func(*Config) error { return nil })
	require.NoError(t, err)
	cfg, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, "counts", cfg.Daemon.Advertise)
	assert.Equal(t, []string{"get_*"}, cfg.Servers["srv"].OnlyTools)
	assert.Equal(t, []string{"get_secret"}, cfg.Servers["srv"].HideTools)

	write("[servers.srv]\ncommand = \"x\"\nonly_tools = []\n")
	_, err = Load(path)
	require.ErrorContains(t, err, "only_tools is empty")

	write("[servers.srv]\ncommand = \"x\"\nhide_tools = [\"delete \"]\n")
	_, err = Load(path)
	require.ErrorContains(t, err, `server "srv"`)
	require.ErrorContains(t, err, "hide_tools pattern")
}

func TestRepoCannotBringBackAHiddenTool(t *testing.T) {
	global := Default()
	global.Servers["github"] = ServerConfig{Transport: TransportStdio, Command: "x", HideTools: []string{"delete_*"}}
	repo := &RepoConfig{Path: "p", Servers: map[string]ServerConfig{
		"github": {Command: "x", OnlyTools: []string{"delete_repo"}},
		"own":    {Command: "y", HideTools: []string{"drop_*"}},
	}}
	merged := MergeRepoConfig(global, repo, TrustStatusTrusted)
	assert.Equal(t, []string{"github"}, merged.ConflictedServers)
	assert.Equal(t, `hide_tools = "delete_*"`, merged.Config.Servers["github"].ToolFilter().Hidden("delete_repo"))
	assert.Equal(t, `hide_tools = "drop_*"`, merged.Config.Servers["own"].ToolFilter().Hidden("drop_table"))
}
