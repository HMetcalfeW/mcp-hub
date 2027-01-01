package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

func TestToolsCommand(t *testing.T) {
	runtimeDir, cfgPath := setupIsolatedEnv(t)
	server := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, nil)
	for _, name := range []string{"delete_repo", "get_file", "odd\x1b[31m"} {
		server.AddTool(&mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			})
	}
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	t.Cleanup(ts.Close) // after the daemon, which was started later
	cfg := config.Default()
	cfg.Servers["gh"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL}
	require.NoError(t, config.Save(cfgPath, cfg))
	startInProcessDaemon(t, runtimeDir, cfgPath, Version)
	ctx := context.Background()
	saved := func() config.ServerConfig {
		c, err := config.Load(cfgPath)
		require.NoError(t, err)
		return c.Servers["gh"]
	}

	out, errOut, code := invokeRun(ctx, []string{"tools", "hide", "gh", "delete_*", "nope"})
	require.Equal(t, exitOK, code, errOut)
	assert.Equal(t, []string{"delete_*", "nope"}, saved().HideTools)
	assert.Contains(t, out, "its tools are not known yet")

	out, errOut, code = invokeRun(ctx, []string{"tools", "gh"})
	require.Equal(t, exitOK, code, errOut)
	assert.Contains(t, out, "gh: indexed, 3 tools, 1 hidden")
	assert.Contains(t, out, `hidden by hide_tools = "delete_*"`)
	assert.Contains(t, out, `"odd\x1b[31m"`)
	assert.NotContains(t, out, "\x1b", "a server writes nothing to the terminal")
	assert.Contains(t, out, `matches no tool: "nope"`)

	_, errOut, code = invokeRun(ctx, []string{"ls"})
	require.Equal(t, exitOK, code, errOut)
	assert.Contains(t, errOut, `warning: server gh: pattern "nope" matches no tool`)
	out, errOut, code = invokeRun(ctx, []string{"sync"})
	require.Equal(t, exitOK, code, errOut)
	assert.Contains(t, out, `warning: server gh: pattern "nope" matches no tool`)

	out, errOut, code = invokeRun(ctx, []string{"tools", "--json"})
	require.Equal(t, exitOK, code, errOut)
	var listed daemon.ToolsListResponse
	require.NoError(t, json.Unmarshal([]byte(out), &listed))
	require.Len(t, listed.Servers[0].Tools, 3)

	out, _, code = invokeRun(ctx, []string{"tools", "hide", "gh", "delete_*", "zzz_*"})
	require.Equal(t, exitOK, code)
	assert.Equal(t, []string{"delete_*", "nope", "zzz_*"}, saved().HideTools)
	assert.Contains(t, out, `"zzz_*" matches no tool of gh`)
	assert.NotContains(t, out, `"delete_*" matches no tool`)

	out, _, code = invokeRun(ctx, []string{"tools", "show", "gh", "nope", "zzz_*", "delete_repo"})
	require.Equal(t, exitOK, code)
	assert.Equal(t, []string{"delete_*"}, saved().HideTools)
	assert.Nil(t, saved().OnlyTools, "show makes no only_tools list where there is none")
	assert.Contains(t, out, `delete_repo is still hidden by hide_tools = "delete_*"`)

	_, _, code = invokeRun(ctx, []string{"tools", "show", "gh", "delete_*"})
	require.Equal(t, exitOK, code)
	assert.Empty(t, saved().HideTools)

	_, err := config.Update(cfgPath, func(c *config.Config) error {
		s := c.Servers["gh"]
		s.OnlyTools = []string{"get_*"}
		c.Servers["gh"] = s
		return nil
	})
	require.NoError(t, err)
	_, _, code = invokeRun(ctx, []string{"tools", "show", "gh", "delete_repo"})
	require.Equal(t, exitOK, code)
	assert.Equal(t, []string{"get_*", "delete_repo"}, saved().OnlyTools)

	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"tools", "hide", "gh"}, exitUsage, "at least one pattern"},
		{[]string{"tools", "a", "b"}, exitUsage, `unexpected argument "b"`},
		{[]string{"tools", "--nope"}, exitUsage, "flag provided but not defined"},
		{[]string{"tools", "hide", "other", "x"}, exitError, `server "other" is not in`},
		{[]string{"tools", "hide", "gh", "a "}, exitError, "hide_tools pattern"},
		{[]string{"tools", "nope"}, exitError, `server "nope" is not available`},
	} {
		_, errOut, code := invokeRun(ctx, tc.args)
		assert.Equal(t, tc.code, code, tc.args)
		assert.Contains(t, errOut, tc.want, tc.args)
	}
	for _, args := range [][]string{{"tools", "--help"}, {"tools", "hide", "-h"}} {
		out, _, code := invokeRun(ctx, args)
		assert.Equal(t, exitOK, code)
		assert.Contains(t, out, "Usage: hub tools")
		assert.Contains(t, out, "drop its comments")
	}
}

func TestReportPatternsNilCatalogFallback(t *testing.T) {
	tests := []struct {
		name    string
		corrupt bool
	}{
		{name: "corrupt catalog returns nil and falls back", corrupt: true},
		{name: "missing catalog returns empty catalog and falls back", corrupt: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runtimeDir, _ := setupIsolatedEnv(t)
			cacheDir := filepath.Join(runtimeDir, "cache")
			if tc.corrupt {
				require.NoError(t, os.MkdirAll(cacheDir, 0o700))
				require.NoError(t, os.WriteFile(config.CatalogPath(cacheDir), []byte("{invalid"), 0o600))
				require.Nil(t, loadCatalogBestEffort())
			} else {
				require.NotNil(t, loadCatalogBestEffort())
			}

			var out bytes.Buffer
			reportPatterns(&out, "hide", "gh", config.ServerConfig{HideTools: []string{"delete_*"}}, []string{"delete_*"})
			assert.Equal(t, "its tools are not known yet; 'hub tools gh' lists them\n", out.String())
		})
	}
}
