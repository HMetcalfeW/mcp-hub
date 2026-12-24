package catalog

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// A changed digest would mark every synced server stale or drop a pinned override.
func TestPinnedHashes(t *testing.T) {
	assert.Equal(t, "02982fc9c336d54a2c5f3987034b9231fbcea3506fa41a01dea360fd0e21e775", StaticConfigHash(servercfg.ServerConfig{}))
	assert.Equal(t, "626fc41d218f657f6077cd3758dccb49fc314fed9557d1f698b25633ce6cb3d7", StaticConfigHash(servercfg.ServerConfig{
		Transport: servercfg.TransportStdio,
		Command:   "uvx",
		Args:      []string{"mcp-server-git", "--repository", "."},
		Scope:     servercfg.ScopeSession,
		Env:       []string{"B_VAR", "A_VAR=secret"},
	}))
	assert.Equal(t, "d6c594419b1d09efa31fdaec43fc30fc03be2fc4bb162e537fa7f446209d1311", StaticConfigHash(servercfg.ServerConfig{
		Transport: servercfg.TransportHTTP,
		URL:       "https://example.com/mcp",
		Auth:      servercfg.AuthBearer,
		AuthEnv:   "TOKEN_VAR",
	}))

	tool := &mcp.Tool{
		Name:        "git_status",
		Description: "Show the working tree status",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}},
		Annotations: &mcp.ToolAnnotations{Title: "Status"},
	}
	hash, err := DefinitionHash(tool)
	require.NoError(t, err)
	assert.Equal(t, "d14e32e637e08a26d152f5b7d7e3add7f7742689660d865468917b900af2342f", hash)
	tier, _, matched, stale, err := ClassifyTool(tool, false,
		[]servercfg.ReadOnlyOverride{{Tool: "git_status", DefinitionHash: "d14e32e637e08a26d152f5b7d7e3add7f7742689660d865468917b900af2342f"}})
	require.NoError(t, err)
	assert.Equal(t, "read", string(tier))
	assert.True(t, matched)
	assert.False(t, stale)
}
