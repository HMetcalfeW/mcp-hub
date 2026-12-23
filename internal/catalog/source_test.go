package catalog

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

func TestClassifySaysWhatDecided(t *testing.T) {
	claimsRead := &mcp.ToolAnnotations{ReadOnlyHint: true}
	pinned := &mcp.Tool{Name: "delete_record"}
	hash, err := DefinitionHash(pinned)
	require.NoError(t, err)
	pin := func(tool, hash string) []servercfg.ReadOnlyOverride {
		return []servercfg.ReadOnlyOverride{{Tool: tool, DefinitionHash: hash}}
	}

	for name, tc := range map[string]struct {
		tool      *mcp.Tool
		strict    bool
		overrides []servercfg.ReadOnlyOverride
		tier      guard.Tier
		source    TierSource
	}{
		"pinned":            {tool: pinned, overrides: pin("delete_record", hash), tier: guard.TierRead, source: FromAccepted},
		"claims read":       {tool: &mcp.Tool{Name: "delete_record", Annotations: claimsRead}, tier: guard.TierRead, source: FromAnnotation},
		"claims harmless":   {tool: &mcp.Tool{Name: "delete_record", Annotations: &mcp.ToolAnnotations{DestructiveHint: new(false)}}, tier: guard.TierWrite, source: FromAnnotation},
		"claims harmful":    {tool: &mcp.Tool{Name: "note", Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)}}, tier: guard.TierDestructive, source: FromAnnotation},
		"destructive name":  {tool: &mcp.Tool{Name: "delete_record"}, tier: guard.TierDestructive, source: FromName},
		"nothing said":      {tool: &mcp.Tool{Name: "note"}, tier: guard.TierWrite, source: FromDefault},
		"nothing, strict":   {tool: &mcp.Tool{Name: "note"}, strict: true, tier: guard.TierDestructive, source: FromDefault},
		"stale pin on read": {tool: &mcp.Tool{Name: "note", Annotations: claimsRead}, overrides: pin("note", "0"), tier: guard.TierWrite, source: FromDefault},
	} {
		c, err := Classify(tc.tool, tc.strict, tc.overrides)
		require.NoError(t, err, name)
		assert.Equal(t, tc.tier, c.Tier, name)
		assert.Equal(t, tc.source, c.Source, name)
	}
}
