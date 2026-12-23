package catalog

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

func TestRankScoresNeverRise(t *testing.T) {
	tool := func(name, description string) Doc {
		return NewDoc("srv", nil, &mcp.Tool{Name: name, Description: description})
	}
	// One whole word against a tool full of words that only begin with it.
	docs := []Doc{
		tool("issues_issued_issuer", "issues issued issuer issuing"),
		tool("tracker", "one issue among a great many other words that dilute it very much indeed"),
		tool("unrelated", "nothing"),
	}
	hits := Rank(docs, "issue")
	require.Len(t, hits, 2)
	assert.Equal(t, "srv__tracker", hits[0].ID, "a whole word comes first")
	assert.GreaterOrEqual(t, hits[0].Score, hits[1].Score)
	assert.Positive(t, hits[1].Score)

	all := Rank(docs, "")
	require.Len(t, all, 3)
	assert.Equal(t, []Hit{{ID: "srv__issues_issued_issuer"}, {ID: "srv__tracker"}, {ID: "srv__unrelated"}}, all)
}

func TestDistrustDropsWhatLowersTheTier(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tool   string
		ann    *mcp.ToolAnnotations
		tier   guard.Tier
		source TierSource
	}{
		{"read claim", "look", &mcp.ToolAnnotations{ReadOnlyHint: true}, guard.TierWrite, FromDefault},
		{"read claim, destructive name", "delete_all", &mcp.ToolAnnotations{ReadOnlyHint: true}, guard.TierDestructive, FromName},
		{"harmless claim, destructive name", "delete_all", &mcp.ToolAnnotations{DestructiveHint: new(false)}, guard.TierDestructive, FromName},
		{"harmless claim, plain name", "add", &mcp.ToolAnnotations{DestructiveHint: new(false)}, guard.TierWrite, FromAnnotation},
		{"destructive claim", "look", &mcp.ToolAnnotations{DestructiveHint: new(true)}, guard.TierDestructive, FromAnnotation},
	} {
		c, err := Classify(&mcp.Tool{Name: tc.tool, Annotations: tc.ann}, false, nil)
		require.NoError(t, err)
		got := c.Distrust(tc.tool, false)
		assert.Equal(t, tc.tier, got.Tier, tc.name)
		assert.Equal(t, tc.source, got.Source, tc.name)
		assert.Equal(t, c.Hash, got.Hash, tc.name)
	}
}
