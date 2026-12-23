package catalog

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
