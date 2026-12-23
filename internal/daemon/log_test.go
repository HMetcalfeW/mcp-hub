package daemon

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// Not parallel: it reads the global logger.
func TestClearedResourceURIIsLogged(t *testing.T) {
	buf := testutil.GlobalLog(t)

	rewriteToolResultResourceURIs("fs", &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.ResourceLink{URI: "file:///a\nb"}},
	})

	assert.Equal(t, "WARN clearing invalid resource link URI func=catalog.RewriteContentResourceURIs server=fs"+
		" err=\"invalid hub resource URI: raw URI contains control characters\"\n", buf.String())
}
