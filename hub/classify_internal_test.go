package hub

import (
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
)

// An entry is what classifying a definition made, so a definition that gets
// another one was classified again. Every read of a list makes new definitions,
// so this holds however often the list is read.
func TestAListIsClassifiedOnce(t *testing.T) {
	tool := func(name string) hubtest.Tool { return hubtest.Tool{Definition: &mcp.Tool{Name: name}} }
	s := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{tool("get"), tool("add")}})
	set := Server{Name: "fake", URL: s.URL(), Transport: s.Transport()}
	h := internalHub(t, Options{}, set)
	made := map[*mcp.Tool]*core.Entry{}
	use := func() {
		t.Helper()
		for range 3 {
			_, err := h.List(t.Context(), ListRequest{Wait: 5 * time.Second})
			require.NoError(t, err)
			_, err = h.Search(t.Context(), SearchRequest{})
			require.NoError(t, err)
			_, err = h.Tool(t.Context(), "fake__get")
			require.NoError(t, err)
			h.Status()
			require.NoError(t, h.SetServers([]Server{set})) // the same settings again
			entries, listed := h.inScope(nil)[0].list()
			require.True(t, listed)
			for name, e := range entries {
				if first := made[e.Def]; first != nil {
					assert.Same(t, first, e, "%s was classified again", name)
				}
				made[e.Def] = e
			}
		}
	}
	use()

	s.SetTools(tool("get"), tool("add"), tool("new"))
	_, err := h.Tool(t.Context(), "fake__new") // a name not held has the list read
	require.NoError(t, err)
	use()
	assert.GreaterOrEqual(t, len(made), 5, "two tools, then three")
}
