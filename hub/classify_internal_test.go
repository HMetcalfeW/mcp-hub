package hub

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
)

func TestAListIsClassifiedOnce(t *testing.T) {
	var classified atomic.Int32
	classifyTool = func(target engine.Target, def *mcp.Tool) (catalog.Classification, error) {
		classified.Add(1)
		return engine.Classify(target, def)
	}
	t.Cleanup(func() { classifyTool = engine.Classify })

	tool := func(name string) hubtest.Tool { return hubtest.Tool{Definition: &mcp.Tool{Name: name}} }
	s := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{tool("get"), tool("add")}})
	h := internalHub(t, Options{}, Server{Name: "fake", URL: s.URL(), Transport: s.Transport()})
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
		}
	}
	use()
	assert.EqualValues(t, 2, classified.Load(), "two tools, one list")

	s.SetTools(tool("get"), tool("add"), tool("new"))
	_, err := h.Tool(t.Context(), "fake__new") // a name not held has the list read
	require.NoError(t, err)
	use()
	assert.EqualValues(t, 5, classified.Load(), "and three more for the next list")
}
