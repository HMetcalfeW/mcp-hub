package catalog

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// The wanted lines are what these calls wrote to the global logger when they
// chose it themselves. Not parallel: it reads that logger.
func TestLogLines(t *testing.T) {
	buf := testutil.GlobalLog(t)
	bad := []*mcp.Tool{{Name: "broken", InputSchema: make(chan int)}}
	unsafe := "file:///a\nb"
	const hashErr = ` tool=broken err="normalize inputSchema for \"broken\": json: unsupported type: chan int"`
	const uriErr = ` server=fs err="invalid hub resource URI: raw URI contains control characters"`

	for _, tc := range []struct {
		name string
		run  func()
		want string
	}{
		{
			"tool list",
			func() { BuildServerEntry("fs", servercfg.ServerConfig{}, bad, time.Time{}, slog.Default()) },
			"WARN skipping tool with unhashable definition func=catalog.BuildServerEntry server=fs" + hashErr,
		},
		{
			"snapshot",
			func() {
				BuildServerEntryFromSnapshot("fs", servercfg.ServerConfig{}, ServerSnapshot{Tools: bad}, time.Time{}, slog.Default())
			},
			"WARN skipping tool with unhashable definition func=catalog.BuildServerEntryFromSnapshot server=fs" + hashErr,
		},
		{
			"resource link",
			func() {
				RewriteContentResourceURIs("fs", []mcp.Content{&mcp.ResourceLink{URI: unsafe}}, slog.Default())
			},
			"WARN clearing invalid resource link URI func=catalog.RewriteContentResourceURIs" + uriErr,
		},
		{
			"embedded resource in a prompt",
			func() {
				RewritePromptMessageResourceURIs("fs", []*mcp.PromptMessage{
					{Content: &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: unsafe}}},
				}, slog.Default())
			},
			"WARN clearing invalid embedded resource URI func=catalog.RewritePromptMessageResourceURIs" + uriErr,
		},
		{
			"fallback",
			func() {
				RewriteReadResourceResultURIs("fs", "file:///a", &mcp.ReadResourceResult{
					Contents: []*mcp.ResourceContents{{URI: "file:///a"}},
				}, slog.Default())
			},
			`WARN ignoring invalid fallback hub URI for resource contents func=catalog.RewriteReadResourceResultURIs server=fs err="invalid hub resource URI: must start with \"mcp-hub://server/\""`,
		},
		{
			"read contents",
			func() {
				RewriteReadResourceResultURIs("fs", "", &mcp.ReadResourceResult{
					Contents: []*mcp.ResourceContents{{URI: unsafe}},
				}, slog.Default())
			},
			"WARN clearing or falling back invalid read resource contents URI func=catalog.RewriteReadResourceResultURIs" + uriErr,
		},
	} {
		buf.Reset()
		tc.run()
		assert.Equal(t, tc.want, strings.TrimSuffix(buf.String(), "\n"), tc.name)
	}
}
