package daemon

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// syncedEntry is what listing a server at the given time with these tools gives.
func syncedEntry(name string, srv config.ServerConfig, at time.Time, tools ...string) catalog.ServerEntry {
	list := make([]*mcp.Tool, len(tools))
	for i, tool := range tools {
		list[i] = &mcp.Tool{Name: tool, InputSchema: map[string]any{"type": "object"}}
	}
	return catalog.BuildServerEntry(name, srv, list, at, nil)
}

func syncTestDaemon(t *testing.T, names ...string) (*Daemon, map[string]config.ServerConfig) {
	t.Helper()
	cfg := config.Default()
	for _, name := range names {
		cfg.Servers[name] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", name)
	}
	runtimeDir := shortTempDir(t)
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg)})
	return d, d.configSnapshot().Servers
}

func TestSyncDoesNotStoreAnOlderListOverANewerOne(t *testing.T) {
	t.Parallel()

	d, servers := syncTestDaemon(t, "a")
	view := d.resolveEffectiveView("")
	at := time.Now().UTC()
	existing := catalog.NewCatalog()
	existing.Servers["a"] = syncedEntry("a", servers["a"], at.Add(-time.Hour), "old_tool")
	synced := catalog.NewCatalog()
	synced.Servers["a"] = syncedEntry("a", servers["a"], at, "old_tool")
	// A session listed the server after the sync had.
	d.commitServerCatalogEntry(view, "a", syncedEntry("a", servers["a"], at.Add(time.Second), "old_tool", "new_tool"), "", false)

	report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: "a", Status: catalog.SyncStatusOK, ToolCount: 1}}}
	require.NoError(t, d.applySyncResult(context.Background(), view, "", existing, synced, report))

	stored, err := catalog.Load(config.CatalogPath(d.cacheDir))
	require.NoError(t, err)
	assert.Len(t, stored.Servers["a"].Tools, 2, "the newer list is gone")
	assert.Len(t, d.catalogSnapshot().Servers["a"].Tools, 2)
	require.Len(t, report.Servers, 1)
	assert.Equal(t, 2, report.Servers[0].ToolCount, "the report is not of the list that is stored")
	assert.Equal(t, 1, report.Servers[0].Added)
}

func TestSyncsThatEndTogetherKeepEveryServer(t *testing.T) {
	t.Parallel()

	names := make([]string, 8)
	for i := range names {
		names[i] = fmt.Sprintf("s%d", i)
	}
	d, servers := syncTestDaemon(t, names...)
	view := d.resolveEffectiveView("")

	// One round can pass by luck without the lock, so there are several.
	for round := range 20 {
		d.catMu.Lock()
		d.cat = catalog.NewCatalog()
		d.catMu.Unlock()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, name := range names {
			synced := catalog.NewCatalog()
			synced.Servers[name] = syncedEntry(name, servers[name], time.Now().UTC(), "tool")
			report := &catalog.SyncReport{Servers: []catalog.ServerSyncReport{{Server: name, Status: catalog.SyncStatusOK}}}
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				assert.NoError(t, d.applySyncResult(context.Background(), view, name, nil, synced, report))
			}()
		}
		close(start)
		wg.Wait()
		stored, err := catalog.Load(config.CatalogPath(d.cacheDir))
		require.NoError(t, err)
		require.Len(t, stored.Servers, len(names), "round %d", round)
		require.Len(t, d.catalogSnapshot().Servers, len(names), "round %d", round)
	}
}

func TestClientResponseLimit(t *testing.T) {
	t.Parallel()

	sockPath := filepath.Join(shortTempDir(t), "api.sock")
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "unix", sockPath)
	require.NoError(t, err)
	// Each answer is valid JSON, padded to one byte over the limit of an ordinary
	// call, or of a sync for a sync that names a server.
	srv := &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := maxHTTPResponseBytes + 1
		if body, _ := io.ReadAll(r.Body); strings.Contains(string(body), "server") {
			size = maxSyncResponseBytes + 1
		}
		_, _ = fmt.Fprintf(w, "{%s}", strings.Repeat(" ", size-2))
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	client := NewClient(sockPath)

	_, err = client.Sync(context.Background(), SyncRequest{})
	require.NoError(t, err, "a sync report may be larger than other answers")
	_, err = client.Health(context.Background())
	require.EqualError(t, err, "GET /v1/health: the daemon's answer is larger than 4 MiB")
	_, err = client.Sync(context.Background(), SyncRequest{Server: "a"})
	assert.EqualError(t, err, "POST /v1/sync: the daemon's answer is larger than 64 MiB")
}
