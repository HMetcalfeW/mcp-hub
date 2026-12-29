package hub

import (
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hubtest"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

func TestLinkKeep(t *testing.T) {
	hubtest.CheckLeaks(t)

	tool := func(name string) hubtest.Tool { return hubtest.Tool{Definition: &mcp.Tool{Name: name}} }

	tests := []struct {
		name          string
		prepare       func(t *testing.T, s *hubtest.Server, l *link, up *pool.Upstream)
		wantMoved     bool
		wantTools     []string
		wantFirstLogs int
		wantSameEntry bool
	}{
		{
			name:          "first keep with nil upstream and nil read",
			prepare:       func(*testing.T, *hubtest.Server, *link, *pool.Upstream) {},
			wantMoved:     true,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
		},
		{
			name: "same upstream with nil read",
			prepare: func(_ *testing.T, _ *hubtest.Server, l *link, up *pool.Upstream) {
				l.mu.Lock()
				l.up = up
				l.read = nil
				l.mu.Unlock()
			},
			wantMoved:     true,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
		},
		{
			name: "same upstream and same list version skips reclassify",
			prepare: func(t *testing.T, _ *hubtest.Server, l *link, up *pool.Upstream) {
				t.Helper()
				require.True(t, l.keep(up))
			},
			wantMoved:     false,
			wantTools:     []string{"get"},
			wantFirstLogs: 1,
			wantSameEntry: true,
		},
		{
			name: "same upstream with newer list version updates tools",
			prepare: func(t *testing.T, s *hubtest.Server, l *link, up *pool.Upstream) {
				t.Helper()
				require.True(t, l.keep(up))
				s.SetTools(tool("get"), tool("add"))
				_, err := up.RefreshTools(t.Context())
				require.NoError(t, err)
			},
			wantMoved:     true,
			wantTools:     []string{"get", "add"},
			wantFirstLogs: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				logMu     sync.Mutex
				firstLogs int
			)
			logFn := func(level Level, msg string, _ ...any) {
				if level == LevelInfo && msg == "server listed" {
					logMu.Lock()
					firstLogs++
					logMu.Unlock()
				}
			}

			s := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{tool("get")}})
			h := internalHub(t, Options{Log: logFn}, Server{Name: "fake", URL: s.URL(), Transport: s.Transport()})
			l := h.server("fake").link

			up, err := l.pool.Acquire(t.Context(), "", "", l.spec)
			require.NoError(t, err)

			tc.prepare(t, s, l, up)

			l.mu.Lock()
			prevGen := l.tools.gen
			prevEntry := l.tools.entries["get"]
			l.mu.Unlock()

			moved := l.keep(up)
			assert.Equal(t, tc.wantMoved, moved)

			l.mu.Lock()
			gotUp := l.up
			gotRead := l.read
			gotGen := l.tools.gen
			gotEntries := l.tools.entries
			l.mu.Unlock()

			assert.Same(t, up, gotUp)
			require.NotNil(t, gotRead)
			assert.Same(t, up.Lists(), gotRead)
			assert.Len(t, gotEntries, len(tc.wantTools))
			for _, name := range tc.wantTools {
				assert.Contains(t, gotEntries, name)
			}
			if tc.wantMoved {
				assert.Greater(t, gotGen, prevGen)
			} else {
				assert.Equal(t, prevGen, gotGen)
			}
			if tc.wantSameEntry {
				assert.Same(t, prevEntry, gotEntries["get"])
			}

			logMu.Lock()
			gotFirstLogs := firstLogs
			logMu.Unlock()
			assert.Equal(t, tc.wantFirstLogs, gotFirstLogs)
		})
	}
}
