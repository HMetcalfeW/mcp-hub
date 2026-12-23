package catalog

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

func buildQualityCatalog() (*Catalog, *servercfg.Config) {
	cfg := &servercfg.Config{Servers: map[string]servercfg.ServerConfig{}}
	cat := NewCatalog()
	for _, s := range searchCorpusServers() {
		srv := servercfg.ServerConfig{Command: s.name + "-mcp", Tags: s.tags}
		cfg.Servers[s.name] = srv
		tools := make([]*mcp.Tool, 0, len(s.tools))
		for _, t := range s.tools {
			tools = append(tools, qualityTool(t.name, t.desc, t.params))
		}
		cat.Servers[s.name] = BuildServerEntry(s.name, srv, tools, time.Unix(0, 0).UTC(), nil)
	}
	return cat, cfg
}

func qualityTool(name, desc, params string) *mcp.Tool {
	props := map[string]any{}
	for _, p := range strings.Fields(params) {
		props[p] = map[string]any{"type": "string"}
	}
	return &mcp.Tool{Name: name, Description: desc, InputSchema: map[string]any{"type": "object", "properties": props}}
}

type qualityReport struct {
	answerable  int      // queries that have a right tool
	first       int      // a right tool is first
	top3        int      // a right tool is in the first 3
	top6        int      // a right tool is in the first 6, the default limit
	missed      []string // a right tool exists and none is in the first 6
	foundNone   []string // a right tool exists and nothing is returned
	falseFinds  []string // no tool is right and something is returned
	firstPlaces []string // queries with a right tool first
}

func measureSearch(cat *Catalog, cfg *servercfg.Config) qualityReport {
	var r qualityReport
	for _, q := range searchCorpusQueries() {
		matches := Search(cat, cfg, "", SearchRequest{Query: q.query}).Matches
		if len(q.want) == 0 {
			if len(matches) > 0 {
				r.falseFinds = append(r.falseFinds, q.query)
			}
			continue
		}
		r.answerable++
		if len(matches) == 0 {
			r.foundNone = append(r.foundNone, q.query)
		}
		rank := slices.IndexFunc(matches, func(m ToolMatch) bool { return slices.Contains(q.want, m.ID) })
		if rank < 0 {
			r.missed = append(r.missed, q.query)
			continue
		}
		r.top6++
		if rank < 3 {
			r.top3++
		}
		if rank == 0 {
			r.first++
			r.firstPlaces = append(r.firstPlaces, q.query)
		}
	}
	return r
}

// TestSearchQuality holds the measured quality of search on the corpus, so that
// a change in ranking is noticed. Run with -v to see the report.
func TestSearchQuality(t *testing.T) {
	cat, cfg := buildQualityCatalog()
	for _, q := range searchCorpusQueries() {
		for _, id := range q.want {
			srv, name, _ := strings.Cut(id, "__")
			_, found := findToolEntry(cat.Servers[srv].Tools, name)
			assert.True(t, found, "query %q wants unknown tool %s", q.query, id)
		}
	}

	r := measureSearch(cat, cfg)
	t.Logf("queries with a right tool: %d; first: %d; in first 3: %d; in first 6: %d",
		r.answerable, r.first, r.top3, r.top6)
	t.Logf("missed: %q", r.missed)
	t.Logf("found nothing: %q", r.foundNone)
	t.Logf("found something when nothing is right: %q", r.falseFinds)

	assert.Equal(t, []int{74, 45, 46, 53}, []int{r.answerable, r.first, r.top3, r.top6},
		"answerable, first, in first 3, in first 6")
	assert.Equal(t, []string{
		"list pull requests", "merge pull request", "create issue", "send message", "run query",
		"describe table", "read file", "on call", "release tag", "send_email", "forge__search_code",
		"scale deployment", "repo", "search docs", "rollback deploy", "config", "cal events", "releases",
		"issues", "branch commits", "table indexes", "index", "channel", "alerts", "dashboards", "labels",
		"events", "pods", "sprint", "queries slow", "forge search", "tracker create", "chat send",
		"calendar create", "database list", "mail search", "monitoring logs", "files delete",
		"deploy logs", "clouddocs pricing", "who is on call", "meeting room", "vacation away",
		"share document link", "mute noisy alarm",
	}, r.firstPlaces, "right tool first")
	assert.Equal(t, []string{
		"doc", "dash", "avail", "attach", "perm", "arch", "repl count", "pipe", "sched meet", "incid",
		"pr", "env", "repos", "contact", "quota", "price", "reactions", "code review", "open a bug",
		"dm someone", "undo bad release",
	}, r.missed, "right tool not in the first 6")
	assert.Equal(t, []string{
		"doc", "dash", "avail", "attach", "perm", "arch", "repl count", "pipe", "sched meet", "incid",
		"pr", "env", "repos", "contact", "quota", "price", "reactions",
	}, r.foundNone, "found nothing")
	assert.Equal(t, []string{
		"book flight", "image resize",
	}, r.falseFinds, "found something when nothing is right")
}

// BenchmarkSearch measures one discovery over 1,000 tools.
func BenchmarkSearch(b *testing.B) {
	cfg := &servercfg.Config{Servers: map[string]servercfg.ServerConfig{}}
	cat := NewCatalog()
	corpus := searchCorpusServers()
	total := 0
	for copyNo := 0; total < 1000; copyNo++ {
		for _, s := range corpus {
			name := s.name + strconv.Itoa(copyNo)
			srv := servercfg.ServerConfig{Command: name, Tags: s.tags}
			var tools []*mcp.Tool
			for _, t := range s.tools {
				if total < 1000 {
					tools = append(tools, qualityTool(t.name, t.desc, t.params))
					total++
				}
			}
			if len(tools) == 0 {
				continue
			}
			cfg.Servers[name] = srv
			cat.Servers[name] = BuildServerEntry(name, srv, tools, time.Unix(0, 0).UTC(), nil)
		}
	}
	for _, query := range []string{"list pull requests", "repo", "why is request slow"} {
		b.Run(strings.ReplaceAll(query, " ", "_"), func(b *testing.B) {
			for b.Loop() {
				Search(cat, cfg, "", SearchRequest{Query: query})
			}
		})
	}
}
