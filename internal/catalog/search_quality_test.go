package catalog

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
// a change in ranking or in the weight of partial words is noticed. Run with -v
// to see the report.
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

	assert.Equal(t, []int{113, 97, 101, 106}, []int{r.answerable, r.first, r.top3, r.top6},
		"answerable, first, in first 3, in first 6")
	assert.Equal(t, []string{
		"list pull requests", "merge pull request", "create issue", "send message", "run query",
		"describe table", "read file", "on call", "release tag", "send_email", "forge__search_code",
		"scale deployment", "repo", "search repo", "create repo", "doc", "search docs", "deploy",
		"rollback deploy", "config", "dash", "cal events", "avail", "attach", "perm", "pipe", "incid",
		"repos", "releases", "issues", "branch commits", "table indexes", "index", "channel", "alerts",
		"dashboards", "labels", "events", "pods", "sprint", "contact", "quota", "price", "queries slow",
		"reactions", "forge search", "tracker create", "chat send", "calendar create", "database list",
		"mail search", "monitoring logs", "files delete", "deploy logs", "clouddocs pricing",
		"who is on call", "meeting room", "vacation away", "share document link", "mute noisy alarm",
		"get repo", "find regio", "show repo", "list dash", "get dash", "list incid", "create incid",
		"list remind", "create remind", "list deploy", "get deploy", "restart deploy", "search doc",
		"read doc", "get attach", "list dir", "create dir", "list perm", "list namesp", "get avail",
		"list conn", "create chan", "get repos", "show events", "get dashboards", "find contacts",
		"add reactions", "get quotas", "list attachments", "show releases", "list permissions",
		"delete pods", "delete events", "add labels", "create reminders", "get traces", "list profile",
	}, r.firstPlaces, "right tool first")
	assert.Equal(t, []string{
		"pr", "env", "code review", "open a bug", "dm someone", "undo bad release", "list price",
	}, r.missed, "right tool not in the first 6")
	assert.Equal(t, []string{
		"pr", "env",
	}, r.foundNone, "found nothing")
	assert.Equal(t, []string{
		"book flight", "image resize",
	}, r.falseFinds, "found something when nothing is right")
}

func TestSearchPartialWords(t *testing.T) {
	cfg := &servercfg.Config{Servers: map[string]servercfg.ServerConfig{"s": {Command: "s-mcp"}}}
	search := func(query string, tools ...*mcp.Tool) []string {
		cat := NewCatalog()
		cat.Servers["s"] = BuildServerEntry("s", cfg.Servers["s"], tools, time.Unix(0, 0).UTC(), nil)
		var names []string
		for _, m := range Search(cat, cfg, "", SearchRequest{Query: query}).Matches {
			names = append(names, m.Name)
		}
		return names
	}
	tool := func(name, desc string) *mcp.Tool { return qualityTool(name, desc, "") }

	t.Run("three letters start a longer word, two do not", func(t *testing.T) {
		repo := tool("search_repositories", "Find them.")
		assert.Equal(t, []string{"search_repositories"}, search("rep", repo))
		assert.Empty(t, search("re", repo))
		assert.Empty(t, search("pos", repo), "the middle of a word does not match")
	})

	t.Run("simple plurals and singulars", func(t *testing.T) {
		for query, word := range map[string]string{
			"releases": "release", "branches": "branch", "queries": "query",
			"query": "queries", "replies": "reply", "logs": "log",
		} {
			assert.Equal(t, []string{"get_" + word}, search(query, tool("get_"+word, "")), query)
		}
		for query, word := range map[string]string{"pr": "prs", "prs": "pr", "id": "ids", "vms": "vm"} {
			assert.Equal(t, []string{"get_" + word}, search(query, tool("get_"+word, "")), query)
		}
		assert.Empty(t, search("is", tool("get_i", "")), "a singular needs two letters")
	})

	t.Run("for one word, a whole word anywhere ranks above a part of a word in the name", func(t *testing.T) {
		assert.Equal(t, []string{"zzz", "repository_repositories"},
			search("repo", tool("repository_repositories", "Repositories."), tool("zzz", "Clone a repo.")))
	})

	t.Run("a part found in fewer tools counts for more", func(t *testing.T) {
		assert.Equal(t, []string{"get_zebra", "get_replica", "get_reply", "get_report"},
			search("rep zeb", tool("get_report", ""), tool("get_reply", ""), tool("get_replica", ""),
				tool("get_zebra", "")))
	})

	t.Run("a common verb does not bury the tool named in part", func(t *testing.T) {
		got := search("list repos", tool("list_things", "List."), tool("list_others", "List."),
			tool("list_more", "List."), tool("search_repositories", ""))
		require.Len(t, got, 4)
		assert.Equal(t, "search_repositories", got[0])
	})

	t.Run("a word counts once, by its best reading", func(t *testing.T) {
		// Were the parts added to the whole word, the second tool would lead.
		assert.Equal(t, []string{"get_page", "get_page_tree"},
			search("page", tool("get_page", ""), qualityTool("get_page_tree", "", "pages")))
	})

	t.Run("only the first words of a long query are used", func(t *testing.T) {
		words := make([]string, maxQueryTerms)
		for i := range words {
			words[i] = "w" + strconv.Itoa(i)
		}
		last := tool("zebra", "")
		assert.Empty(t, search(strings.Join(words, " ")+" zebra", last))
		assert.Equal(t, []string{"zebra"}, search(strings.Join(words[1:], " ")+" zebra", last))
	})

	t.Run("an exact name keeps its place when none of its words is a query word", func(t *testing.T) {
		assert.Equal(t, []string{"getUserID", "other"},
			search("getuserid", tool("other", "Like getuserid."), tool("getUserID", "")))
	})

	t.Run("a tool with every query word, some in part, ranks above one with fewer", func(t *testing.T) {
		assert.Equal(t, []string{"list_repositories", "list_list"},
			search("list repo", tool("list_list", "List."), tool("list_repositories", "")))
	})
}

func TestSearchSummarySkipsHeadings(t *testing.T) {
	tests := map[string]string{
		"# find\n\nFind things.":                  "Find things.",
		"\n## A\r\n\r\n### B\r\nBody\n#\nmore.":   "Body more.",
		"## Usage":                                "## Usage",
		"#general is the default.\n#42 too.\nOk.": "#general is the default. #42 too. Ok.",
		"####### seven marks":                     "####### seven marks",
		"  \n ":                                   "",
	}
	for desc, want := range tests {
		assert.Equal(t, want, summarizeDescription(desc), "%q", desc)
	}
}

func TestSearchHint(t *testing.T) {
	cat, cfg := buildQualityCatalog()
	hint := func(req SearchRequest) string { return Search(cat, cfg, "", req).Hint }

	assert.Contains(t, hint(SearchRequest{Query: "zzzz"}), "No tool matched")
	assert.Contains(t, hint(SearchRequest{Server: "absent"}), "No tools here")
	assert.Equal(t, "More tools matched; set server or raise limit (max 50).", hint(SearchRequest{Query: "list"}))
	assert.Equal(t, "More tools matched; set server or raise limit (max 50).",
		hint(SearchRequest{Query: "list", Server: "*"}))
	assert.Equal(t, "More tools matched; raise limit (max 50).", hint(SearchRequest{Server: "chat"}))
	assert.Equal(t, "More tools matched; set server.", hint(SearchRequest{Limit: 50}))
	assert.Empty(t, hint(SearchRequest{Query: "merge"}), "everything that matched is shown")
	assert.Empty(t, hint(SearchRequest{Server: "*"}))
	assert.Empty(t, hint(SearchRequest{IDs: []string{"chat__send_message"}}))
	assert.Equal(t, "More tools matched; use more specific words.",
		searchHint("list", true, maxSearchLimit, maxSearchLimit+1, maxSearchLimit))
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
