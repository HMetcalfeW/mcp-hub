package hub_test

import (
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func named(name, description string) hubtest.Tool {
	return hubtest.Tool{Definition: &mcp.Tool{Name: name, Description: description}}
}

func ids(r hub.SearchResult) []string {
	var out []string
	for _, m := range r.Matches {
		out = append(out, m.Tool.ID)
	}
	return out
}

func TestSearch(t *testing.T) {
	one := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		named("create_issue", "Open a new issue"), named("list_users", "All users"),
	}})
	two := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("close_issue", "Close one")}})
	h := newHub(t, hub.Options{},
		hub.Server{Name: "one", URL: one.URL(), Transport: one.Transport()},
		hub.Server{Name: "two", URL: two.URL(), Transport: two.Transport(), Tags: []string{"tickets"}})
	search := func(q hub.SearchRequest) hub.SearchResult {
		t.Helper()
		r, err := h.Search(t.Context(), q)
		require.NoError(t, err)
		return r
	}

	all := search(hub.SearchRequest{})
	assert.Equal(t, []string{"one__create_issue", "one__list_users", "two__close_issue"}, ids(all))
	assert.Equal(t, 3, all.Tools)
	assert.Equal(t, 3, all.Matched)
	assert.Empty(t, all.Unavailable)

	found := search(hub.SearchRequest{Query: "issue", Limit: 1})
	assert.Equal(t, 2, found.Matched)
	require.Len(t, found.Matches, 1)
	assert.Positive(t, found.Matches[0].Score)
	assert.Equal(t, "Open a new issue", search(hub.SearchRequest{Query: "create_issue"}).Matches[0].Tool.Definition.Description)
	assert.Equal(t, []string{"two__close_issue"}, ids(search(hub.SearchRequest{Query: "tickets"})))
	assert.Equal(t, []string{"two__close_issue"}, ids(search(hub.SearchRequest{Servers: []string{"two", "none"}})))
	assert.Len(t, search(hub.SearchRequest{Limit: -1}).Matches, 3)
}

func TestSearchGivesTwentyByDefault(t *testing.T) {
	var tools []hubtest.Tool
	for i := range 25 {
		tools = append(tools, named("tool_"+string(rune('a'+i)), ""))
	}
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: tools})
	h := newHub(t, hub.Options{}, fake(server))
	r, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	assert.Len(t, r.Matches, 20)
	assert.Equal(t, 25, r.Matched)
}

func TestListLimits(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		named("a", ""), named("b", strings.Repeat("long ", 100)), named("c", ""), named("d", ""), named("e", ""),
	}})
	set := fake(server)
	set.Limits = hub.Limits{Tools: 3}
	h := newHub(t, hub.Options{Limits: hub.Limits{Tools: 1, DefinitionBytes: 200}}, set)
	r, err := h.Search(t.Context(), hub.SearchRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{"fake__a", "fake__c", "fake__d"}, ids(r), "three that fit the size limit")
	status := h.Status()[0]
	assert.Equal(t, 3, status.Tools)
	assert.Equal(t, 1, status.OverLimit)
	assert.Equal(t, "1 tools left out: over Limits.Tools; 1 tools left out: definition over the size limit", status.Reason)
	_, err = h.Tool(t.Context(), "fake__b")
	require.ErrorIs(t, err, hub.ErrUnknownTool)
}

func TestAnswersOverTheLimitAreRefused(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", strings.Repeat("x", 4096))}})
	h := newHub(t, hub.Options{Limits: hub.Limits{ResponseBytes: 2048}}, fake(server))
	_, err := h.Tool(t.Context(), "fake__a")
	require.ErrorIs(t, err, hub.ErrTooLarge)
}

func TestChangedListIsSeen(t *testing.T) {
	server := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{named("a", "")}})
	h := newHub(t, hub.Options{Limits: hub.Limits{Fresh: time.Nanosecond}}, fake(server))
	_, err := h.Tool(t.Context(), "fake__a")
	require.NoError(t, err)

	server.SetTools(named("a", "other"))
	got, err := h.Tool(t.Context(), "fake__a")
	require.NoError(t, err)
	assert.Equal(t, "other", got.Definition.Description)

	server.SetTools(named("b", ""))
	_, err = h.Tool(t.Context(), "fake__a")
	require.ErrorIs(t, err, hub.ErrUnknownTool)
}
