package hub_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func TestHiddenToolsAreNeitherFoundNorCalled(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		calls.tool("delete_repo"), calls.tool("get_file"), calls.tool("search_code"),
	}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport()}
	seen := &records{}
	asked := 0
	h := newHub(t, hub.Options{Observe: seen.observe, Policy: func(context.Context, hub.PolicyCall) hub.Verdict {
		asked++
		return hub.Verdict{Action: hub.Ask}
	}}, server)
	ctx := context.Background()
	found := func() []string {
		res, err := h.Search(ctx, hub.SearchRequest{})
		require.NoError(t, err)
		var ids []string
		for _, m := range res.Matches {
			ids = append(ids, m.Tool.ID)
		}
		assert.Equal(t, len(ids), res.Tools)
		return ids
	}
	require.Len(t, found(), 3)

	// A person agrees, and the tool is hidden before the call comes back.
	_, err := h.Call(ctx, hub.CallRequest{ID: "fake__delete_repo"})
	var ask *hub.ApprovalError
	require.ErrorAs(t, err, &ask)

	hidden := server
	hidden.HideTools = []string{"delete_*"}
	require.NoError(t, h.SetServers([]hub.Server{hidden}))
	assert.Equal(t, []string{"fake__get_file", "fake__search_code"}, found())
	status := h.Status()[0]
	assert.Equal(t, 2, status.Tools)
	assert.Equal(t, 1, status.Hidden)

	for _, call := range []hub.CallRequest{
		{ID: "fake__delete_repo"}, {ID: "fake__delete_repo", Approval: ask.State},
	} {
		_, err = h.Call(ctx, call)
		require.ErrorIs(t, err, hub.ErrHiddenTool)
		require.ErrorIs(t, err, hub.ErrUnknownTool)
		require.ErrorContains(t, err, `hidden by the server's filter (hide_tools = "delete_*")`)
	}
	_, err = h.Tool(ctx, "fake__delete_repo")
	require.ErrorIs(t, err, hub.ErrHiddenTool)
	assert.Equal(t, 1, asked, "the policy is not asked about a hidden tool")
	assert.Empty(t, calls.calls())
	assert.Equal(t, 3, seen.count())

	// Another spelling is another name, which the server does not have.
	_, err = h.Call(ctx, hub.CallRequest{ID: "fake__DELETE_REPO"})
	require.ErrorIs(t, err, hub.ErrUnknownTool)
	require.NotErrorIs(t, err, hub.ErrHiddenTool)

	only := server
	only.OnlyTools = []string{"get_*", "delete_repo"}
	only.HideTools = []string{"delete_repo"}
	require.NoError(t, h.SetServers([]hub.Server{only}))
	only.OnlyTools[0] = "*" // the hub keeps its own copy
	assert.Equal(t, []string{"fake__get_file"}, found())
	_, err = h.Tool(ctx, "fake__search_code")
	require.ErrorIs(t, err, hub.ErrHiddenTool)

	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Len(t, found(), 3)
}

func TestToolFiltersAreChecked(t *testing.T) {
	h := newHub(t, hub.Options{})
	for _, s := range []hub.Server{
		{OnlyTools: []string{}}, {OnlyTools: []string{""}}, {HideTools: []string{" x"}},
	} {
		s.Name, s.URL = "fake", "https://example.com/mcp"
		require.ErrorIs(t, h.SetServers([]hub.Server{s}), hub.ErrInvalidServer)
	}
}

func TestHiddenToolsDoNotUseUpTheToolLimit(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		calls.tool("a1"), calls.tool("a2"), calls.tool("b1"), calls.tool("b2"), calls.tool("b3"),
	}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport(), HideTools: []string{"a*"}}
	h := newHub(t, hub.Options{Limits: hub.Limits{Tools: 2}}, server)

	got := listOne(t, h, "fake")
	assert.Equal(t, []string{"fake__b1", "fake__b2"}, toolIDs(got.Tools))
	assert.Equal(t, 2, got.Status.Tools)
	assert.Equal(t, 2, got.Status.Hidden)
	assert.Equal(t, 1, got.Status.OverLimit, "b3; a hidden tool is not over the limit")

	// Shown again without a new read, and the limit holds.
	requests := len(fake.Requests())
	server.HideTools = nil
	require.NoError(t, h.SetServers([]hub.Server{server}))
	got = listOne(t, h, "fake")
	assert.Equal(t, []string{"fake__a1", "fake__a2"}, toolIDs(got.Tools))
	assert.Zero(t, got.Status.Hidden)
	_, err := h.Search(context.Background(), hub.SearchRequest{})
	require.NoError(t, err)
	assert.Len(t, fake.Requests(), requests)
}

func TestACallOfAHiddenToolAsksTheServerNothing(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("get"), calls.tool("delete")}})
	h := newHub(t, hub.Options{Limits: hub.Limits{Fresh: time.Nanosecond}},
		hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport(), HideTools: []string{"delete", "gone"}})
	ctx := context.Background()
	for _, listed := range []bool{false, true} {
		if listed {
			listOne(t, h, "fake")
		}
		before := len(fake.Requests())
		// One the server has and one it does not.
		for _, id := range []string{"fake__delete", "fake__gone"} {
			_, err := h.Call(ctx, hub.CallRequest{ID: id})
			require.ErrorIs(t, err, hub.ErrHiddenTool)
			_, err = h.Tool(ctx, id)
			require.ErrorIs(t, err, hub.ErrHiddenTool)
		}
		assert.Len(t, fake.Requests(), before)
	}
}

func TestAMisspeltPatternIsReported(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("delete_repo")}})
	h := newHub(t, hub.Options{}, hub.Server{
		Name: "fake", URL: fake.URL(), Transport: fake.Transport(),
		OnlyTools: []string{"delete_*", "gte_*"}, HideTools: []string{"delete_repos"},
	})
	assert.Empty(t, h.Status()[0].Unmatched, "nothing is known before a list is read")
	got := listOne(t, h, "fake")
	want := []string{`only_tools: "gte_*"`, `hide_tools: "delete_repos"`}
	assert.Equal(t, want, got.Status.Unmatched)
	assert.Equal(t, want, h.Status()[0].Unmatched)
}
