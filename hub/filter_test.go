package hub_test

import (
	"context"
	"testing"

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
