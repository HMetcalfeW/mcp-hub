package hub_test

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/hubtest"
)

func listOne(t *testing.T, h *hub.Hub, name string) hub.ServerTools {
	t.Helper()
	res, err := h.List(context.Background(), hub.ListRequest{Servers: []string{name}, Wait: 5 * time.Second})
	require.NoError(t, err)
	require.Len(t, res.Servers, 1)
	return res.Servers[0]
}

func toolIDs(tools []hub.Tool) []string {
	out := []string{}
	for _, t := range tools {
		out = append(out, t.ID)
	}
	return out
}

// reread has the hub read the list again, as a call of an unknown name does.
func reread(t *testing.T, h *hub.Hub) {
	t.Helper()
	_, err := h.Tool(context.Background(), "fake__no_such_tool")
	require.ErrorIs(t, err, hub.ErrUnknownTool)
}

func TestListHasEveryVisibleToolAndAGeneration(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{
		calls.tool("search"), calls.tool("delete"), calls.tool("get"),
	}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport(), HideTools: []string{"delete"}}
	h := newHub(t, hub.Options{}, server)

	first := listOne(t, h, "fake")
	assert.Equal(t, []string{"fake__get", "fake__search"}, toolIDs(first.Tools))
	assert.Equal(t, "get", first.Tools[0].Definition.Name)
	assert.NotNil(t, first.Tools[0].Definition.InputSchema)
	assert.Equal(t, hub.StateReady, first.Status.State)
	assert.Equal(t, 1, first.Status.Hidden)
	assert.NotZero(t, first.Generation)

	// Nothing moved: the same number and the same copies.
	reread(t, h)
	again := listOne(t, h, "fake")
	assert.Equal(t, first.Generation, again.Generation)
	assert.Same(t, first.Tools[0].Definition, again.Tools[0].Definition)
	again.Tools[0] = hub.Tool{}
	assert.Equal(t, "fake__get", listOne(t, h, "fake").Tools[0].ID)

	// A hidden tool that changes moves nothing.
	changed := calls.tool("delete")
	changed.Definition.Description = "other"
	fake.SetTools(calls.tool("search"), changed, calls.tool("get"))
	reread(t, h)
	assert.Equal(t, first.Generation, listOne(t, h, "fake").Generation)

	// A visible definition that changes does.
	changed = calls.tool("get")
	changed.Definition.Description = "other"
	fake.SetTools(calls.tool("search"), changed)
	reread(t, h)
	moved := listOne(t, h, "fake")
	assert.Greater(t, moved.Generation, first.Generation)
	assert.Equal(t, "other", moved.Tools[0].Definition.Description)

	// So does a filter.
	server.HideTools = []string{"search"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	filtered := listOne(t, h, "fake")
	assert.Equal(t, []string{"fake__get"}, toolIDs(filtered.Tools))
	assert.Greater(t, filtered.Generation, moved.Generation)

	server.HideTools = []string{"*"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	empty := listOne(t, h, "fake")
	assert.Equal(t, []hub.Tool{}, empty.Tools, "listed, and nothing to see")

	// A server set anew never repeats a number.
	server.HideTools, server.Limits.Call = nil, time.Minute
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Greater(t, listOne(t, h, "fake").Generation, empty.Generation)
}

func TestListSaysWhyAServerHasNoTools(t *testing.T) {
	refusing := hubtest.NewServer(t, hubtest.ServerOptions{Authorize: func(string) bool { return false }})
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("get")}})
	down := &switchable{next: fake.Transport()}
	h := newHub(t, hub.Options{Limits: hub.Limits{Fresh: time.Nanosecond}},
		hub.Server{Name: "fake", URL: fake.URL(), Transport: down},
		hub.Server{Name: "locked", URL: refusing.URL(), Transport: refusing.Transport()})

	locked := listOne(t, h, "locked")
	assert.Nil(t, locked.Tools)
	assert.Zero(t, locked.Generation)
	assert.Equal(t, hub.StateSignInRequired, locked.Status.State)

	held := listOne(t, h, "fake")
	require.Len(t, held.Tools, 1)
	down.off.Store(true)
	nextTick()
	after := listOne(t, h, "fake")
	assert.Equal(t, hub.StateUnavailable, after.Status.State)
	assert.Equal(t, []string{"fake__get"}, toolIDs(after.Tools))
	assert.Equal(t, held.Generation, after.Generation)
	assert.False(t, after.Status.Listed.IsZero())

	all, err := h.List(context.Background(), hub.ListRequest{Wait: -1})
	require.NoError(t, err)
	assert.Len(t, all.Servers, 2)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = h.List(ctx, hub.ListRequest{})
	require.ErrorIs(t, err, context.Canceled)
}

var _ http.RoundTripper = (*switchable)(nil)

func TestChangedFollowsTheGeneration(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("get"), calls.tool("delete")}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport()}
	heard := make(chan string, 16)
	release := make(chan struct{})
	var h *hub.Hub
	var block atomic.Bool
	h = newHub(t, hub.Options{Changed: func(name string) {
		h.Status() // no lock is held
		heard <- name
		if block.Load() {
			<-release
		}
		panic("the program's own")
	}}, server)
	hears := func() {
		t.Helper()
		select {
		case name := <-heard:
			assert.Equal(t, "fake", name)
		case <-time.After(5 * time.Second):
			t.Fatal("Changed was not called")
		}
	}
	silent := func() {
		t.Helper()
		select {
		case <-heard:
			t.Fatal("Changed was called and nothing changed")
		case <-time.After(100 * time.Millisecond):
		}
	}

	silent() // nothing is read yet
	first := listOne(t, h, "fake")
	hears()
	reread(t, h)
	require.NoError(t, h.SetServers([]hub.Server{server}))
	silent()

	server.HideTools = []string{"nothing_*"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	silent()
	assert.Equal(t, first.Generation, listOne(t, h, "fake").Generation)

	server.HideTools = []string{"delete"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	hears()

	block.Store(true)
	fake.SetTools(calls.tool("get"), calls.tool("add"))
	reread(t, h) // a callback that does not return holds up no call
	hears()

	// Close waits for the callback, and says when it does not return.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- h.Close(ctx) }()
	select {
	case err := <-closed:
		t.Fatal("Close returned while Changed ran", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-closed)
	require.ErrorIs(t, h.SetServers([]hub.Server{server}), hub.ErrClosed)
	silent()
}

func TestTierBelongsToTheGeneration(t *testing.T) {
	calls := &spy{}
	get := calls.tool("get")
	get.Definition.Annotations = &mcp.ToolAnnotations{ReadOnlyHint: true} // not believed at first
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{get}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport()}
	var heard atomic.Int32
	h := newHub(t, hub.Options{Changed: func(string) { heard.Add(1) }}, server)

	before := listOne(t, h, "fake")
	require.Len(t, before.Tools, 1)
	require.Eventually(t, func() bool { return heard.Load() == 1 }, 5*time.Second, time.Millisecond)

	server.Accepted = map[string]string{"get": before.Tools[0].Hash}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	after := listOne(t, h, "fake")
	assert.NotEqual(t, before.Tools[0].Tier, after.Tools[0].Tier)
	assert.Greater(t, after.Generation, before.Generation)
	require.Eventually(t, func() bool { return heard.Load() == 2 }, 5*time.Second, time.Millisecond)

	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Equal(t, after.Generation, listOne(t, h, "fake").Generation)

	// The source alone: the annotation, once believed, says what the person did.
	server.TrustAnnotations = true
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Equal(t, after.Generation, listOne(t, h, "fake").Generation)
	server.Accepted = nil
	require.NoError(t, h.SetServers([]hub.Server{server}))
	believed := listOne(t, h, "fake")
	assert.Equal(t, after.Tools[0].Tier, believed.Tools[0].Tier)
	assert.NotEqual(t, after.Tools[0].TierSource, believed.Tools[0].TierSource)
	assert.Greater(t, believed.Generation, after.Generation)
	require.Eventually(t, func() bool { return heard.Load() == 3 }, 5*time.Second, time.Millisecond)
}

func TestChangedFollowsTheServersNoticeWithoutAList(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("get")}})
	var heard atomic.Int32
	h := newHub(t, hub.Options{Changed: func(string) { heard.Add(1) }},
		hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport()})
	require.Len(t, listOne(t, h, "fake").Tools, 1)
	require.Eventually(t, func() bool { return heard.Load() == 1 }, 5*time.Second, time.Millisecond)

	for n, names := range [][]string{{"get", "add"}, {"add"}} {
		var tools []hubtest.Tool
		for _, name := range names {
			tools = append(tools, calls.tool(name))
		}
		fake.SetTools(tools...)
		require.Eventually(t, func() bool { return heard.Load() >= int32(n+2) }, 5*time.Second, time.Millisecond,
			"the program asked for nothing")
		require.Eventually(t, func() bool { return h.Status()[0].Tools == len(names) }, 5*time.Second, time.Millisecond)
	}
}

// The same settings again leave the list as it is; these must not count as the same.
func TestNewTagsAndFiltersApplyToTheListHeld(t *testing.T) {
	calls := &spy{}
	fake := hubtest.NewServer(t, hubtest.ServerOptions{Tools: []hubtest.Tool{calls.tool("get"), calls.tool("add")}})
	server := hub.Server{Name: "fake", URL: fake.URL(), Transport: fake.Transport()}
	h := newHub(t, hub.Options{}, server)
	tagged := func() int {
		t.Helper()
		res, err := h.Search(t.Context(), hub.SearchRequest{Query: "zebra"})
		require.NoError(t, err)
		return res.Matched
	}
	require.Len(t, listOne(t, h, "fake").Tools, 2)
	require.Zero(t, tagged())

	server.Tags = []string{"zebra"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Equal(t, 2, tagged())

	server.OnlyTools = []string{"get"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Len(t, listOne(t, h, "fake").Tools, 1)

	// Changed in place, one at a time: the hub compares with a copy of its own.
	server.Tags[0] = "yak"
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.Zero(t, tagged())

	server.OnlyTools, server.HideTools = nil, []string{"add"}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	require.Len(t, listOne(t, h, "fake").Tools, 1)
	server.HideTools[0] = "none"
	require.NoError(t, h.SetServers([]hub.Server{server}))
	require.Len(t, listOne(t, h, "fake").Tools, 2)

	server.Accepted = map[string]string{"get": listOne(t, h, "fake").Tools[1].Hash}
	require.NoError(t, h.SetServers([]hub.Server{server}))
	require.Equal(t, hub.TierRead, listOne(t, h, "fake").Tools[1].Tier)
	server.Accepted["get"] = "another hash"
	require.NoError(t, h.SetServers([]hub.Server{server}))
	assert.NotEqual(t, hub.TierRead, listOne(t, h, "fake").Tools[1].Tier)
}
