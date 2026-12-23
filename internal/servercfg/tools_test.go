package servercfg

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToolFilterHidden(t *testing.T) {
	cases := map[string]struct {
		filter ToolFilter
		name   string
		by     string
	}{
		"no settings":                   {name: "delete_repo"},
		"exact hide":                    {filter: ToolFilter{Hide: []string{"delete_repo"}}, name: "delete_repo", by: `hide_tools = "delete_repo"`},
		"exact hide of another":         {filter: ToolFilter{Hide: []string{"delete_repo"}}, name: "delete_repository"},
		"pattern":                       {filter: ToolFilter{Hide: []string{"delete_*"}}, name: "delete_repo", by: `hide_tools = "delete_*"`},
		"pattern is anchored":           {filter: ToolFilter{Hide: []string{"delete_*"}}, name: "undelete_repo"},
		"inner stars":                   {filter: ToolFilter{Hide: []string{"a*b*c"}}, name: "axxbyyc", by: `hide_tools = "a*b*c"`},
		"inner stars out of order":      {filter: ToolFilter{Hide: []string{"a*b*c*d"}}, name: "acbd"},
		"ends may not overlap":          {filter: ToolFilter{Hide: []string{"ab*ba"}}, name: "aba"},
		"star alone":                    {filter: ToolFilter{Hide: []string{"*"}}, name: "x", by: `hide_tools = "*"`},
		"star crosses slashes":          {filter: ToolFilter{Hide: []string{"repo*"}}, name: "repo/delete", by: `hide_tools = "repo*"`},
		"letter case counts for hide":   {filter: ToolFilter{Hide: []string{"delete_*"}}, name: "Delete_Repo"},
		"only, listed":                  {filter: ToolFilter{Only: []string{"search_*", "get_file"}}, name: "get_file"},
		"only, not listed":              {filter: ToolFilter{Only: []string{"search_*", "get_file"}}, name: "delete_repo", by: "only_tools"},
		"only keeps case":               {filter: ToolFilter{Only: []string{"get_file"}}, name: "GET_FILE", by: "only_tools"},
		"hide wins":                     {filter: ToolFilter{Only: []string{"get_*"}, Hide: []string{"get_secret"}}, name: "get_secret", by: `hide_tools = "get_secret"`},
		"an empty only allows nothing":  {filter: ToolFilter{Only: []string{}}, name: "x", by: "only_tools"},
		"an empty hide hides nothing":   {filter: ToolFilter{Hide: []string{}}, name: "x"},
		"a question mark is itself":     {filter: ToolFilter{Hide: []string{"a?"}}, name: "ab"},
		"brackets are themselves":       {filter: ToolFilter{Hide: []string{"a[b]"}}, name: "a[b]", by: `hide_tools = "a[b]"`},
		"a dot is not any character":    {filter: ToolFilter{Hide: []string{"a.c"}}, name: "abc"},
		"a plus is not a regexp symbol": {filter: ToolFilter{Hide: []string{"a+"}}, name: "aa"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.by, tc.filter.Hidden(tc.name))
		})
	}
}

func TestToolFilterUnmatched(t *testing.T) {
	f := ToolFilter{Only: []string{"get_*", "nope"}, Hide: []string{"delete_*", "gone_*"}}
	assert.Equal(t, []string{"nope", "gone_*"}, f.Unmatched([]string{"get_file", "delete_repo"}))
	assert.Equal(t, []string{"x"}, ToolFilter{Only: []string{"x"}, Hide: []string{"x"}}.Unmatched(nil))
	assert.Empty(t, ToolFilter{}.Unmatched(nil))
}

func TestToolSettingsAreChecked(t *testing.T) {
	server := func(f ToolFilter) error {
		return ValidateServer("srv", ServerConfig{Command: "x", OnlyTools: f.Only, HideTools: f.Hide})
	}
	require.NoError(t, server(ToolFilter{Only: []string{"a", "b_*"}, Hide: []string{"*"}}))
	require.ErrorContains(t, server(ToolFilter{Only: []string{}}), "only_tools is empty")
	for _, bad := range []string{"", " a", "a ", "a\n"} {
		require.ErrorContains(t, server(ToolFilter{Hide: []string{bad}}), "hide_tools pattern")
		require.ErrorContains(t, server(ToolFilter{Only: []string{bad}}), "only_tools pattern")
	}
	require.NoError(t, ValidateDaemon(DaemonConfig{Advertise: AdvertiseCounts}))
	require.NoError(t, ValidateDaemon(DaemonConfig{Advertise: AdvertiseNames}))
	require.ErrorContains(t, ValidateDaemon(DaemonConfig{Advertise: "all"}), "daemon.advertise")
}

func TestCloneKeepsToolSettingsApart(t *testing.T) {
	orig := ServerConfig{Command: "x", OnlyTools: []string{"a"}, HideTools: []string{"b"}}
	out := orig.Normalized()
	out.OnlyTools[0], out.HideTools[0] = "z", "z"
	assert.Equal(t, []string{"a"}, orig.OnlyTools)
	assert.Equal(t, []string{"b"}, orig.HideTools)
	assert.Equal(t, []string{}, ServerConfig{OnlyTools: []string{}}.Normalized().OnlyTools)
}
