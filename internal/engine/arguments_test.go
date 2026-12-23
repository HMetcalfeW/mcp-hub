package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

func schemaTool(schema string) *mcp.Tool { return &mcp.Tool{InputSchema: json.RawMessage(schema)} }

func TestUnlisted(t *testing.T) {
	const props = `"type":"object","properties":{"repo":{},"owner":{}},"required":["repo"]`
	const note = `mcp-hub: "srv__change" does not list these arguments: "repo_name". ` +
		`It lists: "repo", "owner". The server may ignore them.`
	cases := map[string]struct {
		schema, args, want string
	}{
		"additional absent":    {schema: `{` + props + `}`, want: note},
		"additional false":     {schema: `{` + props + `,"additionalProperties":false}`, want: note},
		"unevaluated false":    {schema: `{` + props + `,"unevaluatedProperties":false}`, want: note},
		"additional true":      {schema: `{` + props + `,"additionalProperties":true}`},
		"additional schema":    {schema: `{` + props + `,"additionalProperties":{"type":"string"}}`},
		"additional empty":     {schema: `{` + props + `,"additionalProperties":{}}`},
		"additional null":      {schema: `{` + props + `,"additionalProperties":null}`},
		"unevaluated true":     {schema: `{` + props + `,"unevaluatedProperties":true}`},
		"pattern":              {schema: `{` + props + `,"additionalProperties":false,"patternProperties":{"^x":{}}}`},
		"property names":       {schema: `{` + props + `,"propertyNames":{}}`},
		"ref":                  {schema: `{` + props + `,"$ref":"#/$defs/a"}`},
		"dynamic ref":          {schema: `{` + props + `,"$dynamicRef":"#a"}`},
		"recursive ref":        {schema: `{` + props + `,"$recursiveRef":"#"}`},
		"allOf":                {schema: `{` + props + `,"allOf":[]}`},
		"anyOf":                {schema: `{` + props + `,"anyOf":[]}`},
		"oneOf":                {schema: `{` + props + `,"oneOf":[]}`},
		"if":                   {schema: `{` + props + `,"if":{}}`},
		"dependentSchemas":     {schema: `{` + props + `,"dependentSchemas":{}}`},
		"dependencies":         {schema: `{` + props + `,"dependencies":{}}`},
		"no properties":        {schema: `{"type":"object","additionalProperties":false}`},
		"null properties":      {schema: `{"properties":null,"additionalProperties":false,"required":["a"]}`},
		"empty properties":     {schema: `{"properties":{}}`},
		"properties not a map": {schema: `{"properties":[]}`},
		"not an object":        {schema: `true`},
		"no schema":            {schema: `null`},
		"closed and empty": {
			schema: `{"properties":{},"additionalProperties":false}`,
			want: `mcp-hub: "srv__change" does not list these arguments: "repo_name". ` +
				`It lists: none. The server may ignore them.`,
		},
		"required not a list": {
			schema: `{"properties":{"repo":{}},"required":["z",1]}`,
			want: `mcp-hub: "srv__change" does not list these arguments: "repo_name". ` +
				`It lists: "repo". The server may ignore them.`,
		},
		"required names lead": {
			schema: `{"properties":{"a":{},"b":{},"c":{}},"required":["c","b"]}`,
			want: `mcp-hub: "srv__change" does not list these arguments: "repo_name". ` +
				`It lists: "b", "c", "a". The server may ignore them.`,
		},
		"required but unlisted": {schema: `{"properties":{"a":{}},"required":["repo_name"]}`},
		"listed names":          {schema: `{` + props + `}`, args: `{"repo":{"anything":1},"owner":"o"}`},
		"listed twice over":     {schema: `{"properties":{"dryRun":{},"dry_run":{}}}`, args: `{"dry_run":true,"dryRun":true}`},
		"arguments not a map":   {schema: `{` + props + `}`, args: `[1]`},
		"no arguments":          {schema: `{` + props + `}`, args: `{}`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			args := tc.args
			if args == "" {
				args = `{"repo_name":"secret-value"}`
			}
			got := unlisted(toolID, schemaTool(tc.schema), json.RawMessage(args))
			assert.Equal(t, tc.want, got.Note)
			assert.Equal(t, tc.want != "", len(got.Names) == 1, got.Names)
		})
	}

	assert.Empty(t, unlisted(toolID, nil, json.RawMessage(`{"x":1}`)).Note)
	typed := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{"repo": {}}}
	args := json.RawMessage(`{"x":1}`)
	typed.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
	assert.NotEmpty(t, unlisted(toolID, &mcp.Tool{InputSchema: typed}, args).Note, "a typed false schema")
	typed.AdditionalProperties = &jsonschema.Schema{}
	assert.Empty(t, unlisted(toolID, &mcp.Tool{InputSchema: typed}, args).Note, "a typed true schema")
}

func TestUnlistedNoteIsBounded(t *testing.T) {
	props, given := map[string]any{}, map[string]any{}
	for i := range 30 {
		props[fmt.Sprintf("a%02d", i)] = map[string]any{}
		given[fmt.Sprintf("u%02d", i)] = i
	}
	note := func(id string, props, given map[string]any) Unlisted {
		raw, err := json.Marshal(given)
		require.NoError(t, err)
		return unlisted(id, &mcp.Tool{InputSchema: map[string]any{"properties": props}}, raw)
	}
	got := note(toolID, props, given)
	assert.Len(t, got.Names, 30)
	assert.Contains(t, got.Note, `"a19" and 10 more`, "twenty accepted names at most")
	assert.Contains(t, got.Note, `"u09" and 20 more`)

	long := strings.Repeat("\n", 500)
	for i := range 30 {
		props[fmt.Sprintf("%02d%s", i, long)] = 1
		given[fmt.Sprintf("%02d%s", i, strings.Repeat("\U000e0001", 500))] = 1
	}
	got = note(long, props, given)
	assert.Less(t, len(got.Note), 800, len(got.Note))
	assert.NotContains(t, got.Note, "\n")
	assert.Contains(t, got.Note, `\n"… does not list`, "a cut name is marked")
	assert.Contains(t, got.Note, `"00\n`)
	assert.Contains(t, got.Note, `\n"…, "01`)

	near := map[string]any{}
	for i := range 30 {
		near[fmt.Sprintf("Name_%02d_%s", i, strings.Repeat("a", 100))] = 1
	}
	listed := map[string]any{}
	for name := range near {
		listed[strings.ToLower(name)] = 1
	}
	got = note(long, listed, near)
	assert.Contains(t, got.Note, " (listed as ", "one near miss always fits")
	assert.Less(t, len(got.Note), 800)

	exact := strings.Repeat("x", maxNameBytes-2)
	assert.Equal(t, `"`+exact+`"`, quote(exact, maxNameBytes))
	assert.Equal(t, `"`+exact+`"…`, quote(exact+"x", maxNameBytes))
}

func TestNearMissNamesTheListedOne(t *testing.T) {
	def := schemaTool(`{"properties":{"dryRun":{},"per-page":{},"Owner":{},"owner_":{}},"required":["Owner"]}`)
	got := unlisted(toolID, def, json.RawMessage(`{"dry_run":true,"PerPage":1,"owner":"o","x":1}`))
	assert.Equal(t, []string{"PerPage", "dry_run", "owner", "x"}, got.Names)
	assert.Equal(t, map[string]string{"PerPage": "per-page", "dry_run": "dryRun", "owner": "Owner"}, got.ListedAs,
		"a required name wins over another that folds the same")
	assert.Contains(t, got.Note, `"dry_run" (listed as "dryRun")`)
	assert.Contains(t, got.Note, `"x".`)
}

func TestNearMissIsNotCut(t *testing.T) {
	args := `{"dry_run":true,"a1":1,"a2":1,"a3":1,"a4":1,"a5":1,"a6":1,"a7":1,"a8":1,"a9":1,"b1":1}`
	got := unlisted(toolID, schemaTool(`{"properties":{"dryRun":{}}}`), json.RawMessage(args))
	assert.Contains(t, got.Note, `: "dry_run" (listed as "dryRun"), "a1"`)
	assert.Contains(t, got.Note, ` and 1 more`)
	assert.Equal(t, "a1", got.Names[0], "the names stay sorted")
}

// takes is a tool that lists these arguments and, whatever its schema says, is
// called with whatever arrives.
func takes(h *host, names ...string) *[]string {
	def := definition("object", false)
	props := map[string]any{}
	for _, name := range names {
		props[name] = map[string]any{}
	}
	def.InputSchema = map[string]any{"type": "object", "properties": props}
	h.known = def
	got := new([]string)
	h.server.AddTool(def, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		*got = append(*got, string(req.Params.Arguments))
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	})
	return got
}

// The habits of servers that accept what they do not declare, and a model's
// invented name.
func TestCallIsSentAsItIs(t *testing.T) {
	cases := map[string]struct {
		listed []string
		args   string
		names  []string
	}{
		"alias":         {listed: []string{"query"}, args: `{"q":"x"}`, names: []string{"q"}},
		"letter case":   {listed: []string{"owner"}, args: `{"Owner":"x"}`, names: []string{"Owner"}},
		"per_page":      {listed: []string{"perPage"}, args: `{"per_page":5}`, names: []string{"per_page"}},
		"extra comment": {listed: []string{"title"}, args: `{"title":"t","comment":"why"}`, names: []string{"comment"}},
		"listed":        {listed: []string{"title"}, args: `{"title":"t"}`},
		"invented":      {listed: []string{"repo"}, args: `{"repo_name":"r"}`, names: []string{"repo_name"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHost(t)
			h.decide = action(guard.ActionAsk)
			got := takes(h, tc.listed...)
			r := request()
			r.Args = json.RawMessage(tc.args)
			var seen Unlisted
			r.Confirm = func(p Prepared) (Confirmation, error) {
				seen = p.Unlisted
				return Confirmation{Approved: true}, nil
			}
			reply, err := Run(t.Context(), h, r)
			require.NoError(t, err)
			require.Len(t, *got, 1)
			assert.JSONEq(t, tc.args, (*got)[0])
			assert.Equal(t, tc.names, seen.Names, "seen before approving")
			assert.Equal(t, tc.names, reply.Unlisted.Names)
			if tc.names == nil {
				assert.Empty(t, reply.Unlisted.Note)
			} else {
				assert.NotContains(t, seen.Note, "was made", "not yet")
				assert.Equal(t, seen.Note+" The call was made: check the result before calling again.", reply.Unlisted.Note)
			}
			require.Len(t, h.seen, 1)
			assert.Equal(t, seen, h.seen[0].Unlisted, "the policy sees them too")
			assert.Equal(t, []mcp.Content{&mcp.TextContent{Text: "done"}}, reply.Result.Content)
			assert.False(t, reply.Result.IsError)
		})
	}
}

// The names are those of the definition the call is sent under.
func TestUnlistedFollowsAChangedDefinition(t *testing.T) {
	h := newHost(t)
	h.known = closed("n", "m")
	r := request()
	r.Args = json.RawMessage(`{"m":1}`)
	reply, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.Equal(t, []string{"m"}, reply.Unlisted.Names)
	require.Len(t, h.seen, 2)
	assert.Empty(t, h.seen[0].Unlisted.Names)
	assert.Equal(t, []string{"m"}, h.seen[1].Unlisted.Names)
}

func closed(names ...string) *mcp.Tool {
	def := definition("object", false)
	props := map[string]any{}
	for _, name := range names {
		props[name] = map[string]any{}
	}
	def.InputSchema = map[string]any{"type": "object", "properties": props}
	return def
}

func TestRejectedArgumentsCarryNoNote(t *testing.T) {
	h := newHost(t)
	r := request()
	r.Args = json.RawMessage(`{"m":1}`)
	r.Send = func(context.Context, *pool.Upstream, Allowed) (*mcp.CallToolResult, bool, error) {
		return nil, false, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad m"}
	}
	reply, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.Empty(t, reply.Unlisted.Names, "the correction already describes the tool")
}
