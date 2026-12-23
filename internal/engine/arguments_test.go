package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

func TestArgumentError(t *testing.T) {
	const props = `"type":"object","properties":{"repo":{"type":"object"},"owner":{}},"required":["repo"]`
	const refused = `unknown arguments for "srv__change": "repo_name"; accepted: "owner", "repo"; ` +
		`required and missing: "repo"; the call was not sent`
	cases := map[string]struct {
		schema, args, want string
	}{
		"additional absent": {schema: `{` + props + `}`, want: refused},
		"additional false":  {schema: `{` + props + `,"additionalProperties":false}`, want: refused},
		"unevaluated false": {schema: `{` + props + `,"unevaluatedProperties":false}`, want: refused},
		"additional true":   {schema: `{` + props + `,"additionalProperties":true}`},
		"additional schema": {schema: `{` + props + `,"additionalProperties":{"type":"string"}}`},
		"additional empty":  {schema: `{` + props + `,"additionalProperties":{}}`},
		"additional null":   {schema: `{` + props + `,"additionalProperties":null}`},
		"unevaluated true":  {schema: `{` + props + `,"unevaluatedProperties":true}`},
		"pattern":           {schema: `{` + props + `,"additionalProperties":false,"patternProperties":{"^x":{}}}`},
		"ref":               {schema: `{` + props + `,"$ref":"#/$defs/a"}`},
		"dynamic ref":       {schema: `{` + props + `,"$dynamicRef":"#a"}`},
		"recursive ref":     {schema: `{` + props + `,"$recursiveRef":"#"}`},
		"allOf":             {schema: `{` + props + `,"allOf":[]}`},
		"anyOf":             {schema: `{` + props + `,"anyOf":[]}`},
		"oneOf":             {schema: `{` + props + `,"oneOf":[]}`},
		"if":                {schema: `{` + props + `,"if":{}}`},
		"dependentSchemas":  {schema: `{` + props + `,"dependentSchemas":{}}`},
		"dependencies":      {schema: `{` + props + `,"dependencies":{}}`},
		"no properties":     {schema: `{"type":"object","additionalProperties":false}`},
		"null properties":   {schema: `{"properties":null}`},
		"empty properties":  {schema: `{"properties":{}}`},
		"closed null":       {schema: `{"properties":null,"additionalProperties":false,"required":["a"]}`},
		"closed and empty": {
			schema: `{"properties":{},"additionalProperties":false}`,
			want:   `unknown arguments for "srv__change": "repo_name"; accepted: none; the call was not sent`,
		},
		"properties not a map": {schema: `{"properties":[]}`},
		"not an object":        {schema: `true`},
		"no schema":            {schema: `null`},
		"required not a list": {
			schema: `{"properties":{"repo":{}},"required":"repo"}`,
			want:   `unknown arguments for "srv__change": "repo_name"; accepted: "repo"; the call was not sent`,
		},
		"required but unlisted": {schema: `{"properties":{"a":{}},"required":["repo_name"]}`},
		"known names":           {schema: `{` + props + `}`, args: `{"repo":{"anything":1},"owner":"o"}`},
		"arguments not a map":   {schema: `{` + props + `}`, args: `[1]`},
		"no arguments":          {schema: `{` + props + `}`, args: `{}`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			args := tc.args
			if args == "" {
				args = `{"repo_name":"secret-value"}`
			}
			def := &mcp.Tool{InputSchema: json.RawMessage(tc.schema)}
			assert.Equal(t, tc.want, argumentError(toolID, def, json.RawMessage(args)))
		})
	}

	typed := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{"repo": {}}}
	args := json.RawMessage(`{"x":1}`)
	typed.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
	assert.NotEmpty(t, argumentError(toolID, &mcp.Tool{InputSchema: typed}, args), "a typed false schema")
	typed.AdditionalProperties = &jsonschema.Schema{}
	assert.Empty(t, argumentError(toolID, &mcp.Tool{InputSchema: typed}, args), "a typed true schema")
}

func TestArgumentErrorIsBounded(t *testing.T) {
	props, given := map[string]any{}, map[string]any{}
	for i := range maxNames + 5 {
		props[fmt.Sprintf("a%03d", i)] = map[string]any{}
		given[fmt.Sprintf("u%03d", i)] = i
	}
	given["\n"+strings.Repeat("x", 500)] = 1
	raw, err := json.Marshal(given)
	require.NoError(t, err)
	msg := argumentError(toolID, &mcp.Tool{InputSchema: map[string]any{"properties": props}}, raw)
	assert.Contains(t, msg, `"a099" and 5 more`)
	assert.Contains(t, msg, `"u098" and 6 more`)
	assert.Contains(t, msg, `"\n`+strings.Repeat("x", maxNameRunes-1)+`"`)
	assert.NotContains(t, msg, "\n")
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

// listing makes the server answer tools/list with *def, or fail it, whatever it
// serves otherwise.
func (h *host) listing(def **mcp.Tool, fail *error) (lists *int) {
	lists = new(int)
	h.server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" {
				*lists++
				if fail != nil && *fail != nil {
					return nil, *fail
				}
				if def != nil && *def != nil {
					return &mcp.ListToolsResult{Tools: []*mcp.Tool{*def}}, nil
				}
			}
			return next(ctx, method, req)
		}
	})
	return lists
}

func requireSent(t *testing.T, h *host, r Request) {
	t.Helper()
	reply, err := Run(t.Context(), h, r)
	require.NoError(t, err)
	assert.True(t, reply.FromServer)
	assert.EqualValues(t, 1, h.calls.Load())
}

func withArgs(args string) Request {
	r := request()
	r.Args = json.RawMessage(args)
	r.Confirm = approve
	return r
}

func TestUnknownArgumentIsRefusedBeforeAnyoneIsAsked(t *testing.T) {
	h := newHost(t)
	h.decide = action(guard.ActionAsk)
	lists := h.listing(nil, nil)
	r := withArgs(`{"m":"secret-value"}`)
	r.Confirm = func(Prepared) (Confirmation, error) {
		t.Error("asked to confirm")
		return Confirmation{}, nil
	}
	_, err := Run(t.Context(), h, r)
	requireRefused(t, err, BadArgs)
	assert.Equal(t, `unknown arguments for "srv__change": "m"; accepted: "n"; the call was not sent`, err.Error())
	assert.Zero(t, h.calls.Load())
	assert.Zero(t, h.drifts)
	assert.Equal(t, 2, *lists, "the connection's own list, then one more")

	// A definition found by listing is not read a second time.
	h = newHost(t)
	h.known = nil
	lists = h.listing(nil, nil)
	_, err = Run(t.Context(), h, withArgs(`{"m":1}`))
	requireRefused(t, err, BadArgs)
	assert.Equal(t, 2, *lists, "the connection's own list, then the one that found the tool")
	assert.Equal(t, 1, h.connects)
}

func TestArgumentTheServerGainedIsSent(t *testing.T) {
	h := newHost(t)
	h.server.RemoveTools("change")
	h.serve(closed("n", "m"))
	r := withArgs(`{"m":1}`)
	var seen Prepared
	r.Confirm = func(p Prepared) (Confirmation, error) { seen = p; return Confirmation{}, nil }
	requireSent(t, h, r)
	assert.Equal(t, 1, h.drifts)
	assert.Equal(t, 1, h.connects)
	assert.Equal(t, 1, h.rechecks)
	assert.NotEmpty(t, seen.Hash)
}

func TestRereadListDecidesAgain(t *testing.T) {
	h := newHost(t)
	h.server.RemoveTools("change")
	h.serve(closed("n", "m"))
	seen := 0
	h.decide = func(tier, as guard.Tier) guard.Decision {
		if seen++; seen > 1 {
			return action(guard.ActionDeny)(tier, as)
		}
		return action(guard.ActionAllow)(tier, as)
	}
	unasked := withArgs(`{"m":1}`)
	unasked.Confirm = func(Prepared) (Confirmation, error) {
		t.Error("asked to confirm")
		return Confirmation{}, nil
	}
	_, err := Run(t.Context(), h, unasked)
	requireRefused(t, err, Denied)
	assert.Zero(t, h.calls.Load())

	h = newHost(t)
	h.server.RemoveTools("change")
	_, err = Run(t.Context(), h, unasked)
	requireRefused(t, err, NotFound)
}

func TestUnreadableListLetsTheCallThrough(t *testing.T) {
	h := newHost(t)
	var fail error
	h.listing(nil, &fail)
	_, err := h.Connect(t.Context(), request().Tool)
	require.NoError(t, err)
	fail = errors.New("no list")
	requireSent(t, h, withArgs(`{"m":1}`))

	h = newHost(t)
	h.connect = errors.New("unreachable")
	_, err = Run(t.Context(), h, withArgs(`{"m":1}`))
	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, StageConnect, failure.Stage)
}

func TestArgumentTheServerDroppedIsNotSent(t *testing.T) {
	h := newHost(t)
	h.known = closed("n", "m")
	_, err := Run(t.Context(), h, withArgs(`{"m":1}`))
	requireRefused(t, err, Changed) // an approved call on a changed definition, as before

	r := withArgs(`{"m":1}`)
	r.Confirm = nil
	_, err = Run(t.Context(), h, r)
	requireRefused(t, err, BadArgs)
	assert.Zero(t, h.calls.Load())
}

func TestOlderListOnTheConnectionAsksForARetry(t *testing.T) {
	h := newHost(t)
	var listed *mcp.Tool
	h.listing(&listed, nil)
	_, err := h.Connect(t.Context(), request().Tool)
	require.NoError(t, err)
	listed = closed("n", "m")
	h.known = listed
	r := withArgs(`{"m":1}`)
	r.Confirm = nil
	_, err = Run(t.Context(), h, r)
	requireRefused(t, err, Changed)
	requireSent(t, h, r)
}
