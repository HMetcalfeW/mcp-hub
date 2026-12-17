package guard

import (
	"encoding/json"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoerceArgs(t *testing.T) {
	t.Parallel()

	mapSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"obj":       map[string]any{"type": "object"},
			"arr":       map[string]any{"type": "array"},
			"nullObj":   map[string]any{"type": []any{"object", "null"}},
			"nullArr":   map[string]any{"type": []string{"array", "null"}},
			"objOrArr":  map[string]any{"type": []any{"object", "array"}},
			"anyOfObj":  map[string]any{"anyOf": []any{map[string]any{"type": "object"}, map[string]any{"type": "null"}}},
			"oneOfArr":  map[string]any{"oneOf": []any{map[string]any{"type": "array"}, map[string]any{"type": "null"}}},
			"str":       map[string]any{"type": "string"},
			"strOrObj":  map[string]any{"type": []any{"string", "object"}},
			"strOrArr":  map[string]any{"type": []string{"string", "array"}},
			"anyOfStr":  map[string]any{"anyOf": []any{map[string]any{"type": "string"}, map[string]any{"type": "object"}}},
			"anyOfOpen": map[string]any{"anyOf": []any{map[string]any{"type": "object"}, map[string]any{}}},
			"untyped":   map[string]any{},
			"badType":   map[string]any{"type": []any{123}},
			"emptyType": map[string]any{"type": ""},
		},
	}

	tests := []struct {
		name      string
		rawArgs   json.RawMessage
		schema    any
		wantJSON  string
		unchanged bool
	}{
		{
			name:     "coerces stringified object",
			rawArgs:  json.RawMessage(`{"obj":"{\"a\":1,\"b\":true}"}`),
			schema:   mapSchema,
			wantJSON: `{"obj":{"a":1,"b":true}}`,
		},
		{
			name:     "coerces stringified object with surrounding whitespace",
			rawArgs:  json.RawMessage(`{"obj":"  {\"k\":\"v\"}  "}`),
			schema:   mapSchema,
			wantJSON: `{"obj":{"k":"v"}}`,
		},
		{
			name:     "coerces stringified array",
			rawArgs:  json.RawMessage(`{"arr":"[1,2,3]"}`),
			schema:   mapSchema,
			wantJSON: `{"arr":[1,2,3]}`,
		},
		{
			name:     "coerces nullable object union",
			rawArgs:  json.RawMessage(`{"nullObj":"{\"nested\":{\"x\":1}}"}`),
			schema:   mapSchema,
			wantJSON: `{"nullObj":{"nested":{"x":1}}}`,
		},
		{
			name:     "coerces nullable array union from string slice",
			rawArgs:  json.RawMessage(`{"nullArr":"[\"a\",\"b\"]"}`),
			schema:   mapSchema,
			wantJSON: `{"nullArr":["a","b"]}`,
		},
		{
			name:     "coerces object-or-array union for both containers",
			rawArgs:  json.RawMessage(`{"objOrArr":"[10,20]"}`),
			schema:   mapSchema,
			wantJSON: `{"objOrArr":[10,20]}`,
		},
		{
			name:     "coerces anyOf nullable object",
			rawArgs:  json.RawMessage(`{"anyOfObj":"{\"ok\":true}"}`),
			schema:   mapSchema,
			wantJSON: `{"anyOfObj":{"ok":true}}`,
		},
		{
			name:     "coerces oneOf nullable array",
			rawArgs:  json.RawMessage(`{"oneOfArr":"[true,false]"}`),
			schema:   mapSchema,
			wantJSON: `{"oneOfArr":[true,false]}`,
		},
		{
			name:      "never coerces string property containing JSON object",
			rawArgs:   json.RawMessage(`{"str":"{\"a\":1}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces string property containing JSON array",
			rawArgs:   json.RawMessage(`{"str":"[1,2,3]"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces union containing string and object",
			rawArgs:   json.RawMessage(`{"strOrObj":"{\"a\":1}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces union containing string and array",
			rawArgs:   json.RawMessage(`{"strOrArr":"[1,2]"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces anyOf containing string",
			rawArgs:   json.RawMessage(`{"anyOfStr":"{\"a\":1}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces anyOf with untyped branch",
			rawArgs:   json.RawMessage(`{"anyOfOpen":"{\"a\":1}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "never coerces untyped or unknown property",
			rawArgs:   json.RawMessage(`{"untyped":"{\"a\":1}","unknown":"{\"b\":2}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "does not coerce array string into object property",
			rawArgs:   json.RawMessage(`{"obj":"[1,2]"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "does not coerce object string into array property",
			rawArgs:   json.RawMessage(`{"arr":"{\"a\":1}"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "does not coerce malformed JSON string",
			rawArgs:   json.RawMessage(`{"obj":"{bad json","arr":"[1,2"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "does not coerce empty or primitive string",
			rawArgs:   json.RawMessage(`{"obj":"   ","arr":"123"}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "already-structured args take unchanged fast path",
			rawArgs:   json.RawMessage(`{"obj":  {"a": 1}, "arr": [1, 2]}`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "empty raw args untouched",
			rawArgs:   nil,
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "null raw args untouched",
			rawArgs:   json.RawMessage(`null`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "non-object raw args untouched",
			rawArgs:   json.RawMessage(`[1,2,3]`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "invalid raw args untouched",
			rawArgs:   json.RawMessage(`{invalid`),
			schema:    mapSchema,
			unchanged: true,
		},
		{
			name:      "nil schema untouched",
			rawArgs:   json.RawMessage(`{"obj":"{\"a\":1}"}`),
			schema:    nil,
			unchanged: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := CoerceArgs(tc.rawArgs, tc.schema)
			require.NoError(t, err)
			if tc.unchanged {
				assert.Equal(t, tc.rawArgs, got)
				return
			}
			assert.JSONEq(t, tc.wantJSON, string(got))
		})
	}
}

func TestCoerceArgsSchemaRepresentations(t *testing.T) {
	t.Parallel()

	jsSchema := &jsonschema.Schema{
		Type: "object",
		Properties: map[string]*jsonschema.Schema{
			"cfg":      {Type: "object"},
			"items":    {Types: []string{"array", "null"}},
			"anyObj":   {AnyOf: []*jsonschema.Schema{{Type: "object"}, {Type: "null"}}},
			"oneArr":   {OneOf: []*jsonschema.Schema{{Type: "array"}, {Type: "null"}}},
			"strUnion": {Types: []string{"string", "object"}},
			"anyStr":   {AnyOf: []*jsonschema.Schema{{Type: "string"}, {Type: "object"}}},
			"anyEmpty": {AnyOf: []*jsonschema.Schema{{Type: "object"}, {}}},
			"anyNil":   {AnyOf: []*jsonschema.Schema{{Type: "object"}, nil}},
			"nilProp":  nil,
		},
	}

	rawInput := json.RawMessage(`{"cfg":"{\"k\":1}","items":"[1,2]","anyObj":"{\"a\":true}","oneArr":"[\"x\"]","strUnion":"{\"keep\":1}","anyStr":"{\"keep\":2}","anyEmpty":"{\"keep\":3}","anyNil":"{\"keep\":4}"}`)
	wantJSON := `{"cfg":{"k":1},"items":[1,2],"anyObj":{"a":true},"oneArr":["x"],"strUnion":"{\"keep\":1}","anyStr":"{\"keep\":2}","anyEmpty":"{\"keep\":3}","anyNil":"{\"keep\":4}"}`

	t.Run("pointer jsonschema.Schema", func(t *testing.T) {
		t.Parallel()
		got, err := CoerceArgs(rawInput, jsSchema)
		require.NoError(t, err)
		assert.JSONEq(t, wantJSON, string(got))
	})

	t.Run("value jsonschema.Schema", func(t *testing.T) {
		t.Parallel()
		got, err := CoerceArgs(rawInput, *jsSchema)
		require.NoError(t, err)
		assert.JSONEq(t, wantJSON, string(got))
	})

	t.Run("typed nil jsonschema.Schema", func(t *testing.T) {
		t.Parallel()
		var nilSchema *jsonschema.Schema
		got, err := CoerceArgs(rawInput, nilSchema)
		require.NoError(t, err)
		assert.Equal(t, rawInput, got)
	})

	t.Run("json.RawMessage schema", func(t *testing.T) {
		t.Parallel()
		rawSchema := json.RawMessage(`{"type":"object","properties":{"obj":{"type":"object"}}}`)
		got, err := CoerceArgs(json.RawMessage(`{"obj":"{\"x\":1}"}`), rawSchema)
		require.NoError(t, err)
		assert.JSONEq(t, `{"obj":{"x":1}}`, string(got))
	})

	t.Run("byte slice schema", func(t *testing.T) {
		t.Parallel()
		rawSchema := []byte(`{"type":"object","properties":{"arr":{"type":"array"}}}`)
		got, err := CoerceArgs(json.RawMessage(`{"arr":"[1,2]"}`), rawSchema)
		require.NoError(t, err)
		assert.JSONEq(t, `{"arr":[1,2]}`, string(got))
	})

	t.Run("invalid byte slice schema leaves args untouched", func(t *testing.T) {
		t.Parallel()
		in := json.RawMessage(`{"obj":"{\"x\":1}"}`)
		got, err := CoerceArgs(in, []byte(`{not json`))
		require.NoError(t, err)
		assert.Equal(t, in, got)
	})

	t.Run("custom JSON-marshalable struct schema", func(t *testing.T) {
		t.Parallel()
		type customSchema struct {
			Properties map[string]map[string]string `json:"properties"`
		}
		schema := customSchema{Properties: map[string]map[string]string{"obj": {"type": "object"}}}
		got, err := CoerceArgs(json.RawMessage(`{"obj":"{\"ok\":true}"}`), schema)
		require.NoError(t, err)
		assert.JSONEq(t, `{"obj":{"ok":true}}`, string(got))
	})

	t.Run("unmarshalable schema type fails safely without modifying args", func(t *testing.T) {
		t.Parallel()
		in := json.RawMessage(`{"obj":"{\"x\":1}"}`)
		got, err := CoerceArgs(in, make(chan int))
		require.NoError(t, err)
		assert.Equal(t, in, got)
	})
}
