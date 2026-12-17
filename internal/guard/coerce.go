package guard

import (
	"bytes"
	"encoding/json"

	"github.com/google/jsonschema-go/jsonschema"
)

type coerceTarget struct {
	allowObject bool
	allowArray  bool
}

// CoerceArgs selectively unwraps stringified JSON object or array values for top-level
// argument keys whose input schema permits object/array and never permits string.
func CoerceArgs(rawArgs json.RawMessage, inputSchema any) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(rawArgs)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || inputSchema == nil {
		return rawArgs, nil
	}

	var args map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &args); err != nil || len(args) == 0 {
		return rawArgs, nil
	}

	targets := extractCoerceTargets(inputSchema)
	if len(targets) == 0 {
		return rawArgs, nil
	}

	changed := false
	for k, rawVal := range args {
		target, ok := targets[k]
		if !ok {
			continue
		}
		if coerced, ok := tryCoerceStringValue(rawVal, target); ok {
			args[k] = coerced
			changed = true
		}
	}
	if !changed {
		return rawArgs, nil
	}
	return json.Marshal(args)
}

func tryCoerceStringValue(rawVal json.RawMessage, target coerceTarget) (json.RawMessage, bool) {
	rawTrimmed := bytes.TrimSpace(rawVal)
	if len(rawTrimmed) == 0 || rawTrimmed[0] != '"' {
		return nil, false
	}

	var strVal string
	if err := json.Unmarshal(rawTrimmed, &strVal); err != nil {
		return nil, false
	}

	inner := bytes.TrimSpace([]byte(strVal))
	if len(inner) == 0 {
		return nil, false
	}

	switch inner[0] {
	case '{':
		if !target.allowObject || !json.Valid(inner) {
			return nil, false
		}
		return json.RawMessage(inner), true
	case '[':
		if !target.allowArray || !json.Valid(inner) {
			return nil, false
		}
		return json.RawMessage(inner), true
	default:
		return nil, false
	}
}

func extractCoerceTargets(inputSchema any) map[string]coerceTarget {
	switch s := inputSchema.(type) {
	case *jsonschema.Schema:
		if s == nil || len(s.Properties) == 0 {
			return nil
		}
		return targetsFromSchemaProps(s.Properties)
	case jsonschema.Schema:
		if len(s.Properties) == 0 {
			return nil
		}
		return targetsFromSchemaProps(s.Properties)
	case map[string]any:
		return targetsFromMapSchema(s)
	case json.RawMessage:
		return targetsFromRawSchema(s)
	case []byte:
		return targetsFromRawSchema(s)
	default:
		b, err := json.Marshal(inputSchema)
		if err != nil {
			return nil
		}
		return targetsFromRawSchema(b)
	}
}

func targetsFromRawSchema(raw []byte) map[string]coerceTarget {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return targetsFromMapSchema(m)
}

func targetsFromSchemaProps(props map[string]*jsonschema.Schema) map[string]coerceTarget {
	out := make(map[string]coerceTarget)
	for k, prop := range props {
		if prop == nil {
			continue
		}
		if t, ok := targetFromJSONSchema(prop); ok {
			out[k] = t
		}
	}
	return out
}

func targetFromJSONSchema(s *jsonschema.Schema) (coerceTarget, bool) {
	if s.Type != "" {
		return targetFromTypeList([]string{s.Type})
	}
	if len(s.Types) > 0 {
		return targetFromTypeList(s.Types)
	}
	if len(s.AnyOf) > 0 {
		return targetFromSchemaUnion(s.AnyOf)
	}
	if len(s.OneOf) > 0 {
		return targetFromSchemaUnion(s.OneOf)
	}
	return coerceTarget{}, false
}

func targetFromSchemaUnion(branches []*jsonschema.Schema) (coerceTarget, bool) {
	var combined coerceTarget
	for _, b := range branches {
		if b == nil {
			return coerceTarget{}, false
		}
		types := schemaTypes(b)
		if len(types) == 0 {
			// An untyped branch accepts strings, so never coerce.
			return coerceTarget{}, false
		}
		for _, typ := range types {
			if typ == "string" {
				return coerceTarget{}, false
			}
			if typ == "object" {
				combined.allowObject = true
			}
			if typ == "array" {
				combined.allowArray = true
			}
		}
	}
	return combined, combined.allowObject || combined.allowArray
}

func schemaTypes(s *jsonschema.Schema) []string {
	if s.Type != "" {
		return []string{s.Type}
	}
	return s.Types
}

func targetsFromMapSchema(m map[string]any) map[string]coerceTarget {
	rawProps, ok := m["properties"].(map[string]any)
	if !ok || len(rawProps) == 0 {
		return nil
	}
	out := make(map[string]coerceTarget)
	for k, v := range rawProps {
		propMap, ok := v.(map[string]any)
		if !ok {
			continue
		}
		if t, ok := targetFromMapProp(propMap); ok {
			out[k] = t
		}
	}
	return out
}

func targetFromMapProp(prop map[string]any) (coerceTarget, bool) {
	if rawType, ok := prop["type"]; ok {
		return targetFromTypeList(extractStringSlice(rawType))
	}
	if branches, ok := prop["anyOf"].([]any); ok && len(branches) > 0 {
		return targetFromMapUnion(branches)
	}
	if branches, ok := prop["oneOf"].([]any); ok && len(branches) > 0 {
		return targetFromMapUnion(branches)
	}
	return coerceTarget{}, false
}

func targetFromMapUnion(branches []any) (coerceTarget, bool) {
	var combined coerceTarget
	for _, rawBranch := range branches {
		branch, ok := rawBranch.(map[string]any)
		if !ok {
			return coerceTarget{}, false
		}
		types := extractStringSlice(branch["type"])
		if len(types) == 0 {
			return coerceTarget{}, false
		}
		for _, typ := range types {
			if typ == "string" {
				return coerceTarget{}, false
			}
			if typ == "object" {
				combined.allowObject = true
			}
			if typ == "array" {
				combined.allowArray = true
			}
		}
	}
	return combined, combined.allowObject || combined.allowArray
}

func targetFromTypeList(types []string) (coerceTarget, bool) {
	if len(types) == 0 {
		return coerceTarget{}, false
	}
	var t coerceTarget
	for _, typ := range types {
		if typ == "string" {
			return coerceTarget{}, false
		}
		if typ == "object" {
			t.allowObject = true
		}
		if typ == "array" {
			t.allowArray = true
		}
	}
	return t, t.allowObject || t.allowArray
}

func extractStringSlice(raw any) []string {
	switch v := raw.(type) {
	case string:
		if v == "" {
			return nil
		}
		return []string{v}
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil
			}
			out = append(out, s)
		}
		return out
	default:
		return nil
	}
}
