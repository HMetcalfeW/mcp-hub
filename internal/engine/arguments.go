package engine

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Unlisted is what a call named that the tool's input schema does not list. The
// call is not refused for it: many servers take names they do not declare. The
// zero value means there is nothing to say.
type Unlisted struct {
	Names []string // sorted, as the caller wrote them
	Note  string   // a bounded sentence for a person or a model
}

// The most a note says, in names and in bytes.
const (
	maxToolBytes     = 80
	maxNameBytes     = 48
	maxUnlistedNames = 10
	maxUnlistedBytes = 160
	maxListedNames   = 20
	maxListedBytes   = 320
)

// elsewhere are the keywords under which a schema can name arguments outside
// its own properties.
var elsewhere = []string{
	"patternProperties", "propertyNames", "$ref", "$dynamicRef", "$recursiveRef",
	"allOf", "anyOf", "oneOf", "if", "dependentSchemas", "dependencies",
}

// unlisted compares the top-level names of args with def's schema, and says
// nothing whenever the schema leaves room for doubt. An absent
// additionalProperties counts as closed, although JSON Schema reads it as open:
// a server that ignores a name answers with its defaults.
func unlisted(id string, def *mcp.Tool, args json.RawMessage) Unlisted {
	if def == nil {
		return Unlisted{}
	}
	raw, err := json.Marshal(def.InputSchema)
	var schema, props, given map[string]json.RawMessage
	if err != nil || json.Unmarshal(raw, &schema) != nil ||
		json.Unmarshal(schema["properties"], &props) != nil || props == nil ||
		json.Unmarshal(args, &given) != nil {
		return Unlisted{}
	}
	for _, key := range elsewhere {
		if _, ok := schema[key]; ok {
			return Unlisted{}
		}
	}
	for _, key := range []string{"additionalProperties", "unevaluatedProperties"} {
		if v, ok := schema[key]; ok && string(v) != "false" {
			return Unlisted{}
		}
	}
	// An empty properties with nothing said about others is often a placeholder.
	if _, closed := schema["additionalProperties"]; !closed && len(props) == 0 {
		return Unlisted{}
	}

	var required []string
	if json.Unmarshal(schema["required"], &required) != nil {
		required = nil
	}
	slices.Sort(required)
	listed := slices.Compact(append(required, slices.Sorted(maps.Keys(props))...))
	// Required names lead, so that the limit drops optional ones first.
	seen, spelled := map[string]bool{}, map[string]bool{}
	listed = slices.DeleteFunc(listed, func(name string) bool {
		dup := seen[name]
		seen[name], spelled[fold(name)] = true, true
		return dup
	})

	var names []string
	for name := range given {
		if !spelled[fold(name)] {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return Unlisted{}
	}
	slices.Sort(names)
	return Unlisted{Names: names, Note: fmt.Sprintf(
		"mcp-hub: %s does not list these arguments: %s. It lists: %s. The server may ignore them.",
		quote(id, maxToolBytes), list(names, maxUnlistedNames, maxUnlistedBytes),
		list(listed, maxListedNames, maxListedBytes),
	)}
}

// fold drops what servers commonly forgive in a name: case, "_" and "-".
func fold(name string) string {
	return strings.ToLower(strings.NewReplacer("_", "", "-", "").Replace(name))
}

func list(names []string, maxNames, maxBytes int) string {
	if len(names) == 0 {
		return "none"
	}
	var b strings.Builder
	for i, name := range names {
		q := quote(name, maxNameBytes)
		if i == maxNames || b.Len()+len(q) > maxBytes {
			fmt.Fprintf(&b, " and %d more", len(names)-i)
			break
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(q)
	}
	return b.String()
}

// quote escapes s, and marks it with an ellipsis where it had to be cut.
func quote(s string, maxBytes int) string {
	end := 0
	for i := range s {
		if len(strconv.Quote(s[:i])) > maxBytes {
			return strconv.Quote(s[:end]) + "…"
		}
		end = i
	}
	if q := strconv.Quote(s); len(q) <= maxBytes {
		return q
	}
	return strconv.Quote(s[:end]) + "…"
}
