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
	// ListedAs gives the listed name of each of Names that differs from one only
	// in letter case, "_" or "-". A server may take it, or drop it.
	ListedAs map[string]string
	Note     string // a bounded sentence for a person or a model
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
	seen, spelled := map[string]bool{}, map[string]string{}
	listed = slices.DeleteFunc(listed, func(name string) bool {
		dup := seen[name]
		seen[name] = true
		if _, ok := spelled[fold(name)]; !ok {
			spelled[fold(name)] = name
		}
		return dup
	})

	u := Unlisted{}
	for name := range given {
		if !seen[name] {
			u.Names = append(u.Names, name)
		}
	}
	if len(u.Names) == 0 {
		return Unlisted{}
	}
	slices.Sort(u.Names)
	// Near-misses lead, so that the limit drops the others first.
	var sent, others []string
	for _, name := range u.Names {
		near, ok := spelled[fold(name)]
		if !ok {
			others = append(others, quote(name, maxNameBytes))
			continue
		}
		if u.ListedAs == nil {
			u.ListedAs = map[string]string{}
		}
		u.ListedAs[name] = near
		sent = append(sent, quote(name, maxNameBytes)+" (listed as "+quote(near, maxNameBytes)+")")
	}
	sent = append(sent, others...)
	for i, name := range listed {
		listed[i] = quote(name, maxNameBytes)
	}
	u.Note = fmt.Sprintf(
		"mcp-hub: %s does not list these arguments: %s. It lists: %s. The server may ignore them.",
		quote(id, maxToolBytes), list(sent, maxUnlistedNames, maxUnlistedBytes),
		list(listed, maxListedNames, maxListedBytes),
	)
	return u
}

// madeNote follows a note about a call that the server has answered: a name it
// took after all must not read as a reason to send the change again.
const madeNote = " The call was made: check the result before calling again."

// fold drops what servers commonly forgive in a name: case, "_" and "-".
func fold(name string) string {
	return strings.ToLower(strings.NewReplacer("_", "", "-", "").Replace(name))
}

// list joins quoted names up to a limit.
func list(names []string, maxNames, maxBytes int) string {
	if len(names) == 0 {
		return "none"
	}
	var b strings.Builder
	for i, q := range names {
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
