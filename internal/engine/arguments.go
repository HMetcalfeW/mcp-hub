package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// The error lists at most maxNames names of maxNameRunes each.
const (
	maxNames     = 100
	maxNameRunes = 64
)

// elsewhere are the keywords under which a schema can name arguments outside
// its own properties.
var elsewhere = []string{
	"patternProperties", "$ref", "$dynamicRef", "$recursiveRef",
	"allOf", "anyOf", "oneOf", "if", "dependentSchemas", "dependencies",
}

// argumentError says which arguments def does not have, or is empty when the
// call may go on. It goes on whenever the schema leaves room for doubt. An
// absent additionalProperties counts as closed, although JSON Schema reads it as
// open: a server that ignores an unknown name answers with its defaults. Only
// top-level names are compared.
func argumentError(id string, def *mcp.Tool, args json.RawMessage) string {
	raw, err := json.Marshal(def.InputSchema)
	var schema, props, given map[string]json.RawMessage
	if err != nil || json.Unmarshal(raw, &schema) != nil ||
		json.Unmarshal(schema["properties"], &props) != nil || props == nil ||
		json.Unmarshal(args, &given) != nil {
		return ""
	}
	for _, key := range elsewhere {
		if _, ok := schema[key]; ok {
			return ""
		}
	}
	for _, key := range []string{"additionalProperties", "unevaluatedProperties"} {
		if v, ok := schema[key]; ok && string(v) != "false" {
			return ""
		}
	}
	// An empty properties with nothing said about others is often a placeholder.
	if _, closed := schema["additionalProperties"]; !closed && len(props) == 0 {
		return ""
	}

	var required []string
	if json.Unmarshal(schema["required"], &required) != nil {
		required = nil
	}
	accepted := maps.Clone(props)
	var missing []string
	for _, name := range required {
		accepted[name] = nil
		if _, ok := given[name]; !ok {
			missing = append(missing, name)
		}
	}
	var unknown []string
	for name := range given {
		if _, ok := accepted[name]; !ok {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) == 0 {
		return ""
	}

	msg := fmt.Sprintf("unknown arguments for %q: %s; accepted: %s",
		id, names(unknown), names(slices.Collect(maps.Keys(accepted))))
	if len(missing) > 0 {
		msg += "; required and missing: " + names(missing)
	}
	return msg + "; the call was not sent"
}

func names(list []string) string {
	if len(list) == 0 {
		return "none"
	}
	slices.Sort(list)
	var b strings.Builder
	for i, name := range list[:min(len(list), maxNames)] {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%.*q", maxNameRunes, name)
	}
	if more := len(list) - maxNames; more > 0 {
		fmt.Fprintf(&b, " and %d more", more)
	}
	return b.String()
}

// reread reads the server's list again, because the server may have gained an
// argument since the last read. It is nil with no error when the list cannot be
// read, which leaves nothing to refuse on.
func (c *call) reread(ctx context.Context, u *pool.Upstream) (*mcp.Tool, error) {
	tools, err := u.RefreshTools(ctx)
	if err != nil {
		_ = c.host.ListFailed(ctx, c.Tool, err)
		return nil, nil
	}
	c.host.Listed(c.Tool, u, tools)
	def := find(tools, c.Tool.Name)
	if def == nil {
		return nil, refuse(NotFound, "tool %q is no longer advertised by server %q", c.Tool.Name, c.Tool.Server)
	}
	return def, nil
}

// checkArguments refuses a call that names arguments the tool does not have. A
// definition that was not just listed is read again first, and the call is
// prepared again on what the server lists now.
func (c *call) checkArguments(ctx context.Context, p Prepared) (Prepared, error) {
	msg := argumentError(c.Tool.ID, c.def, p.Args)
	if msg == "" {
		return p, nil
	}
	if c.conn == nil {
		u, err := c.host.Connect(ctx, c.Tool)
		if err != nil {
			return p, &Failure{Stage: StageConnect, Err: err}
		}
		live, err := c.reread(ctx, u)
		if err != nil || live == nil {
			return p, err
		}
		c.conn, c.def = u, live
		before := p.Hash
		if p, err = c.prepare(ctx); err != nil {
			return p, err
		}
		if p.Hash != before {
			c.host.Drifted(c.Tool, before, p.Hash)
		}
		if msg = argumentError(c.Tool.ID, c.def, p.Args); msg == "" {
			return p, nil
		}
	}
	return p, &Refusal{Kind: BadArgs, Reason: msg}
}

// checkDrifted is the same check for a definition that changed as the
// connection opened. A list that accepts the arguments after all differs from
// the one the policy just judged, so the call has to be made again.
func (c *call) checkDrifted(ctx context.Context, u *pool.Upstream, def *mcp.Tool, args json.RawMessage) error {
	if argumentError(c.Tool.ID, def, args) == "" {
		return nil
	}
	live, err := c.reread(ctx, u)
	if err != nil || live == nil {
		return err
	}
	if msg := argumentError(c.Tool.ID, live, args); msg != "" {
		return &Refusal{Kind: BadArgs, Reason: msg}
	}
	return refuse(Changed, "tool %q definition changed on upstream; inspect updated schema and retry", c.Tool.ID)
}
