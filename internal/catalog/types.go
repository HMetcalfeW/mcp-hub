// Package catalog maintains the cold-synced tool catalog index, canonical
// configuration and tool-definition hashing, rug-pull drift detection,
// fail-safe tool tier classification, identifier-aware search, and compact
// manifest formatting.
package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	// CurrentVersion is the schema version stored in catalog.json.
	CurrentVersion = 1

	// StatusIndexed indicates a server's catalog snapshot matches its static configuration without errors.
	StatusIndexed = "indexed"
	// StatusUnindexed indicates a server has no matching catalog snapshot for its current static configuration.
	StatusUnindexed = "unindexed"
	// StatusError indicates a server could not be listed, for another reason than a
	// sign-in, and no lists of it read before are held.
	StatusError = "error"
	// StatusAuthRequired indicates the server requires authentication before tools can be indexed or invoked.
	StatusAuthRequired = "auth_required"
	// StatusUntrusted indicates a repo-local server whose .mcp-hub.toml has not been trusted.
	StatusUntrusted = "untrusted"

	// SyncStatusOK indicates cold sync succeeded for a server.
	SyncStatusOK = "ok"
	// SyncStatusError indicates cold sync failed with a non-auth error.
	SyncStatusError = "error"
	// SyncStatusAuthRequired indicates cold sync failed because authentication is required.
	SyncStatusAuthRequired = "auth_required"

	toolIDDelimiter = "__"
)

var (
	// ErrInvalidToolID reports a malformed or unresolvable tool identifier.
	ErrInvalidToolID = errors.New("invalid tool id")
	// ErrAmbiguousToolID reports a dotted tool identifier matching multiple configured servers.
	ErrAmbiguousToolID = errors.New("ambiguous tool id")
	// ErrServerNotFound reports a server filter that is not present in configuration.
	ErrServerNotFound = errors.New("server not found in config")
)

// ToolEntry persists a single introspected upstream tool and its canonical definition hash.
type ToolEntry struct {
	Name           string    `json:"name"`
	DefinitionHash string    `json:"definition_hash"`
	Tool           *mcp.Tool `json:"tool"`
}

// ServerCapabilitiesSummary persists a compact summary of the MCP capabilities
// advertised by an upstream server during cold sync.
type ServerCapabilitiesSummary struct {
	Tools              bool `json:"tools,omitempty"`
	Resources          bool `json:"resources,omitempty"`
	ResourcesSubscribe bool `json:"resources_subscribe,omitempty"`
	Prompts            bool `json:"prompts,omitempty"`
	Completions        bool `json:"completions,omitempty"`
	Logging            bool `json:"logging,omitempty"`
}

// ServerEntry persists the cold-synced catalog snapshot for one configured server.
type ServerEntry struct {
	Name              string                    `json:"name"`
	StaticConfigHash  string                    `json:"static_config_hash"`
	SyncedAt          time.Time                 `json:"synced_at"`
	AuthRequired      bool                      `json:"auth_required,omitempty"`
	LastError         string                    `json:"last_error,omitempty"`
	Capabilities      ServerCapabilitiesSummary `json:"capabilities,omitzero"`
	CapabilitiesKnown bool                      `json:"capabilities_known,omitempty"`
	Tools             []ToolEntry               `json:"tools,omitempty"`
	Resources         []*mcp.Resource           `json:"resources,omitempty"`
	ResourceTemplates []*mcp.ResourceTemplate   `json:"resource_templates,omitempty"`
	Prompts           []*mcp.Prompt             `json:"prompts,omitempty"`
	// ToolsStale is set when the server could not be listed since these lists were
	// read. They may be searched for, but are listed again before anything is decided.
	ToolsStale bool `json:"tools_stale,omitempty"`
}

// Catalog is the persisted root structure written to catalog.json.
type Catalog struct {
	Version int                    `json:"version"`
	Servers map[string]ServerEntry `json:"servers"`
}

// DriftEntry records a detected tool definition change or invalidated read-only override.
type DriftEntry struct {
	Server              string     `json:"server"`
	Tool                string     `json:"tool"`
	ToolID              string     `json:"tool_id"`
	Kind                string     `json:"kind"` // "modified", "override_invalidated"
	OldHash             string     `json:"old_hash,omitempty"`
	NewHash             string     `json:"new_hash"`
	OldTier             guard.Tier `json:"old_tier,omitempty"`
	NewTier             guard.Tier `json:"new_tier"`
	OverrideInvalidated bool       `json:"override_invalidated,omitempty"`
}

// CandidateOverride identifies a tool whose name suggests it may be read-only
// and eligible for a hash-pinned read_only_overrides entry.
type CandidateOverride struct {
	Server         string `json:"server"`
	Tool           string `json:"tool"`
	ToolID         string `json:"tool_id"`
	DefinitionHash string `json:"definition_hash"`
}

// TierCounts summarizes how many tools on a server fall into each safety tier.
type TierCounts struct {
	Read        int `json:"read"`
	Write       int `json:"write"`
	Destructive int `json:"destructive"`
}

// ServerSyncReport summarizes the outcome of cold-syncing a single upstream server.
type ServerSyncReport struct {
	Server                string              `json:"server"`
	Status                string              `json:"status"` // "ok", "error", or "auth_required"
	ToolCount             int                 `json:"tool_count"`
	ResourceCount         int                 `json:"resource_count,omitempty"`
	ResourceTemplateCount int                 `json:"resource_template_count,omitempty"`
	PromptCount           int                 `json:"prompt_count,omitempty"`
	Tiers                 TierCounts          `json:"tiers"`
	Added                 int                 `json:"added,omitempty"`
	Removed               int                 `json:"removed,omitempty"`
	Drift                 []DriftEntry        `json:"drift,omitempty"`
	CandidateOverrides    []CandidateOverride `json:"candidate_overrides,omitempty"`
	Error                 string              `json:"error,omitempty"`
	// Err is what Error words, unredacted, for a caller in the same process.
	Err error `json:"-"`
	// Lists are what was found, for a caller in the same process. Only an ok report has them.
	Lists *pool.Lists `json:"-"`
	// Unmatched are the only_tools and hide_tools patterns that match no tool.
	Unmatched []string `json:"unmatched_patterns,omitempty"`
}

// SyncReport aggregates per-server cold sync outcomes in deterministic server order.
type SyncReport struct {
	SyncedAt time.Time          `json:"synced_at"`
	Servers  []ServerSyncReport `json:"servers"`
	Failed   int                `json:"failed"`
}

// NewCatalog returns an initialized empty Catalog at CurrentVersion.
func NewCatalog() *Catalog {
	return &Catalog{
		Version: CurrentVersion,
		Servers: make(map[string]ServerEntry),
	}
}

// Clone returns a deep copy of the catalog so mutations do not alias stored tool metadata.
func (c *Catalog) Clone() *Catalog {
	if c == nil {
		return nil
	}
	out := &Catalog{
		Version: c.Version,
		Servers: make(map[string]ServerEntry, len(c.Servers)),
	}
	for name, entry := range c.Servers {
		out.Servers[name] = entry.Clone()
	}
	return out
}

// CanonicalToolID formats the unambiguous <server>__<tool> tool identifier.
func CanonicalToolID(serverName, toolName string) string {
	return serverName + toolIDDelimiter + toolName
}

// ResolveToolID parses either a canonical <server>__<tool> identifier or an
// unambiguous <server>.<tool> shorthand matched against knownServers.
func ResolveToolID(id string, knownServers []string) (server, tool, canonical string, err error) {
	if id == "" || strings.IndexFunc(id, unicode.IsSpace) >= 0 {
		return "", "", "", fmt.Errorf("%w: %q", ErrInvalidToolID, id)
	}
	if srv, tl, ok := strings.Cut(id, toolIDDelimiter); ok {
		if srv == "" || tl == "" {
			return "", "", "", fmt.Errorf("%w: %q must have non-empty server and tool", ErrInvalidToolID, id)
		}
		return srv, tl, CanonicalToolID(srv, tl), nil
	}
	if !strings.Contains(id, ".") {
		return "", "", "", fmt.Errorf("%w: %q must use <server>__<tool> or <server>.<tool>", ErrInvalidToolID, id)
	}

	return resolveDottedToolID(id, knownServers)
}

func resolveDottedToolID(id string, knownServers []string) (server, tool, canonical string, err error) {
	var matchedServer, matchedTool string
	var matches []string
	seen := make(map[string]struct{}, len(knownServers))

	for _, srv := range knownServers {
		if srv == "" {
			continue
		}
		if _, dup := seen[srv]; dup {
			continue
		}
		seen[srv] = struct{}{}

		prefix := srv + "."
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		tl := id[len(prefix):]
		if tl == "" {
			continue
		}
		matchedServer = srv
		matchedTool = tl
		matches = append(matches, srv)
	}

	if len(matches) > 1 {
		slices.Sort(matches)
		return "", "", "", fmt.Errorf("%w: %q matches servers %s (use canonical <server>__<tool>)",
			ErrAmbiguousToolID, id, strings.Join(matches, ", "))
	}
	if len(matches) == 0 {
		return "", "", "", fmt.Errorf("%w: %q does not match any known server (use canonical <server>__<tool>)",
			ErrInvalidToolID, id)
	}
	return matchedServer, matchedTool, CanonicalToolID(matchedServer, matchedTool), nil
}

// Clone returns a deep copy of the server entry so mutations do not alias stored metadata.
func (e ServerEntry) Clone() ServerEntry {
	return cloneServerEntry(e)
}

func cloneServerEntry(entry ServerEntry) ServerEntry {
	out := entry
	if entry.Tools != nil {
		out.Tools = make([]ToolEntry, len(entry.Tools))
		for i, te := range entry.Tools {
			out.Tools[i] = ToolEntry{
				Name:           te.Name,
				DefinitionHash: te.DefinitionHash,
				Tool:           cloneTool(te.Tool),
			}
		}
	}
	out.Resources = cloneResources(entry.Resources)
	out.ResourceTemplates = cloneResourceTemplates(entry.ResourceTemplates)
	out.Prompts = clonePrompts(entry.Prompts)
	return out
}

func cloneResources(resources []*mcp.Resource) []*mcp.Resource {
	if resources == nil {
		return nil
	}
	out := make([]*mcp.Resource, len(resources))
	for i, r := range resources {
		out[i] = CloneResource(r)
	}
	return out
}

// CloneResource returns a deep copy of r so mutations do not alias nested metadata.
func CloneResource(r *mcp.Resource) *mcp.Resource {
	if r == nil {
		return nil
	}
	cp := *r
	cp.Meta = cloneMeta(r.Meta)
	cp.Annotations = cloneContentAnnotations(r.Annotations)
	cp.Icons = cloneIcons(r.Icons)
	return &cp
}

func cloneResourceTemplates(templates []*mcp.ResourceTemplate) []*mcp.ResourceTemplate {
	if templates == nil {
		return nil
	}
	out := make([]*mcp.ResourceTemplate, len(templates))
	for i, rt := range templates {
		out[i] = CloneResourceTemplate(rt)
	}
	return out
}

// CloneResourceTemplate returns a deep copy of rt so mutations do not alias nested metadata.
func CloneResourceTemplate(rt *mcp.ResourceTemplate) *mcp.ResourceTemplate {
	if rt == nil {
		return nil
	}
	cp := *rt
	cp.Meta = cloneMeta(rt.Meta)
	cp.Annotations = cloneContentAnnotations(rt.Annotations)
	cp.Icons = cloneIcons(rt.Icons)
	return &cp
}

func clonePrompts(prompts []*mcp.Prompt) []*mcp.Prompt {
	if prompts == nil {
		return nil
	}
	out := make([]*mcp.Prompt, len(prompts))
	for i, p := range prompts {
		out[i] = ClonePrompt(p)
	}
	return out
}

// ClonePrompt returns a deep copy of p so mutations do not alias nested metadata.
func ClonePrompt(p *mcp.Prompt) *mcp.Prompt {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Meta = cloneMeta(p.Meta)
	cp.Arguments = clonePromptArguments(p.Arguments)
	cp.Icons = cloneIcons(p.Icons)
	return &cp
}

func clonePromptArguments(args []*mcp.PromptArgument) []*mcp.PromptArgument {
	if args == nil {
		return nil
	}
	out := make([]*mcp.PromptArgument, len(args))
	for i, arg := range args {
		if arg == nil {
			continue
		}
		cp := *arg
		out[i] = &cp
	}
	return out
}

func cloneTool(t *mcp.Tool) *mcp.Tool {
	if t == nil {
		return nil
	}
	cp := *t
	cp.Annotations = cloneAnnotations(t.Annotations)
	cp.InputSchema = cloneAny(t.InputSchema)
	cp.OutputSchema = cloneAny(t.OutputSchema)
	cp.Meta = cloneMeta(t.Meta)
	cp.Icons = cloneIcons(t.Icons)
	return &cp
}

func cloneMeta(m mcp.Meta) mcp.Meta {
	if m == nil {
		return nil
	}
	return mcp.Meta(cloneMap(m))
}

func cloneIcons(icons []mcp.Icon) []mcp.Icon {
	if icons == nil {
		return nil
	}
	out := make([]mcp.Icon, len(icons))
	for i, icon := range icons {
		icon.Sizes = slices.Clone(icon.Sizes)
		out[i] = icon
	}
	return out
}

func cloneContentAnnotations(a *mcp.Annotations) *mcp.Annotations {
	if a == nil {
		return nil
	}
	// Struct copy preserves unexported hasPriority so explicit priority=0 survives cloning.
	cp := *a
	cp.Audience = slices.Clone(a.Audience)
	return &cp
}

func cloneAnnotations(a *mcp.ToolAnnotations) *mcp.ToolAnnotations {
	if a == nil {
		return nil
	}
	cp := *a
	if a.DestructiveHint != nil {
		v := *a.DestructiveHint
		cp.DestructiveHint = &v
	}
	if a.OpenWorldHint != nil {
		v := *a.OpenWorldHint
		cp.OpenWorldHint = &v
	}
	return &cp
}

func cloneAny(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case *jsonschema.Schema:
		if val == nil {
			return nil
		}
		return val.CloneSchemas()
	case jsonschema.Schema:
		cp := val
		return *cp.CloneSchemas()
	case map[string]any:
		return cloneMap(val)
	case []any:
		out := make([]any, len(val))
		for i, elem := range val {
			out[i] = cloneAny(elem)
		}
		return out
	case []string:
		return slices.Clone(val)
	case json.RawMessage:
		return json.RawMessage(bytes.Clone(val))
	case []byte:
		return bytes.Clone(val)
	default:
		return val
	}
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAny(v)
	}
	return out
}
