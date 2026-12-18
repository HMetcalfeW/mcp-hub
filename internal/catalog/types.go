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
)

const (
	// CurrentVersion is the schema version stored in catalog.json.
	CurrentVersion = 1

	// StatusIndexed indicates a server's catalog snapshot matches its static configuration without errors.
	StatusIndexed = "indexed"
	// StatusUnindexed indicates a server has no matching catalog snapshot for its current static configuration.
	StatusUnindexed = "unindexed"
	// StatusError indicates the most recent sync for a server failed with a non-auth error.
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

// ServerEntry persists the cold-synced catalog snapshot for one configured server.
type ServerEntry struct {
	Name             string      `json:"name"`
	StaticConfigHash string      `json:"static_config_hash"`
	SyncedAt         time.Time   `json:"synced_at"`
	AuthRequired     bool        `json:"auth_required,omitempty"`
	LastError        string      `json:"last_error,omitempty"`
	Tools            []ToolEntry `json:"tools,omitempty"`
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
	Server             string              `json:"server"`
	Status             string              `json:"status"` // "ok", "error", or "auth_required"
	ToolCount          int                 `json:"tool_count"`
	Tiers              TierCounts          `json:"tiers"`
	Added              int                 `json:"added,omitempty"`
	Removed            int                 `json:"removed,omitempty"`
	Drift              []DriftEntry        `json:"drift,omitempty"`
	CandidateOverrides []CandidateOverride `json:"candidate_overrides,omitempty"`
	Error              string              `json:"error,omitempty"`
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
		out.Servers[name] = cloneServerEntry(entry)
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
	if t.Meta != nil {
		cp.Meta = mcp.Meta(cloneMap(t.Meta))
	}
	if len(t.Icons) > 0 {
		cp.Icons = make([]mcp.Icon, len(t.Icons))
		for i, icon := range t.Icons {
			icon.Sizes = slices.Clone(icon.Sizes)
			cp.Icons[i] = icon
		}
	}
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
