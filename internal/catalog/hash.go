package catalog

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	driftKindModified            = "modified"
	driftKindOverrideInvalidated = "override_invalidated"

	maxSignatureParams = 8
	maxUnionTypes      = 3
)

var readOnlyVerbTokens = map[string]struct{}{
	"get":      {},
	"list":     {},
	"search":   {},
	"describe": {},
	"read":     {},
	"fetch":    {},
	"show":     {},
}

var destructiveVerbTokens = map[string]struct{}{
	"delete":    {},
	"destroy":   {},
	"drop":      {},
	"remove":    {},
	"rm":        {},
	"purge":     {},
	"wipe":      {},
	"truncate":  {},
	"revoke":    {},
	"terminate": {},
	"reset":     {},
	"force":     {},
}

type staticConfigPayload struct {
	Transport string   `json:"transport"`
	Command   string   `json:"command"`
	Args      []string `json:"args"`
	URL       string   `json:"url"`
	Auth      string   `json:"auth,omitempty"`
	AuthEnv   string   `json:"auth_env,omitempty"`
	Env       []string `json:"env"`
}

// StaticConfigHash returns a deterministic SHA-256 hex digest of the static
// server fields that determine upstream tool discovery: transport, command,
// args, url, normalized HTTP auth mode, auth env var name, and sorted
// environment variable names. Live env values and OAuth tokens are never read.
func StaticConfigHash(srv servercfg.ServerConfig) string {
	transport := srv.Transport
	if transport == "" {
		transport = servercfg.TransportStdio
	}
	args := slices.Clone(srv.Args)
	if args == nil {
		args = []string{}
	}
	authMode := srv.Auth
	if transport == servercfg.TransportHTTP && authMode == "" {
		authMode = servercfg.AuthNone
	}
	// Strip any accidental '=value' suffix so secrets can never enter the hash.
	authEnv, _, _ := strings.Cut(srv.AuthEnv, "=")

	envNames := make([]string, 0, len(srv.Env))
	for _, entry := range srv.Env {
		// Strip any accidental '=value' suffix so secrets can never enter the hash.
		name, _, _ := strings.Cut(entry, "=")
		envNames = append(envNames, name)
	}
	slices.Sort(envNames)

	payload := staticConfigPayload{
		Transport: transport,
		Command:   srv.Command,
		Args:      args,
		URL:       srv.URL,
		Auth:      authMode,
		AuthEnv:   authEnv,
		Env:       envNames,
	}
	// staticConfigPayload contains only strings and string slices, so Marshal cannot fail.
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// DefinitionHash computes a deterministic 64-character lowercase SHA-256 hex
// digest over canonical sorted-key JSON for a tool's name, title, description,
// inputSchema, outputSchema, and annotations.
func DefinitionHash(tool *mcp.Tool) (string, error) {
	if tool == nil {
		return "", errors.New("tool is nil")
	}

	inSchema, err := normalizeJSONValue(tool.InputSchema)
	if err != nil {
		return "", fmt.Errorf("normalize inputSchema for %q: %w", tool.Name, err)
	}
	outSchema, err := normalizeJSONValue(tool.OutputSchema)
	if err != nil {
		return "", fmt.Errorf("normalize outputSchema for %q: %w", tool.Name, err)
	}
	ann, err := normalizeJSONValue(tool.Annotations)
	if err != nil {
		return "", fmt.Errorf("normalize annotations for %q: %w", tool.Name, err)
	}

	canonical := map[string]any{
		"name":         tool.Name,
		"title":        tool.Title,
		"description":  tool.Description,
		"inputSchema":  inSchema,
		"outputSchema": outSchema,
		"annotations":  ann,
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("marshal canonical definition for %q: %w", tool.Name, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// TierSource is what decided a tool's tier.
type TierSource string

// What can decide a tier.
const (
	FromAccepted   TierSource = "accepted"   // a pinned definition hash matched
	FromAnnotation TierSource = "annotation" // the server's claim
	FromName       TierSource = "name"       // a destructive verb in the name
	FromDefault    TierSource = "default"    // nothing said
)

// Classification is a definition's tier and hash.
type Classification struct {
	Tier   guard.Tier
	Source TierSource
	Hash   string
	Stale  bool // an override names the tool but pins another definition
}

// Classify determines a tool's effective safety tier using hash-pinned
// ReadOnlyOverrides, fail-safe annotation precedence, and destructive-verb
// escalation for unannotated tools.
func Classify(tool *mcp.Tool, strictDestructive bool, overrides []servercfg.ReadOnlyOverride) (Classification, error) {
	hash, err := DefinitionHash(tool)
	if err != nil {
		return Classification{}, err
	}
	c := Classification{Hash: hash}
	for _, ov := range overrides {
		if ov.Tool != tool.Name {
			continue
		}
		if strings.EqualFold(ov.DefinitionHash, hash) {
			c.Tier, c.Source = guard.TierRead, FromAccepted
			return c, nil
		}
		c.Stale = true
		break
	}

	c.Tier, c.Source = classifyByAnnotations(tool.Name, tool.Annotations, strictDestructive)
	// A stale pinned override signals potential definition tampering; refuse read fallback.
	if c.Stale && c.Tier == guard.TierRead {
		c.Tier, c.Source = unannotated(tool.Name, strictDestructive)
	}
	return c, nil
}

// Distrust drops what the server's annotations said in the tool's favour: a
// tier below destructive that rests on them alone is decided again by the name.
func (c Classification) Distrust(toolName string, strictDestructive bool) Classification {
	if c.Source != FromAnnotation || c.Tier == guard.TierDestructive {
		return c
	}
	if tier, source := unannotated(toolName, strictDestructive); tier != c.Tier {
		c.Tier, c.Source = tier, source
	}
	return c
}

// ClassifyTool is Classify for callers that need no source.
func ClassifyTool(
	tool *mcp.Tool,
	strictDestructive bool,
	overrides []servercfg.ReadOnlyOverride,
) (tier guard.Tier, defHash string, overrideMatched, overrideStale bool, err error) {
	c, err := Classify(tool, strictDestructive, overrides)
	return c.Tier, c.Hash, c.Source == FromAccepted, c.Stale, err
}

func classifyByAnnotations(toolName string, ann *mcp.ToolAnnotations, strictDestructive bool) (guard.Tier, TierSource) {
	if ann != nil && ann.DestructiveHint != nil && *ann.DestructiveHint {
		return guard.TierDestructive, FromAnnotation
	}
	if ann != nil && ann.ReadOnlyHint {
		return guard.TierRead, FromAnnotation
	}
	if ann != nil && ann.DestructiveHint != nil {
		return guard.TierWrite, FromAnnotation
	}
	return unannotated(toolName, strictDestructive)
}

func unannotated(toolName string, strictDestructive bool) (guard.Tier, TierSource) {
	source := FromDefault
	if hasDestructiveVerb(toolName) {
		source = FromName
	}
	return unannotatedDefaultTier(toolName, strictDestructive), source
}

func unannotatedDefaultTier(toolName string, strictDestructive bool) guard.Tier {
	if strictDestructive || hasDestructiveVerb(toolName) {
		return guard.TierDestructive
	}
	return guard.TierWrite
}

func hasDestructiveVerb(toolName string) bool {
	for _, token := range Tokenize(toolName) {
		if _, ok := destructiveVerbTokens[token]; ok {
			return true
		}
	}
	return false
}

// FormatSignature renders a compact typed tool signature of the form:
// <toolID>(reqA: str, reqB: int, optA?: bool) [<tier>].
func FormatSignature(toolID string, tool *mcp.Tool, tier guard.Tier) string {
	params := extractSignatureParams(tool)
	if len(params) > maxSignatureParams {
		extra := len(params) - maxSignatureParams
		params = append(params[:maxSignatureParams], "+"+strconv.Itoa(extra)+" more")
	}
	return toolID + "(" + strings.Join(params, ", ") + ") [" + string(tier) + "]"
}

func extractSignatureParams(tool *mcp.Tool) []string {
	if tool == nil || tool.InputSchema == nil {
		return nil
	}
	schemaMap, ok := schemaToMap(tool.InputSchema)
	if !ok {
		return nil
	}

	props, _ := schemaMap["properties"].(map[string]any)
	reqSet := extractRequiredSet(schemaMap["required"])

	requiredNames := make([]string, 0, len(reqSet))
	optionalNames := make([]string, 0, len(props))

	for name := range reqSet {
		requiredNames = append(requiredNames, name)
	}
	for name := range props {
		if _, isReq := reqSet[name]; !isReq {
			optionalNames = append(optionalNames, name)
		}
	}
	slices.Sort(requiredNames)
	slices.Sort(optionalNames)

	params := make([]string, 0, len(requiredNames)+len(optionalNames))
	for _, name := range requiredNames {
		params = append(params, name+": "+compactSchemaType(props[name]))
	}
	for _, name := range optionalNames {
		params = append(params, name+"?: "+compactSchemaType(props[name]))
	}
	return params
}

func extractRequiredSet(raw any) map[string]struct{} {
	switch list := raw.(type) {
	case []string:
		if len(list) == 0 {
			return nil
		}
		out := make(map[string]struct{}, len(list))
		for _, s := range list {
			if s != "" {
				out[s] = struct{}{}
			}
		}
		return out
	case []any:
		if len(list) == 0 {
			return nil
		}
		out := make(map[string]struct{}, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok && s != "" {
				out[s] = struct{}{}
			}
		}
		return out
	default:
		return nil
	}
}

func compactSchemaType(raw any) string {
	prop, ok := raw.(map[string]any)
	if !ok {
		return "any"
	}

	if rawType, exists := prop["type"]; exists {
		if t := formatTypeField(rawType, prop); t != "" {
			return t
		}
	}
	if branches, ok := prop["anyOf"].([]any); ok && len(branches) > 0 {
		return compactUnionType(branches)
	}
	if branches, ok := prop["oneOf"].([]any); ok && len(branches) > 0 {
		return compactUnionType(branches)
	}
	if _, hasProps := prop["properties"]; hasProps {
		return "obj"
	}
	if _, hasItems := prop["items"]; hasItems {
		return compactArrayType(prop)
	}
	if enumVals, ok := prop["enum"].([]any); ok && len(enumVals) > 0 {
		return compactEnumType(enumVals)
	}
	return "any"
}

func formatTypeField(rawType any, prop map[string]any) string {
	switch tv := rawType.(type) {
	case string:
		return mapSingleType(tv, prop)
	case []string:
		return joinMappedTypes(tv, prop)
	case []any:
		rawStrings := make([]string, 0, len(tv))
		for _, elem := range tv {
			if s, ok := elem.(string); ok {
				rawStrings = append(rawStrings, s)
			}
		}
		return joinMappedTypes(rawStrings, prop)
	default:
		return ""
	}
}

func joinMappedTypes(schemaTypes []string, prop map[string]any) string {
	types := make([]string, 0, len(schemaTypes))
	for _, s := range schemaTypes {
		if mapped := mapSingleType(s, prop); mapped != "" && !slices.Contains(types, mapped) {
			types = append(types, mapped)
		}
	}
	if len(types) == 0 {
		return ""
	}
	return strings.Join(types, "|")
}

func mapSingleType(schemaType string, prop map[string]any) string {
	switch schemaType {
	case "string":
		return "str"
	case "integer":
		return "int"
	case "number":
		return "num"
	case "boolean":
		return "bool"
	case "object":
		return "obj"
	case "array":
		return compactArrayType(prop)
	case "null":
		return "null"
	default:
		return "any"
	}
}

func compactArrayType(prop map[string]any) string {
	items, ok := prop["items"].(map[string]any)
	if !ok {
		return "arr"
	}
	elemType := compactSchemaType(items)
	if elemType == "" || elemType == "any" {
		return "arr"
	}
	return "arr<" + elemType + ">"
}

func compactUnionType(branches []any) string {
	types := make([]string, 0, len(branches))
	for _, b := range branches {
		t := compactSchemaType(b)
		if !slices.Contains(types, t) {
			types = append(types, t)
		}
	}
	if len(types) == 0 || len(types) > maxUnionTypes {
		return "any"
	}
	return strings.Join(types, "|")
}

func compactEnumType(vals []any) string {
	for _, v := range vals {
		if _, ok := v.(string); !ok {
			return "any"
		}
	}
	return "str"
}

// IsReadOnlyCandidate reports whether a non-read tool's leading identifier
// token suggests a read-only operation without any destructive verb token
// that could be pinned via read_only_overrides.
func IsReadOnlyCandidate(toolName string, tool *mcp.Tool, effectiveTier guard.Tier) bool {
	if effectiveTier == guard.TierRead {
		return false
	}
	if tool != nil && tool.Annotations != nil && tool.Annotations.DestructiveHint != nil && *tool.Annotations.DestructiveHint {
		return false
	}
	if toolName == "" && tool != nil {
		toolName = tool.Name
	}
	tokens := Tokenize(toolName)
	if len(tokens) == 0 {
		return false
	}
	if _, ok := readOnlyVerbTokens[tokens[0]]; !ok {
		return false
	}
	return !hasDestructiveVerb(toolName)
}

// ServerSnapshot holds the introspected capabilities and MCP primitives
// captured from a single upstream server connection.
type ServerSnapshot struct {
	Capabilities      ServerCapabilitiesSummary
	Tools             []*mcp.Tool
	Resources         []*mcp.Resource
	ResourceTemplates []*mcp.ResourceTemplate
	Prompts           []*mcp.Prompt
}

// SummarizeCapabilities extracts a compact boolean summary of the MCP
// capabilities advertised by an upstream server during handshake.
func SummarizeCapabilities(caps *mcp.ServerCapabilities) ServerCapabilitiesSummary {
	if caps == nil {
		return ServerCapabilitiesSummary{}
	}
	summary := ServerCapabilitiesSummary{
		Tools:              caps.Tools != nil,
		Resources:          caps.Resources != nil,
		ResourcesSubscribe: caps.Resources != nil && caps.Resources.Subscribe,
		Prompts:            caps.Prompts != nil,
		Completions:        caps.Completions != nil,
	}
	//nolint:staticcheck // SA1019: summarize upstream Logging capability during SEP-2577 deprecation window
	summary.Logging = caps.Logging != nil
	return summary
}

// BuildServerEntry constructs a deterministic ServerEntry with sorted ToolEntries
// and canonical definition hashes.
func BuildServerEntry(name string, srv servercfg.ServerConfig, tools []*mcp.Tool, syncedAt time.Time, log *slog.Logger) ServerEntry {
	if !syncedAt.IsZero() {
		syncedAt = syncedAt.UTC()
	}
	return ServerEntry{
		Name:             name,
		StaticConfigHash: StaticConfigHash(srv),
		SyncedAt:         syncedAt,
		Tools:            buildToolEntries("catalog.BuildServerEntry", name, tools, hublog.Or(log)),
	}
}

// BuildServerEntryFromSnapshot constructs a deterministic ServerEntry from an
// introspected ServerSnapshot, setting CapabilitiesKnown to true and cloning
// and deterministically sorting tools, resources, resource templates, and prompts.
func BuildServerEntryFromSnapshot(
	name string,
	srv servercfg.ServerConfig,
	snap ServerSnapshot,
	syncedAt time.Time,
	log *slog.Logger,
) ServerEntry {
	if !syncedAt.IsZero() {
		syncedAt = syncedAt.UTC()
	}
	return ServerEntry{
		Name:              name,
		StaticConfigHash:  StaticConfigHash(srv),
		SyncedAt:          syncedAt,
		Capabilities:      snap.Capabilities,
		CapabilitiesKnown: true,
		Tools:             buildToolEntries("catalog.BuildServerEntryFromSnapshot", name, snap.Tools, hublog.Or(log)),
		Resources:         buildResources(snap.Resources),
		ResourceTemplates: buildResourceTemplates(snap.ResourceTemplates),
		Prompts:           buildPrompts(snap.Prompts),
	}
}

func buildToolEntries(fn, name string, tools []*mcp.Tool, log *slog.Logger) []ToolEntry {
	entries := make([]ToolEntry, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		defHash, err := DefinitionHash(t)
		if err != nil {
			log.Warn("skipping tool with unhashable definition",
				"func", fn,
				"server", name,
				"tool", t.Name,
				"err", err,
			)
			continue
		}
		entries = append(entries, ToolEntry{
			Name:           t.Name,
			DefinitionHash: defHash,
			Tool:           cloneTool(t),
		})
	}
	slices.SortFunc(entries, func(a, b ToolEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return entries
}

func buildResources(resources []*mcp.Resource) []*mcp.Resource {
	cloned := normalizeResourcesForSave(cloneResources(resources))
	if len(cloned) == 0 {
		return nil
	}
	return cloned
}

func buildResourceTemplates(templates []*mcp.ResourceTemplate) []*mcp.ResourceTemplate {
	cloned := normalizeResourceTemplatesForSave(cloneResourceTemplates(templates))
	if len(cloned) == 0 {
		return nil
	}
	return cloned
}

func buildPrompts(prompts []*mcp.Prompt) []*mcp.Prompt {
	cloned := normalizePromptsForSave(clonePrompts(prompts))
	if len(cloned) == 0 {
		return nil
	}
	return cloned
}

// CompareDrift compares a previous ServerEntry against a newly synced ServerEntry,
// counting added/removed tools and emitting drift records for modified definitions
// or invalidated read_only_overrides.
func CompareDrift(
	name string,
	prev *ServerEntry,
	next ServerEntry,
	policy servercfg.PolicyConfig,
	overrides []servercfg.ReadOnlyOverride,
) (added, removed int, drift []DriftEntry) {
	prevMap := make(map[string]ToolEntry)
	if prev != nil {
		for _, te := range prev.Tools {
			prevMap[te.Name] = te
		}
	}

	strictDestructive := policy.EffectiveStrictDestructive(name)
	nextNames := make(map[string]struct{}, len(next.Tools))
	for _, nextEntry := range next.Tools {
		nextNames[nextEntry.Name] = struct{}{}
		oldEntry, existed := prevMap[nextEntry.Name]
		if !existed {
			added++
		}
		if d, ok := detectToolDrift(name, oldEntry, existed, nextEntry, strictDestructive, overrides); ok {
			drift = append(drift, d)
		}
	}

	for oldName := range prevMap {
		if _, exists := nextNames[oldName]; !exists {
			removed++
		}
	}

	slices.SortFunc(drift, func(a, b DriftEntry) int {
		return cmp.Compare(a.Tool, b.Tool)
	})
	return added, removed, drift
}

func detectToolDrift(
	serverName string,
	oldEntry ToolEntry,
	existed bool,
	nextEntry ToolEntry,
	strictDestructive bool,
	overrides []servercfg.ReadOnlyOverride,
) (DriftEntry, bool) {
	newTier, newHash, newStale, err := classifyEntry(nextEntry, strictDestructive, overrides)
	if err != nil {
		return DriftEntry{}, false
	}

	if !existed {
		if !newStale {
			return DriftEntry{}, false
		}
		return DriftEntry{
			Server:              serverName,
			Tool:                nextEntry.Name,
			ToolID:              CanonicalToolID(serverName, nextEntry.Name),
			Kind:                driftKindOverrideInvalidated,
			NewHash:             newHash,
			NewTier:             newTier,
			OverrideInvalidated: true,
		}, true
	}

	oldTier, oldHash, _, oldErr := classifyEntry(oldEntry, strictDestructive, overrides)
	if oldErr != nil {
		oldHash = oldEntry.DefinitionHash
	}

	hashChanged := oldHash != newHash
	if !hashChanged && !newStale {
		return DriftEntry{}, false
	}

	kind := driftKindModified
	if newStale {
		kind = driftKindOverrideInvalidated
	}
	return DriftEntry{
		Server:              serverName,
		Tool:                nextEntry.Name,
		ToolID:              CanonicalToolID(serverName, nextEntry.Name),
		Kind:                kind,
		OldHash:             oldHash,
		NewHash:             newHash,
		OldTier:             oldTier,
		NewTier:             newTier,
		OverrideInvalidated: newStale,
	}, true
}

func classifyEntry(
	entry ToolEntry,
	strictDestructive bool,
	overrides []servercfg.ReadOnlyOverride,
) (tier guard.Tier, defHash string, overrideStale bool, err error) {
	if entry.Tool == nil {
		return "", entry.DefinitionHash, false, errors.New("tool entry has nil tool")
	}
	tier, defHash, _, overrideStale, err = ClassifyTool(entry.Tool, strictDestructive, overrides)
	return tier, defHash, overrideStale, err
}

func normalizeJSONValue(v any) (any, error) {
	if isTypedNil(v) {
		return nil, nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var normalized any
	if err := dec.Decode(&normalized); err != nil {
		return nil, err
	}
	return normalized, nil
}

func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	if a, ok := v.(*mcp.ToolAnnotations); ok {
		return a == nil
	}
	return false
}

func schemaToMap(schema any) (map[string]any, bool) {
	if m, ok := schema.(map[string]any); ok {
		return m, true
	}
	norm, err := normalizeJSONValue(schema)
	if err != nil {
		return nil, false
	}
	m, ok := norm.(map[string]any)
	return m, ok
}
