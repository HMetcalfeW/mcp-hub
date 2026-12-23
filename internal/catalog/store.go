package catalog

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
)

// Load reads and decodes catalog.json from path.
// If the file does not exist, Load returns an empty NewCatalog.
func Load(path string) (*Catalog, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("catalog path is required")
	}

	data, err := atomicfile.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NewCatalog(), nil
		}
		return nil, fmt.Errorf("read catalog %q: %w", path, err)
	}

	var cat Catalog
	if err := json.Unmarshal(data, &cat); err != nil {
		return nil, fmt.Errorf("parse catalog %q: %w", path, err)
	}
	if cat.Version == 0 {
		cat.Version = CurrentVersion
	}
	if cat.Version != CurrentVersion {
		return nil, fmt.Errorf("unsupported catalog version %d (expected %d)", cat.Version, CurrentVersion)
	}
	if cat.Servers == nil {
		cat.Servers = make(map[string]ServerEntry)
	}
	return &cat, nil
}

// Save atomically persists cat to path with 0600 permissions inside a 0700
// directory, serialized by an exclusive flock on the sibling <path>.lock file.
func Save(path string, cat *Catalog) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("catalog path is required")
	}
	if cat == nil {
		return errors.New("catalog is nil")
	}
	if cat.Version != 0 && cat.Version != CurrentVersion {
		return fmt.Errorf("unsupported catalog version %d (expected %d)", cat.Version, CurrentVersion)
	}

	snapshot := normalizeForSave(cat)
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("encode catalog: %w", err)
	}
	data = append(data, '\n')

	unlock, err := atomicfile.Lock(path, slog.Default()) // the catalogue file is the daemon's
	if err != nil {
		return fmt.Errorf("lock catalog %q: %w", path, err)
	}
	defer unlock()

	if err := atomicfile.WriteFile(path, data, slog.Default()); err != nil {
		return fmt.Errorf("write catalog %q: %w", path, err)
	}
	return nil
}

func normalizeForSave(cat *Catalog) *Catalog {
	snapshot := cat.Clone()
	snapshot.Version = CurrentVersion
	if snapshot.Servers == nil {
		snapshot.Servers = make(map[string]ServerEntry)
	}
	for name, entry := range snapshot.Servers {
		slices.SortFunc(entry.Tools, func(a, b ToolEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})
		entry.Resources = normalizeResourcesForSave(entry.Resources)
		entry.ResourceTemplates = normalizeResourceTemplatesForSave(entry.ResourceTemplates)
		entry.Prompts = normalizePromptsForSave(entry.Prompts)
		snapshot.Servers[name] = entry
	}
	return snapshot
}

func normalizeResourcesForSave(resources []*mcp.Resource) []*mcp.Resource {
	if len(resources) == 0 {
		return resources
	}
	filtered := slices.DeleteFunc(resources, func(r *mcp.Resource) bool { return r == nil })
	slices.SortFunc(filtered, func(a, b *mcp.Resource) int {
		return cmp.Or(cmp.Compare(a.URI, b.URI), cmp.Compare(a.Name, b.Name))
	})
	return filtered
}

func normalizeResourceTemplatesForSave(templates []*mcp.ResourceTemplate) []*mcp.ResourceTemplate {
	if len(templates) == 0 {
		return templates
	}
	filtered := slices.DeleteFunc(templates, func(rt *mcp.ResourceTemplate) bool { return rt == nil })
	slices.SortFunc(filtered, func(a, b *mcp.ResourceTemplate) int {
		return cmp.Or(cmp.Compare(a.URITemplate, b.URITemplate), cmp.Compare(a.Name, b.Name))
	})
	return filtered
}

func normalizePromptsForSave(prompts []*mcp.Prompt) []*mcp.Prompt {
	if len(prompts) == 0 {
		return prompts
	}
	filtered := slices.DeleteFunc(prompts, func(p *mcp.Prompt) bool { return p == nil })
	slices.SortFunc(filtered, func(a, b *mcp.Prompt) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return filtered
}
