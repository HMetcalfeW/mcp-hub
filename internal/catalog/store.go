package catalog

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
)

// Load reads and decodes catalog.json from path.
// If the file does not exist, Load returns an empty NewCatalog.
func Load(path string) (*Catalog, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("catalog path is required")
	}

	//nolint:gosec // G304: path is the configured mcp-hub catalog file path
	data, err := os.ReadFile(path)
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

	unlock, err := atomicfile.Lock(path)
	if err != nil {
		return fmt.Errorf("lock catalog %q: %w", path, err)
	}
	defer unlock()

	if err := atomicfile.WriteFile(path, data); err != nil {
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
		snapshot.Servers[name] = entry
	}
	return snapshot
}
