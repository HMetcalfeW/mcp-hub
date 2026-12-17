package catalog

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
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

	unlock, err := lockCatalogFile(path)
	if err != nil {
		return err
	}
	defer unlock()

	dir := filepath.Dir(path)
	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp catalog file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()

	if err := writeTempCatalog(tmpFile, data); err != nil {
		removeTempFile(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		removeTempFile(tmpPath)
		return fmt.Errorf("rename catalog %q: %w", path, err)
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

func writeTempCatalog(f *os.File, data []byte) (retErr error) {
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close temp catalog file: %w", closeErr)
		}
	}()

	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp catalog file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write temp catalog file: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync temp catalog file: %w", err)
	}
	return nil
}

func removeTempFile(tmpPath string) {
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("failed to remove temp catalog file", "func", "catalog.removeTempFile", "path", tmpPath, "err", err)
	}
}

func lockCatalogFile(path string) (func(), error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create catalog directory %q: %w", dir, err)
	}

	lockPath := path + ".lock"
	//nolint:gosec // G304: lockPath is a sibling of the configured mcp-hub catalog file
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open catalog lock %q: %w", lockPath, err)
	}

	rawFD := lockFile.Fd()
	if rawFD > math.MaxInt {
		_ = lockFile.Close()
		return nil, fmt.Errorf("invalid lock file descriptor for %q", lockPath)
	}
	fd := int(rawFD)

	if err := flockExclusive(fd); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("lock catalog %q: %w", lockPath, err)
	}

	return func() {
		if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
			slog.Warn("failed to unlock catalog lock file", "func", "catalog.lockCatalogFile", "path", lockPath, "err", err)
		}
		if err := lockFile.Close(); err != nil {
			slog.Warn("failed to close catalog lock file", "func", "catalog.lockCatalogFile", "path", lockPath, "err", err)
		}
	}, nil
}

func flockExclusive(fd int) error {
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
