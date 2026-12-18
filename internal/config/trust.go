package config

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
)

// TrustStatus classifies whether a repo-local .mcp-hub.toml matches the trust store.
type TrustStatus string

const (
	// TrustStatusTrusted indicates the repo config path and SHA-256 match trusted.json.
	TrustStatusTrusted TrustStatus = "trusted"
	// TrustStatusUntrusted indicates the repo config path is not present in trusted.json.
	TrustStatusUntrusted TrustStatus = "untrusted"
	// TrustStatusChanged indicates the repo config path was previously trusted with a different SHA-256.
	TrustStatusChanged TrustStatus = "changed"
)

// maxRepoConfigBytes bounds repo-local .mcp-hub.toml reads to 1 MiB.
const maxRepoConfigBytes int64 = 1 << 20

// RepoConfig holds a loaded and validated repo-local .mcp-hub.toml file.
type RepoConfig struct {
	Path    string                  // canonical absolute path to .mcp-hub.toml
	SHA256  string                  // lowercase 64-hex SHA-256 of raw file bytes
	Servers map[string]ServerConfig // normalized, validated server configs
}

// SortedServerNames returns all repo-local server names in lexicographical order.
func (r *RepoConfig) SortedServerNames() []string {
	if r == nil || len(r.Servers) == 0 {
		return []string{}
	}
	return slices.Sorted(maps.Keys(r.Servers))
}

// TrustEntry records a single hash-pinned trusted repo-local config file.
type TrustEntry struct {
	Path      string    `json:"path"`
	SHA256    string    `json:"sha256"`
	TrustedAt time.Time `json:"trusted_at"`
}

type trustStoreFile struct {
	Version int                   `json:"version"`
	Entries map[string]TrustEntry `json:"entries"`
}

// TrustStore persists hash-pinned repo-local config trust entries in trusted.json.
type TrustStore struct {
	path string
}

// NewTrustStore constructs a TrustStore backed by path.
func NewTrustStore(path string) *TrustStore {
	trimmed := strings.TrimSpace(path)
	if trimmed != "" {
		trimmed = filepath.Clean(trimmed)
	}
	return &TrustStore{path: trimmed}
}

// Path returns the configured trust store file path.
func (s *TrustStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Trust records or updates the SHA-256 trust pin for repoConfigPath.
func (s *TrustStore) Trust(repoConfigPath, sha256Hex string) (TrustEntry, error) {
	if err := s.validatePath(); err != nil {
		return TrustEntry{}, err
	}
	if !sha256HexPattern.MatchString(sha256Hex) {
		return TrustEntry{}, fmt.Errorf("%w: sha256 digest must be 64 hex characters", ErrInvalidTrustStore)
	}
	canonical, err := canonicalPath(repoConfigPath, true)
	if err != nil {
		return TrustEntry{}, err
	}

	unlock, err := atomicfile.Lock(s.path)
	if err != nil {
		return TrustEntry{}, fmt.Errorf("lock trust store %q: %w", s.path, err)
	}
	defer unlock()

	data, err := s.loadUnlocked()
	if err != nil {
		return TrustEntry{}, err
	}

	entry := TrustEntry{
		Path:      canonical,
		SHA256:    strings.ToLower(sha256Hex),
		TrustedAt: time.Now().UTC(),
	}
	data.Entries[canonical] = entry

	if err := s.saveUnlocked(data); err != nil {
		return TrustEntry{}, err
	}
	return entry, nil
}

// Untrust removes repoConfigPath from the trust store. It returns removed=false
// when the path was not trusted. Deleted target files are still matched via
// their canonical parent directory.
func (s *TrustStore) Untrust(repoConfigPath string) (removed bool, err error) {
	if err := s.validatePath(); err != nil {
		return false, err
	}
	canonical, err := canonicalPath(repoConfigPath, false)
	if err != nil {
		return false, err
	}
	if _, statErr := os.Stat(s.path); errors.Is(statErr, os.ErrNotExist) {
		return false, nil
	}

	unlock, err := atomicfile.Lock(s.path)
	if err != nil {
		return false, fmt.Errorf("lock trust store %q: %w", s.path, err)
	}
	defer unlock()

	data, err := s.loadUnlocked()
	if err != nil {
		return false, err
	}
	if _, exists := data.Entries[canonical]; !exists {
		return false, nil
	}

	delete(data.Entries, canonical)
	if err := s.saveUnlocked(data); err != nil {
		return false, err
	}
	return true, nil
}

// ListTrusted returns all trusted repo config entries sorted by canonical path.
func (s *TrustStore) ListTrusted() ([]TrustEntry, error) {
	if err := s.validatePath(); err != nil {
		return nil, err
	}
	data, err := s.loadUnlocked()
	if err != nil {
		return nil, err
	}

	entries := make([]TrustEntry, 0, len(data.Entries))
	for _, entry := range data.Entries {
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b TrustEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return entries, nil
}

// CheckTrust compares repoConfigPath and sha256Hex against the persisted trust store.
func (s *TrustStore) CheckTrust(repoConfigPath, sha256Hex string) (TrustStatus, *TrustEntry, error) {
	if err := s.validatePath(); err != nil {
		return TrustStatusUntrusted, nil, err
	}
	canonical, err := canonicalPath(repoConfigPath, true)
	if err != nil {
		return TrustStatusUntrusted, nil, err
	}
	data, err := s.loadUnlocked()
	if err != nil {
		return TrustStatusUntrusted, nil, err
	}

	entry, exists := data.Entries[canonical]
	if !exists {
		return TrustStatusUntrusted, nil, nil
	}

	copied := entry
	if strings.EqualFold(entry.SHA256, sha256Hex) {
		return TrustStatusTrusted, &copied, nil
	}
	return TrustStatusChanged, &copied, nil
}

// MergedConfig is the result of resolving and merging a repo-local config against global config.
type MergedConfig struct {
	Config            *Config
	RepoPath          string
	TrustStatus       TrustStatus
	RepoServers       []string                // sorted trusted repo server names merged into Config
	UntrustedServers  map[string]ServerConfig // repo servers when status != trusted (NEVER runnable)
	ConflictedServers []string                // sorted repo server names colliding with global config
}

// FindRepoConfig locates the applicable .mcp-hub.toml for cwd.
// When cwd is inside a git repository (.git directory or worktree file), it walks
// upward from cwd to the git root (inclusive) and returns the nearest regular
// .mcp-hub.toml. Outside a git repository, it checks cwd alone.
func FindRepoConfig(cwd string) (path string, found bool, err error) {
	if strings.TrimSpace(cwd) == "" {
		return "", false, nil
	}

	canonicalCwd, ok, err := canonicalExistingDir(cwd)
	if err != nil || !ok {
		return "", false, err
	}

	repoRoot, inGit, err := findGitRoot(canonicalCwd)
	if err != nil {
		return "", false, err
	}
	if !inGit {
		return regularFilePath(filepath.Join(canonicalCwd, RepoConfigFileName))
	}

	dir := canonicalCwd
	for {
		candidate := filepath.Join(dir, RepoConfigFileName)
		resolved, exists, err := regularFilePath(candidate)
		if err != nil {
			return "", false, err
		}
		if exists {
			return resolved, true, nil
		}
		if dir == repoRoot {
			return "", false, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false, nil
		}
		dir = parent
	}
}

// LoadRepoConfig reads, hashes, decodes, and validates a repo-local .mcp-hub.toml.
// Repo configs strictly forbid any [policy] table, [daemon] table, or server read_only_overrides.
func LoadRepoConfig(path string) (*RepoConfig, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: repo config path is required", ErrInvalidConfig)
	}

	canonical, err := canonicalParentFilePath(path)
	if err != nil {
		return nil, fmt.Errorf("resolve repo config %q: %w", path, err)
	}

	data, err := readRegularFileNoFollow(canonical, maxRepoConfigBytes)
	if err != nil {
		return nil, err
	}

	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	cfg := &Config{
		Servers: make(map[string]ServerConfig),
	}
	md, err := toml.Decode(string(data), cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: parse repo config %q: %w", ErrInvalidConfig, canonical, err)
	}
	if err := rejectForbiddenRepoKeys(md.Keys()); err != nil {
		return nil, err
	}
	if err := rejectUndecodedRepoKeys(md.Undecoded()); err != nil {
		return nil, err
	}

	servers, err := validateRepoServers(cfg)
	if err != nil {
		return nil, err
	}
	return &RepoConfig{
		Path:    canonical,
		SHA256:  digest,
		Servers: servers,
	}, nil
}

// ShadowsRepoServer reports whether name collides with a global server definition
// or any global policy rule ([policy.servers.<name>] or [policy.tools] "<name>__*").
func (c *Config) ShadowsRepoServer(name string) bool {
	if c == nil || name == "" {
		return false
	}
	if _, exists := c.Servers[name]; exists {
		return true
	}
	if _, exists := c.Policy.Servers[name]; exists {
		return true
	}
	for key := range c.Policy.Tools {
		if srv, _, ok := strings.Cut(key, "__"); ok && srv == name {
			return true
		}
	}
	return false
}

func collectShadowedRepoServers(c *Config) map[string]struct{} {
	if c == nil {
		return nil
	}
	shadowed := make(map[string]struct{}, len(c.Servers)+len(c.Policy.Servers)+len(c.Policy.Tools))
	for name := range c.Servers {
		if name != "" {
			shadowed[name] = struct{}{}
		}
	}
	for name := range c.Policy.Servers {
		if name != "" {
			shadowed[name] = struct{}{}
		}
	}
	for key := range c.Policy.Tools {
		if srv, _, ok := strings.Cut(key, "__"); ok && srv != "" {
			shadowed[srv] = struct{}{}
		}
	}
	return shadowed
}

// MergeRepoConfig merges a repo-local config onto a cloned copy of global.
// Global policy is always preserved untouched, global server names and global
// policy rules always win collisions, and untrusted or changed repo servers
// never enter Config.Servers.
func MergeRepoConfig(global *Config, repo *RepoConfig, status TrustStatus) *MergedConfig {
	base := Default()
	if global != nil {
		base = global.Clone()
	}

	merged := &MergedConfig{
		Config:           base,
		UntrustedServers: make(map[string]ServerConfig),
	}
	if repo == nil {
		return merged
	}

	merged.RepoPath = repo.Path
	merged.TrustStatus = status
	// Precompute shadowed names (global servers + policy rules) so repo servers
	// cannot inherit relaxed global [policy.servers] or [policy.tools] entries.
	shadowed := collectShadowedRepoServers(base)

	for _, name := range repo.SortedServerNames() {
		if _, blocked := shadowed[name]; blocked {
			merged.ConflictedServers = append(merged.ConflictedServers, name)
			continue
		}
		srv := repo.Servers[name].Normalized()
		if status == TrustStatusTrusted {
			base.Servers[name] = srv
			merged.RepoServers = append(merged.RepoServers, name)
			continue
		}
		merged.UntrustedServers[name] = srv
	}
	return merged
}

// ResolveRepoConfig locates, loads, verifies trust for, and merges any repo-local
// .mcp-hub.toml applicable to cwd against global.
func ResolveRepoConfig(global *Config, cwd string, store *TrustStore) (*MergedConfig, error) {
	repoPath, found, err := FindRepoConfig(cwd)
	if err != nil {
		return nil, err
	}
	if !found {
		return MergeRepoConfig(global, nil, ""), nil
	}

	repo, err := LoadRepoConfig(repoPath)
	if err != nil {
		return nil, err
	}

	status := TrustStatusUntrusted
	if store != nil {
		status, _, err = store.CheckTrust(repo.Path, repo.SHA256)
		if err != nil {
			return nil, err
		}
	}
	return MergeRepoConfig(global, repo, status), nil
}

func (s *TrustStore) validatePath() error {
	if s == nil || strings.TrimSpace(s.path) == "" {
		return fmt.Errorf("%w: trust store path is required", ErrInvalidTrustStore)
	}
	return nil
}

func (s *TrustStore) loadUnlocked() (*trustStoreFile, error) {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &trustStoreFile{
				Version: CurrentTrustVersion,
				Entries: make(map[string]TrustEntry),
			}, nil
		}
		return nil, fmt.Errorf("read trust store %q: %w", s.path, err)
	}

	var file trustStoreFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, fmt.Errorf("%w: parse %q: %w", ErrInvalidTrustStore, s.path, err)
	}
	if file.Version != CurrentTrustVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidTrustStore, file.Version)
	}
	if file.Entries == nil {
		file.Entries = make(map[string]TrustEntry)
	}
	for key, entry := range file.Entries {
		if entry.Path == "" {
			entry.Path = key
		}
		if entry.Path == "" || !sha256HexPattern.MatchString(entry.SHA256) {
			return nil, fmt.Errorf("%w: invalid entry for %q", ErrInvalidTrustStore, key)
		}
		entry.SHA256 = strings.ToLower(entry.SHA256)
		file.Entries[key] = entry
	}
	return &file, nil
}

func (s *TrustStore) saveUnlocked(data *trustStoreFile) error {
	encoded, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return fmt.Errorf("encode trust store: %w", err)
	}
	encoded = append(encoded, '\n')

	if err := atomicfile.WriteFile(s.path, encoded); err != nil {
		return fmt.Errorf("write trust store %q: %w", s.path, err)
	}
	return nil
}

func canonicalExistingDir(cwd string) (string, bool, error) {
	abs, err := filepath.Abs(cwd)
	if err != nil {
		return "", false, fmt.Errorf("resolve working directory %q: %w", cwd, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("resolve working directory %q: %w", cwd, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("stat working directory %q: %w", resolved, err)
	}
	if !info.IsDir() {
		return "", false, nil
	}
	return filepath.Clean(resolved), true, nil
}

// canonicalParentFilePath resolves symlinks on the parent directory only
// (e.g. macOS /var -> /private/var) without statting or following the leaf,
// leaving leaf validation to readRegularFileNoFollow's atomic O_NOFOLLOW open.
func canonicalParentFilePath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("resolve absolute path %q: %w", p, err)
	}
	parentDir, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", fmt.Errorf("resolve parent directory for %q: %w", abs, err)
	}
	return filepath.Clean(filepath.Join(parentDir, filepath.Base(abs))), nil
}

// readRegularFileNoFollow atomically opens canonical without following a leaf
// symlink and without blocking on FIFOs, verifies on the open descriptor that
// the target is a regular file, and reads at most maxBytes.
func readRegularFileNoFollow(canonical string, maxBytes int64) ([]byte, error) {
	// O_NOFOLLOW rejects any leaf symlink atomically in the kernel (including
	// relative symlinks inside the same directory); O_NONBLOCK prevents open(2)
	// from hanging on a FIFO before fstat verifies Mode().IsRegular().
	//nolint:gosec // G304: canonical is the parent-resolved repo-local .mcp-hub.toml path opened with O_NOFOLLOW
	f, err := os.OpenFile(canonical, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			// Reject symlinked .mcp-hub.toml files so an untrusted repo cannot
			// alias another repo's trusted config path.
			return nil, fmt.Errorf("%w: repo config %q must not be a symlink", ErrInvalidConfig, canonical)
		}
		return nil, fmt.Errorf("read repo config %q: %w", canonical, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat repo config %q: %w", canonical, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: repo config %q must be a regular file", ErrInvalidConfig, canonical)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read repo config %q: %w", canonical, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: repo config %q exceeds %d bytes", ErrInvalidConfig, canonical, maxBytes)
	}
	return data, nil
}

func canonicalPath(p string, rejectSymlinkLeaf bool) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", fmt.Errorf("%w: repo config path is required", ErrInvalidConfig)
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("resolve absolute path %q: %w", p, err)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("lstat %q: %w", abs, err)
		}
		// Resolve symlinks on the deepest existing ancestor so deleted files match
		// the canonical path recorded before deletion.
		return resolveExistingAncestor(abs)
	}
	if rejectSymlinkLeaf && info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: repo config %q must not be a symlink", ErrInvalidConfig, abs)
	}
	// Resolve symlinks on the parent directory only so ancestor links (/var -> /private/var
	// or symlinked repo directories) canonicalize without following a symlinked leaf file.
	parentDir, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", fmt.Errorf("resolve parent directory for %q: %w", abs, err)
	}
	return filepath.Clean(filepath.Join(parentDir, filepath.Base(abs))), nil
}

func resolveExistingAncestor(abs string) (string, error) {
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(abs), nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("resolve symlinks for %q: %w", cur, err)
		}
	}
}

func findGitRoot(startDir string) (string, bool, error) {
	dir := startDir
	for {
		gitPath := filepath.Join(dir, ".git")
		_, err := os.Stat(gitPath)
		if err == nil {
			return dir, true, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", false, fmt.Errorf("stat %q: %w", gitPath, err)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false, nil
		}
		dir = parent
	}
}

func regularFilePath(candidate string) (string, bool, error) {
	info, err := os.Lstat(candidate)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("lstat %q: %w", candidate, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		// Reject symlinked .mcp-hub.toml files so an untrusted repo cannot point
		// at another repo's trusted config and inherit its trust pin.
		return "", false, fmt.Errorf("%w: repo config %q must not be a symlink", ErrInvalidConfig, candidate)
	}
	if !info.Mode().IsRegular() {
		return "", false, nil
	}
	parentDir, err := filepath.EvalSymlinks(filepath.Dir(candidate))
	if err != nil {
		return "", false, fmt.Errorf("resolve parent directory for %q: %w", candidate, err)
	}
	return filepath.Clean(filepath.Join(parentDir, filepath.Base(candidate))), true, nil
}

func rejectForbiddenRepoKeys(keys []toml.Key) error {
	for _, key := range keys {
		if len(key) >= 1 && strings.EqualFold(key[0], "policy") {
			return fmt.Errorf("%w: key %q is forbidden in %s", ErrRepoPolicyForbidden, key.String(), RepoConfigFileName)
		}
		if len(key) >= 1 && strings.EqualFold(key[0], "daemon") {
			return fmt.Errorf("%w: key %q is forbidden in %s", ErrInvalidConfig, key.String(), RepoConfigFileName)
		}
		if len(key) >= 3 && strings.EqualFold(key[0], "servers") && strings.EqualFold(key[2], "read_only_overrides") {
			return fmt.Errorf("%w: key %q is forbidden in %s", ErrRepoPolicyForbidden, key.String(), RepoConfigFileName)
		}
	}
	return nil
}

func rejectUndecodedRepoKeys(undecoded []toml.Key) error {
	if len(undecoded) == 0 {
		return nil
	}
	keys := make([]string, len(undecoded))
	for i, key := range undecoded {
		keys[i] = key.String()
	}
	return fmt.Errorf("%w: unknown repo config keys: %s", ErrInvalidConfig, strings.Join(keys, ", "))
}

func validateRepoServers(cfg *Config) (map[string]ServerConfig, error) {
	servers := make(map[string]ServerConfig, len(cfg.Servers))
	for _, name := range cfg.SortedServerNames() {
		srv := cfg.Servers[name]
		if len(srv.ReadOnlyOverrides) > 0 {
			return nil, fmt.Errorf("%w: server %q defines read_only_overrides", ErrRepoPolicyForbidden, name)
		}
		normalized := srv.Normalized()
		if err := ValidateServer(name, normalized); err != nil {
			return nil, fmt.Errorf("%w: server %q: %w", ErrInvalidConfig, name, err)
		}
		servers[name] = normalized
	}
	return servers, nil
}
