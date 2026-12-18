package auth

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
	"time"

	"golang.org/x/oauth2"
)

// CurrentStoreVersion is the on-disk JSON schema version for tokens.json.
const CurrentStoreVersion = 1

// TokenRecord stores the OAuth 2.1 token and client/endpoint metadata for one upstream server.
type TokenRecord struct {
	Server       string           `json:"server"`
	Endpoint     string           `json:"endpoint"`
	Token        *oauth2.Token    `json:"token"`
	ClientID     string           `json:"client_id,omitempty"`
	ClientSecret string           `json:"client_secret,omitempty"`
	AuthURL      string           `json:"auth_url,omitempty"`
	TokenURL     string           `json:"token_url,omitempty"`
	AuthStyle    oauth2.AuthStyle `json:"auth_style,omitempty"`
	Scopes       []string         `json:"scopes,omitempty"`
	Resource     string           `json:"resource,omitempty"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

// OAuth2Config reconstructs an oauth2.Config suitable for token refresh from the stored metadata.
func (r TokenRecord) OAuth2Config() *oauth2.Config {
	return &oauth2.Config{
		ClientID:     r.ClientID,
		ClientSecret: r.ClientSecret,
		Endpoint: oauth2.Endpoint{
			AuthURL:   r.AuthURL,
			TokenURL:  r.TokenURL,
			AuthStyle: r.AuthStyle,
		},
		Scopes: slices.Clone(r.Scopes),
	}
}

// Clone returns a deep copy of the TokenRecord so callers cannot mutate shared token state.
func (r TokenRecord) Clone() TokenRecord {
	cp := r
	cp.Token = cloneToken(r.Token)
	cp.Scopes = slices.Clone(r.Scopes)
	return cp
}

// Store persists OAuth token records keyed by server name.
type Store interface {
	Get(server string) (*TokenRecord, error)
	Put(record TokenRecord) error
	Delete(server string) error
	List() ([]TokenRecord, error)
}

// ConditionalStore is an optional Store extension supporting compare-and-swap
// token writes so background refreshes cannot resurrect deleted tokens or
// overwrite a fresher interactive login.
type ConditionalStore interface {
	Store
	PutIfMatch(record TokenRecord, expectedUpdatedAt time.Time) (bool, error)
}

type tokenStoreFile struct {
	Version int                    `json:"version"`
	Tokens  map[string]TokenRecord `json:"tokens"`
}

// FileStore is a 0600 JSON-backed Store synchronized via exclusive flock on a sibling .lock file.
type FileStore struct {
	path string
}

var (
	_ Store            = (*FileStore)(nil)
	_ ConditionalStore = (*FileStore)(nil)
)

// NewFileStore creates a FileStore backed by the given tokens.json path.
func NewFileStore(path string) *FileStore {
	return &FileStore{path: strings.TrimSpace(path)}
}

// Path returns the configured file path of the token store.
func (s *FileStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Get returns a cloned TokenRecord for server, or ErrTokenNotFound when absent.
func (s *FileStore) Get(server string) (*TokenRecord, error) {
	if err := s.validatePath(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(server) == "" {
		return nil, ErrTokenNotFound
	}

	envelope, exists, err := s.readFile()
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrTokenNotFound
	}

	rec, ok := envelope.Tokens[server]
	if !ok || rec.Token == nil {
		return nil, ErrTokenNotFound
	}
	if rec.Server == "" {
		rec.Server = server
	}
	cp := rec.Clone()
	return &cp, nil
}

// Put validates and atomically merges record into the token store under an exclusive flock.
func (s *FileStore) Put(record TokenRecord) error {
	cp, err := s.prepareRecord(record)
	if err != nil {
		return err
	}

	unlock, err := lockTokenFile(s.path)
	if err != nil {
		return err
	}
	defer unlock()

	envelope, _, err := s.readFile()
	if err != nil {
		return err
	}
	envelope.Tokens[cp.Server] = cp
	return writeTokenFileAtomic(s.path, envelope)
}

// PutIfMatch atomically writes record only if an entry for record.Server currently
// exists on disk and its UpdatedAt equals expectedUpdatedAt. Returns (false, nil)
// without modifying the file when the record was deleted or concurrently replaced.
func (s *FileStore) PutIfMatch(record TokenRecord, expectedUpdatedAt time.Time) (bool, error) {
	cp, err := s.prepareRecord(record)
	if err != nil {
		return false, err
	}
	if _, err := os.Stat(s.path); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	unlock, err := lockTokenFile(s.path)
	if err != nil {
		return false, err
	}
	defer unlock()

	envelope, exists, err := s.readFile()
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	existing, ok := envelope.Tokens[cp.Server]
	if !ok || existing.Token == nil || !existing.UpdatedAt.Equal(expectedUpdatedAt) {
		return false, nil
	}

	envelope.Tokens[cp.Server] = cp
	if err := writeTokenFileAtomic(s.path, envelope); err != nil {
		return false, err
	}
	return true, nil
}

func (s *FileStore) prepareRecord(record TokenRecord) (TokenRecord, error) {
	if err := s.validatePath(); err != nil {
		return TokenRecord{}, err
	}
	if strings.TrimSpace(record.Server) == "" {
		return TokenRecord{}, fmt.Errorf("%w: server name is required", ErrInvalidStore)
	}
	if record.Token == nil {
		return TokenRecord{}, fmt.Errorf("%w: token is required", ErrInvalidStore)
	}

	cp := record.Clone()
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now().UTC()
	} else {
		cp.UpdatedAt = cp.UpdatedAt.UTC()
	}
	return cp, nil
}

// Delete removes server's token record if present. Deleting an absent server is a no-op.
func (s *FileStore) Delete(server string) error {
	if err := s.validatePath(); err != nil {
		return err
	}
	if strings.TrimSpace(server) == "" {
		return nil
	}
	if _, err := os.Stat(s.path); errors.Is(err, os.ErrNotExist) {
		return nil
	}

	unlock, err := lockTokenFile(s.path)
	if err != nil {
		return err
	}
	defer unlock()

	envelope, exists, err := s.readFile()
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if _, ok := envelope.Tokens[server]; !ok {
		return nil
	}
	delete(envelope.Tokens, server)
	return writeTokenFileAtomic(s.path, envelope)
}

// List returns cloned TokenRecords sorted lexicographically by server name.
func (s *FileStore) List() ([]TokenRecord, error) {
	if err := s.validatePath(); err != nil {
		return nil, err
	}

	envelope, exists, err := s.readFile()
	if err != nil {
		return nil, err
	}
	if !exists || len(envelope.Tokens) == 0 {
		return []TokenRecord{}, nil
	}

	records := make([]TokenRecord, 0, len(envelope.Tokens))
	for name, rec := range envelope.Tokens {
		if rec.Token == nil {
			continue
		}
		if rec.Server == "" {
			rec.Server = name
		}
		records = append(records, rec.Clone())
	}
	slices.SortFunc(records, func(a, b TokenRecord) int {
		return cmp.Compare(a.Server, b.Server)
	})
	return records, nil
}

func (s *FileStore) validatePath() error {
	if s == nil || s.path == "" {
		return fmt.Errorf("%w: token store path is required", ErrInvalidStore)
	}
	return nil
}

func (s *FileStore) readFile() (*tokenStoreFile, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &tokenStoreFile{
				Version: CurrentStoreVersion,
				Tokens:  make(map[string]TokenRecord),
			}, false, nil
		}
		return nil, false, fmt.Errorf("read token store %q: %w", s.path, err)
	}

	var envelope tokenStoreFile
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, false, fmt.Errorf("%w: decode token store %q: %w", ErrInvalidStore, s.path, err)
	}
	if envelope.Version != CurrentStoreVersion {
		return nil, false, fmt.Errorf("%w: unsupported token store version %d", ErrInvalidStore, envelope.Version)
	}
	if envelope.Tokens == nil {
		envelope.Tokens = make(map[string]TokenRecord)
	}
	return &envelope, true, nil
}

func ensureStoreDir(path string) (string, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create token store directory %q: %w", dir, err)
	}
	// Explicitly enforce 0700 even if the directory pre-existed with looser permissions.
	//nolint:gosec // G302: dir is a directory requiring 0700 owner rwx traversal permissions
	if err := os.Chmod(dir, 0o700); err != nil {
		return "", fmt.Errorf("chmod token store directory %q: %w", dir, err)
	}
	return dir, nil
}

func writeTokenFileAtomic(path string, envelope *tokenStoreFile) error {
	dir, err := ensureStoreDir(path)
	if err != nil {
		return err
	}

	data, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("encode token store: %w", err)
	}
	data = append(data, '\n')

	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp token file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()

	if err := writeAndSyncTempToken(tmpFile, data); err != nil {
		removeTempTokenFile(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		removeTempTokenFile(tmpPath)
		return fmt.Errorf("rename token store %q: %w", path, err)
	}
	return nil
}

func writeAndSyncTempToken(f *os.File, data []byte) (retErr error) {
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close temp token file: %w", closeErr)
		}
	}()

	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp token file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write temp token file: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync temp token file: %w", err)
	}
	return nil
}

func removeTempTokenFile(tmpPath string) {
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("failed to remove temp token file", "func", "auth.removeTempTokenFile", "path", tmpPath, "err", err)
	}
}

func lockTokenFile(path string) (func(), error) {
	if _, err := ensureStoreDir(path); err != nil {
		return nil, err
	}

	lockPath := path + ".lock"
	//nolint:gosec // G304: lockPath is a sibling of the configured mcp-hub tokens.json file
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open token store lock %q: %w", lockPath, err)
	}
	if err := lockFile.Chmod(0o600); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("chmod token store lock %q: %w", lockPath, err)
	}

	rawFD := lockFile.Fd()
	if rawFD > math.MaxInt {
		_ = lockFile.Close()
		return nil, fmt.Errorf("invalid lock file descriptor for %q", lockPath)
	}
	fd := int(rawFD)

	if err := flockExclusive(fd); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("lock token store %q: %w", lockPath, err)
	}

	return func() {
		if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
			slog.Warn("failed to unlock token store lock file", "func", "auth.lockTokenFile", "path", lockPath, "err", err)
		}
		if err := lockFile.Close(); err != nil {
			slog.Warn("failed to close token store lock file", "func", "auth.lockTokenFile", "path", lockPath, "err", err)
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

func cloneToken(tok *oauth2.Token) *oauth2.Token {
	if tok == nil {
		return nil
	}
	cp := *tok
	return &cp
}
