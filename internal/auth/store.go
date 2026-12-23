package auth

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
)

// CurrentStoreVersion is the on-disk JSON schema version for tokens.json.
const CurrentStoreVersion = 1

// TokenRecord stores the OAuth 2.1 token and client/endpoint metadata for one upstream server.
type TokenRecord struct {
	secretive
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
	// Issuer, RevocationURL and DynamicClient are omitted when unset. An older
	// version of this program drops them when it rewrites the record.
	Issuer        string    `json:"issuer,omitempty"`
	RevocationURL string    `json:"revocation_url,omitempty"`
	DynamicClient bool      `json:"dynamic_client,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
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
	secretive
	Version int                    `json:"version"`
	Tokens  map[string]TokenRecord `json:"tokens"`
}

// FileStore is a JSON-backed Store synchronized via an exclusive lock on a sibling
// .lock file. Unix protects it with mode 0600; Windows ignores modes, so the
// parent directory carries a per-user access control list instead.
type FileStore struct {
	path       string
	refreshers sync.Map // stateKey to *Refresher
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

	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()

	envelope, _, err := s.readFile()
	if err != nil {
		return err
	}
	envelope.Tokens[cp.Server] = cp
	return s.writeEnvelope(envelope)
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

	unlock, err := s.lock()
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
	if err := s.writeEnvelope(envelope); err != nil {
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

	unlock, err := s.lock()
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
	return s.writeEnvelope(envelope)
}

// deleteIfMatch is Delete for a record still dated updatedAt.
func (s *FileStore) deleteIfMatch(server string, updatedAt time.Time) error {
	if err := s.validatePath(); err != nil {
		return err
	}
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()

	envelope, _, err := s.readFile()
	if err != nil {
		return err
	}
	if existing, ok := envelope.Tokens[server]; !ok || !existing.UpdatedAt.Equal(updatedAt) {
		return nil
	}
	delete(envelope.Tokens, server)
	return s.writeEnvelope(envelope)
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
	data, err := atomicfile.ReadFile(s.path)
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

func (s *FileStore) lock() (func(), error) {
	// Tighten pre-existing auth directories to 0700 before creating lock or token files.
	if err := atomicfile.EnsurePrivateDir(filepath.Dir(s.path)); err != nil {
		return nil, err
	}
	return atomicfile.Lock(s.path, slog.Default()) // the file store is the daemon's
}

func (s *FileStore) writeEnvelope(envelope *tokenStoreFile) error {
	data, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("encode token store: %w", err)
	}
	data = append(data, '\n')
	return atomicfile.WriteFile(s.path, data, slog.Default())
}

func cloneToken(tok *oauth2.Token) *oauth2.Token {
	if tok == nil {
		return nil
	}
	cp := *tok
	return &cp
}
