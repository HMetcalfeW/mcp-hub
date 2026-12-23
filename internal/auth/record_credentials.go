package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/atomicfile"
)

const maxLockPoll = 50 * time.Millisecond

type keyLocker interface {
	lockKey(ctx context.Context, key string) (func(), error)
}

var _ keyLocker = (*FileStore)(nil)

// lockKey takes the lock file of one credential, which the system releases when
// its holder dies. It is not the lock that guards the token file: that one is
// never held across a request.
func (s *FileStore) lockKey(ctx context.Context, key string) (func(), error) {
	if err := s.validatePath(); err != nil {
		return nil, err
	}
	if err := atomicfile.EnsurePrivateDir(filepath.Dir(s.path)); err != nil {
		return nil, err
	}
	path := keyLockPath(s.path, key)
	//nolint:gosec // G304: a sibling of the caller-provided store path
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		// The daemon and the commands share the token file, so there is no
		// going on without the lock.
		return nil, fmt.Errorf("open lock %q, without which another process could spend the same refresh token: %w", path, err)
	}
	fd := int(file.Fd())

	for pause := time.Millisecond; ; pause = min(2*pause, maxLockPoll) {
		err := atomicfile.TryLockFD(fd)
		if err == nil {
			return sync.OnceFunc(func() {
				_ = atomicfile.UnlockFD(fd) // closing releases it too
				_ = file.Close()
			}), nil
		}
		if atomicfile.IsLockBusy(err) {
			select {
			case <-time.After(pause):
				continue
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		_ = file.Close()
		return nil, fmt.Errorf("lock %q: %w", path, err)
	}
}

func keyLockPath(store, key string) string {
	sum := sha256.Sum256([]byte(key))
	return store + "." + hex.EncodeToString(sum[:8]) + ".lock"
}

type stateKey struct{ key, endpoint, server string }

// stateFor shares one state among the sources of a FileStore, so that a token
// that could not be saved outlives the source that received it.
func stateFor(store Store, opts RefresherOptions) *credentialState {
	files, ok := store.(*FileStore)
	if !ok {
		return newCredentialState()
	}
	state, _ := files.states.LoadOrStore(stateKey{opts.Key, opts.Endpoint, opts.Server}, newCredentialState())
	return state.(*credentialState)
}

// recordCredentials is a token Store as a CredentialStore. The fields that a
// Credential does not have stay as the record has them.
type recordCredentials struct {
	records  Store
	endpoint string // a record for another endpoint is another sign-in
}

var (
	_ CredentialStore    = (*recordCredentials)(nil)
	_ conditionalSaver   = (*recordCredentials)(nil)
	_ conditionalDeleter = (*recordCredentials)(nil)
)

func (s *recordCredentials) Lock(ctx context.Context, key string) (func(), error) {
	if locker, ok := s.records.(keyLocker); ok {
		return locker.lockKey(ctx, key)
	}
	return func() {}, nil
}

func (s *recordCredentials) record(key string) (TokenRecord, error) {
	rec, err := s.records.Get(key)
	if err != nil {
		return TokenRecord{}, err
	}
	if s.endpoint != "" && rec.Endpoint != "" && !SameEndpoint(rec.Endpoint, s.endpoint) {
		return TokenRecord{}, ErrTokenNotFound
	}
	return *rec, nil
}

func (s *recordCredentials) Load(_ context.Context, key string) (Credential, error) {
	rec, err := s.record(key)
	if err != nil {
		return Credential{}, err
	}
	return credentialFrom(rec), nil
}

func (s *recordCredentials) Save(_ context.Context, key string, c Credential) error {
	rec, err := s.record(key)
	if errors.Is(err, ErrTokenNotFound) {
		rec = TokenRecord{Server: key, Endpoint: s.endpoint}
	} else if err != nil {
		return err
	}
	return s.records.Put(withCredential(rec, c))
}

func (s *recordCredentials) saveIfUnchanged(_ context.Context, key string, c, last Credential) (bool, error) {
	rec, err := s.record(key)
	if errors.Is(err, ErrTokenNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if conditional, ok := s.records.(ConditionalStore); ok && !last.Saved.IsZero() {
		return conditional.PutIfMatch(withCredential(rec, c), last.Saved)
	}
	if !sameTokens(credentialFrom(rec), last) {
		return false, nil
	}
	return true, s.records.Put(withCredential(rec, c))
}

func (s *recordCredentials) Delete(_ context.Context, key string) error {
	return s.records.Delete(key)
}

func (s *recordCredentials) deleteIfUnchanged(_ context.Context, key string, last Credential) error {
	if files, ok := s.records.(*FileStore); ok {
		return files.deleteIfMatch(key, last.Saved)
	}
	rec, err := s.record(key)
	if err != nil || !sameTokens(credentialFrom(rec), last) {
		return err
	}
	return s.records.Delete(key)
}

func credentialFrom(r TokenRecord) Credential {
	c := Credential{
		ClientID:      r.ClientID,
		ClientSecret:  r.ClientSecret,
		TokenURL:      r.TokenURL,
		AuthStyle:     r.AuthStyle,
		Scopes:        slices.Clone(r.Scopes),
		Resource:      r.Resource,
		Issuer:        r.Issuer,
		RevocationURL: r.RevocationURL,
		Dynamic:       r.DynamicClient,
		Saved:         r.UpdatedAt,
	}
	if r.Token != nil {
		c.AccessToken, c.TokenType = r.Token.AccessToken, r.Token.TokenType
		c.RefreshToken, c.Expiry = r.Token.RefreshToken, r.Token.Expiry
	}
	return c
}

func withCredential(r TokenRecord, c Credential) TokenRecord {
	r.Token = &oauth2.Token{
		AccessToken:  c.AccessToken,
		TokenType:    c.TokenType,
		RefreshToken: c.RefreshToken,
		Expiry:       c.Expiry,
	}
	r.ClientID, r.ClientSecret = c.ClientID, c.ClientSecret
	r.TokenURL, r.AuthStyle = c.TokenURL, c.AuthStyle
	r.Scopes, r.Resource = slices.Clone(c.Scopes), c.Resource
	r.Issuer, r.RevocationURL, r.DynamicClient = c.Issuer, c.RevocationURL, c.Dynamic
	r.UpdatedAt = c.Saved
	return r
}
