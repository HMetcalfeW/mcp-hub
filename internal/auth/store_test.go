package auth

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

func TestAuthRequiredError(t *testing.T) {
	t.Parallel()

	t.Run("formats server reason and hint", func(t *testing.T) {
		t.Parallel()
		err := NewAuthRequiredError("github", "https://mcp.example.com/mcp", "run `hub login github`", "no stored OAuth token")
		require.ErrorIs(t, err, ErrAuthRequired)

		var target *AuthRequiredError
		require.ErrorAs(t, err, &target)
		assert.Equal(t, "github", target.Server)
		assert.Equal(t, "https://mcp.example.com/mcp", target.Endpoint)
		assert.Equal(t, "run `hub login github`", target.Hint)
		assert.Equal(t, "no stored OAuth token", target.Reason)
		assert.Contains(t, err.Error(), `server "github"`)
		assert.Contains(t, err.Error(), "no stored OAuth token")
		assert.Contains(t, err.Error(), "hub login github")

		var retrieveErr *oauth2.RetrieveError
		assert.NotErrorAs(t, err, &retrieveErr)
	})

	t.Run("minimal fields and nil receiver", func(t *testing.T) {
		t.Parallel()
		err := NewAuthRequiredError("", "", "", "")
		assert.Equal(t, ErrAuthRequired.Error(), err.Error())
		assert.Equal(t, ErrAuthRequired, err.Unwrap())

		var nilErr *AuthRequiredError
		assert.Equal(t, ErrAuthRequired.Error(), nilErr.Error())
	})
}

func TestSameEndpoint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		a    string
		b    string
		want bool
	}{
		{name: "identical", a: "https://example.com/mcp", b: "https://example.com/mcp", want: true},
		{name: "case insensitive host and scheme", a: "HTTPS://Example.COM/mcp", b: "https://example.com/mcp", want: true},
		{name: "default https port", a: "https://example.com:443/mcp", b: "https://example.com/mcp", want: true},
		{name: "default http port", a: "http://127.0.0.1:80/mcp", b: "http://127.0.0.1/mcp", want: true},
		{name: "trailing slash ignored", a: "https://example.com/mcp/", b: "https://example.com/mcp", want: true},
		{name: "ipv6 loopback with port", a: "http://[::1]:8080/mcp/", b: "http://[::1]:8080/mcp", want: true},
		{name: "ipv6 loopback without port", a: "http://[::1]/mcp", b: "http://[::1]:80/mcp/", want: true},
		{name: "different port", a: "http://127.0.0.1:8080/mcp", b: "http://127.0.0.1:9090/mcp", want: false},
		{name: "different path", a: "https://example.com/a", b: "https://example.com/b", want: false},
		{name: "different query", a: "https://example.com/mcp?v=1", b: "https://example.com/mcp?v=2", want: false},
		{name: "same query", a: "https://example.com/mcp?v=1", b: "https://example.com/mcp/?v=1", want: true},
		{name: "empty vs non-empty", a: "", b: "https://example.com/mcp", want: false},
		{name: "unparseable fallback", a: "not a url/", b: "not a url", want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, SameEndpoint(tc.a, tc.b))
		})
	}
}

func TestTokenRecordCloneAndOAuth2Config(t *testing.T) {
	t.Parallel()

	expiry := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	orig := TokenRecord{
		Server:       "linear",
		Endpoint:     "https://mcp.linear.app/mcp",
		Token:        &oauth2.Token{AccessToken: "tok-a", RefreshToken: "ref-a", TokenType: "Bearer", Expiry: expiry},
		ClientID:     "cid-1",
		ClientSecret: "csec-1",
		AuthURL:      "https://auth.linear.app/authorize",
		TokenURL:     "https://auth.linear.app/token",
		AuthStyle:    oauth2.AuthStyleInParams,
		Scopes:       []string{"read", "offline_access"},
		Resource:     "https://mcp.linear.app/mcp",
		UpdatedAt:    expiry,
	}

	cloned := orig.Clone()
	cloned.Token.AccessToken = "mutated"
	cloned.Scopes[0] = "mutated"

	assert.Equal(t, "tok-a", orig.Token.AccessToken)
	assert.Equal(t, "read", orig.Scopes[0])

	cfg := orig.OAuth2Config()
	assert.Equal(t, orig.ClientID, cfg.ClientID)
	assert.Equal(t, orig.ClientSecret, cfg.ClientSecret)
	assert.Equal(t, orig.AuthURL, cfg.Endpoint.AuthURL)
	assert.Equal(t, orig.TokenURL, cfg.Endpoint.TokenURL)
	assert.Equal(t, orig.AuthStyle, cfg.Endpoint.AuthStyle)
	assert.Equal(t, []string{"read", "offline_access"}, cfg.Scopes)

	cfg.Scopes[0] = "changed"
	assert.Equal(t, "read", orig.Scopes[0])

	empty := TokenRecord{Server: "empty"}
	assert.Nil(t, empty.Clone().Token)
}

func TestFileStoreCRUDAndPermissions(t *testing.T) {
	t.Parallel()

	parentDir := filepath.Join(t.TempDir(), "auth-dir")
	// Pre-create with overly permissive mode to prove FileStore enforces 0700 explicitly.
	require.NoError(t, os.MkdirAll(parentDir, 0o755))
	require.NoError(t, os.Chmod(parentDir, 0o755))

	storePath := filepath.Join(parentDir, "tokens.json")
	store := NewFileStore(storePath)
	assert.Equal(t, storePath, store.Path())

	// Missing file behavior.
	_, err := store.Get("github")
	require.ErrorIs(t, err, ErrTokenNotFound)

	list, err := store.List()
	require.NoError(t, err)
	assert.Empty(t, list)

	require.NoError(t, store.Delete("github"))
	_, statErr := os.Stat(storePath)
	require.ErrorIs(t, statErr, os.ErrNotExist, "Delete on missing file should not create tokens.json")

	// Put two records (out of alphabetical order) and verify permissions and sorting.
	exp := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	fixedUpdated := time.Date(2026, 3, 1, 12, 0, 0, 0, time.FixedZone("EST", -5*3600))

	recZ := TokenRecord{
		Server:    "zulu",
		Endpoint:  "https://zulu.example.com/mcp",
		Token:     &oauth2.Token{AccessToken: "access-z", RefreshToken: "refresh-z", TokenType: "Bearer", Expiry: exp},
		ClientID:  "cid-z",
		TokenURL:  "https://zulu.example.com/token",
		Scopes:    []string{"read"},
		UpdatedAt: fixedUpdated,
	}
	recA := TokenRecord{
		Server:   "alpha",
		Endpoint: "https://alpha.example.com/mcp",
		Token:    &oauth2.Token{AccessToken: "access-a", TokenType: "Bearer", Expiry: exp},
		ClientID: "cid-a",
	}

	require.NoError(t, store.Put(recZ))
	require.NoError(t, store.Put(recA))

	dirInfo, err := os.Stat(parentDir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

	fileInfo, err := os.Stat(storePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fileInfo.Mode().Perm())

	lockInfo, err := os.Stat(storePath + ".lock")
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), lockInfo.Mode().Perm())

	gotZ, err := store.Get("zulu")
	require.NoError(t, err)
	assert.Equal(t, "zulu", gotZ.Server)
	assert.Equal(t, "access-z", gotZ.Token.AccessToken)
	assert.Equal(t, "refresh-z", gotZ.Token.RefreshToken)
	assert.True(t, gotZ.UpdatedAt.Equal(fixedUpdated.UTC()))
	assert.Equal(t, time.UTC, gotZ.UpdatedAt.Location())

	gotA, err := store.Get("alpha")
	require.NoError(t, err)
	assert.False(t, gotA.UpdatedAt.IsZero(), "zero UpdatedAt should be populated automatically")

	listed, err := store.List()
	require.NoError(t, err)
	require.Len(t, listed, 2)
	assert.Equal(t, "alpha", listed[0].Server)
	assert.Equal(t, "zulu", listed[1].Server)

	// Delete one record and verify the other survives.
	require.NoError(t, store.Delete("alpha"))
	_, err = store.Get("alpha")
	require.ErrorIs(t, err, ErrTokenNotFound)

	stillZ, err := store.Get("zulu")
	require.NoError(t, err)
	assert.Equal(t, "access-z", stillZ.Token.AccessToken)

	// Deleting an already-deleted server is idempotent.
	require.NoError(t, store.Delete("alpha"))
}

func TestFileStorePutIfMatch(t *testing.T) {
	t.Parallel()

	t.Run("missing file returns false without creating store", func(t *testing.T) {
		t.Parallel()
		storePath := filepath.Join(t.TempDir(), "tokens.json")
		store := NewFileStore(storePath)

		written, err := store.PutIfMatch(TokenRecord{
			Server: "github",
			Token:  &oauth2.Token{AccessToken: "tok"},
		}, time.Now().UTC())
		require.NoError(t, err)
		assert.False(t, written)

		_, statErr := os.Stat(storePath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("writes on exact UpdatedAt match and rejects stale or deleted entries", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		t1 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
		t2 := t1.Add(time.Minute)
		t3 := t2.Add(time.Minute)

		require.NoError(t, store.Put(TokenRecord{
			Server:    "github",
			Endpoint:  "https://mcp.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "tok-1"},
			UpdatedAt: t1,
		}))
		require.NoError(t, store.Put(TokenRecord{
			Server:    "other",
			Endpoint:  "https://other.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "other-tok"},
			UpdatedAt: t1,
		}))

		// Matching timestamp succeeds.
		written, err := store.PutIfMatch(TokenRecord{
			Server:    "github",
			Endpoint:  "https://mcp.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "tok-2"},
			UpdatedAt: t2,
		}, t1)
		require.NoError(t, err)
		assert.True(t, written)

		got, err := store.Get("github")
		require.NoError(t, err)
		assert.Equal(t, "tok-2", got.Token.AccessToken)
		assert.True(t, got.UpdatedAt.Equal(t2))

		// Stale expected timestamp is rejected without overwriting newer record.
		written, err = store.PutIfMatch(TokenRecord{
			Server:    "github",
			Endpoint:  "https://mcp.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "stale-tok"},
			UpdatedAt: t3,
		}, t1)
		require.NoError(t, err)
		assert.False(t, written)

		got, err = store.Get("github")
		require.NoError(t, err)
		assert.Equal(t, "tok-2", got.Token.AccessToken)

		// Deleted server is never resurrected.
		require.NoError(t, store.Delete("github"))
		written, err = store.PutIfMatch(TokenRecord{
			Server:    "github",
			Endpoint:  "https://mcp.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "resurrected"},
			UpdatedAt: t3,
		}, t2)
		require.NoError(t, err)
		assert.False(t, written)

		_, err = store.Get("github")
		require.ErrorIs(t, err, ErrTokenNotFound)

		// Sibling server stays intact.
		other, err := store.Get("other")
		require.NoError(t, err)
		assert.Equal(t, "other-tok", other.Token.AccessToken)
	})

	t.Run("validation and corrupt store errors", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte("{corrupt"), 0o600))
		store := NewFileStore(path)

		written, err := store.PutIfMatch(TokenRecord{Server: "", Token: &oauth2.Token{AccessToken: "a"}}, time.Now().UTC())
		require.ErrorIs(t, err, ErrInvalidStore)
		assert.False(t, written)

		written, err = store.PutIfMatch(TokenRecord{Server: "srv", Token: nil}, time.Now().UTC())
		require.ErrorIs(t, err, ErrInvalidStore)
		assert.False(t, written)

		written, err = store.PutIfMatch(TokenRecord{Server: "srv", Token: &oauth2.Token{AccessToken: "a"}}, time.Now().UTC())
		require.ErrorIs(t, err, ErrInvalidStore)
		assert.False(t, written)
	})
}

func TestFileStoreConcurrentPut(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "tokens.json")
	const workers = 16

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Separate FileStore instances simulate concurrent processes / handlers.
			s := NewFileStore(storePath)
			name := fmt.Sprintf("srv-%02d", idx)
			errCh <- s.Put(TokenRecord{
				Server:   name,
				Endpoint: fmt.Sprintf("https://%s.example.com/mcp", name),
				Token: &oauth2.Token{
					AccessToken: "tok-" + name,
					TokenType:   "Bearer",
					Expiry:      time.Now().UTC().Add(time.Hour),
				},
			})
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}

	listed, err := NewFileStore(storePath).List()
	require.NoError(t, err)
	require.Len(t, listed, workers)
	for i := range workers {
		assert.Equal(t, fmt.Sprintf("srv-%02d", i), listed[i].Server)
	}
}

func TestFileStoreNegativeCases(t *testing.T) {
	t.Parallel()

	t.Run("nil and empty path store", func(t *testing.T) {
		t.Parallel()
		var nilStore *FileStore
		assert.Empty(t, nilStore.Path())
		_, err := nilStore.Get("x")
		require.ErrorIs(t, err, ErrInvalidStore)

		emptyStore := NewFileStore("   ")
		_, err = emptyStore.Get("x")
		require.ErrorIs(t, err, ErrInvalidStore)
		err = emptyStore.Put(TokenRecord{Server: "x", Token: &oauth2.Token{AccessToken: "a"}})
		require.ErrorIs(t, err, ErrInvalidStore)
		err = emptyStore.Delete("x")
		require.ErrorIs(t, err, ErrInvalidStore)
		_, err = emptyStore.List()
		require.ErrorIs(t, err, ErrInvalidStore)
	})

	t.Run("invalid Put and blank server", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))

		tests := []struct {
			name string
			rec  TokenRecord
		}{
			{name: "empty server", rec: TokenRecord{Server: "", Token: &oauth2.Token{AccessToken: "a"}}},
			{name: "whitespace server", rec: TokenRecord{Server: "   ", Token: &oauth2.Token{AccessToken: "a"}}},
			{name: "nil token", rec: TokenRecord{Server: "srv", Token: nil}},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				err := store.Put(tc.rec)
				assert.ErrorIs(t, err, ErrInvalidStore)
			})
		}

		_, err := store.Get("   ")
		require.ErrorIs(t, err, ErrTokenNotFound)
		assert.NoError(t, store.Delete("   "))
	})

	t.Run("corrupt json and unsupported version", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			content string
		}{
			{name: "corrupt json", content: "{not-json"},
			{name: "empty file", content: ""},
			{name: "missing version", content: `{"tokens":{}}`},
			{name: "unsupported version", content: `{"version":99,"tokens":{}}`},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				path := filepath.Join(t.TempDir(), "tokens.json")
				require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))
				store := NewFileStore(path)

				_, err := store.Get("srv")
				require.ErrorIs(t, err, ErrInvalidStore)

				_, err = store.List()
				require.ErrorIs(t, err, ErrInvalidStore)

				err = store.Put(TokenRecord{Server: "srv", Token: &oauth2.Token{AccessToken: "a"}})
				require.ErrorIs(t, err, ErrInvalidStore)

				err = store.Delete("srv")
				require.ErrorIs(t, err, ErrInvalidStore)
			})
		}
	})
}
