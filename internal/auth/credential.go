package auth

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"time"

	"golang.org/x/oauth2"
)

// Credential is everything that outlives the process for one sign-in. Printing
// or logging it shows none of its secrets.
type Credential struct {
	RefreshToken string // secret
	ClientSecret string // secret
	AccessToken  string // secret; empty in the store unless it persists access tokens
	TokenType    string
	Expiry       time.Time // of AccessToken

	Resource, Issuer        string
	TokenURL, RevocationURL string
	AuthStyle               oauth2.AuthStyle // how the client identifies itself at TokenURL
	ClientID                string
	Dynamic                 bool // ClientID came from registration
	Scopes                  []string
	Saved                   time.Time
}

const hidden = "auth.Credential{redacted}"

// Format implements fmt.Formatter for every verb.
func (Credential) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, hidden) }

// LogValue implements slog.LogValuer.
func (Credential) LogValue() slog.Value { return slog.StringValue(hidden) }

func (c Credential) clone() Credential {
	c.Scopes = slices.Clone(c.Scopes)
	return c
}

func (c Credential) oauth2Token() *oauth2.Token {
	return &oauth2.Token{
		AccessToken:  c.AccessToken,
		TokenType:    c.TokenType,
		RefreshToken: c.RefreshToken,
		Expiry:       c.Expiry,
	}
}

// sameTokens reports whether stored holds what the store was last seen to hold.
// A store that drops access tokens returns none.
func sameTokens(stored, last Credential) bool {
	return stored.RefreshToken == last.RefreshToken &&
		(stored.AccessToken == "" || stored.AccessToken == last.AccessToken)
}

// CredentialStore keeps credentials. It must be safe for concurrent use.
type CredentialStore interface {
	// Load returns ErrTokenNotFound when there is no credential under key.
	Load(ctx context.Context, key string) (Credential, error)
	Save(ctx context.Context, key string, c Credential) error
	Delete(ctx context.Context, key string) error
	// Lock excludes every other holder of key, in this process and in any other
	// that shares the store, until unlock. A holder that dies lets go.
	Lock(ctx context.Context, key string) (unlock func(), err error)
}

// A store that a writer can change without taking Lock implements these two, so
// that the comparison and the write are one step.
type conditionalSaver interface {
	saveIfUnchanged(ctx context.Context, key string, c, last Credential) (bool, error)
}

type conditionalDeleter interface {
	deleteIfUnchanged(ctx context.Context, key string, last Credential) error
}
