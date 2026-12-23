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
	secretive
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

// secretive is embedded in every type that holds a token, a code or a client
// secret. fmt and slog then print none of the value's fields.
type secretive struct{}

const hidden = "{redacted}"

// Format implements fmt.Formatter for every verb.
func (secretive) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, hidden) }

// LogValue implements slog.LogValuer.
func (secretive) LogValue() slog.Value { return slog.StringValue(hidden) }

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
//
// The context of a call ends the wait: 30 seconds for Lock and the Load after
// it, 10 seconds for Save and Delete. A store that asks the person before it
// answers is asked again by every later try: a failed Save is tried again after
// 1 second, doubling to 1 minute, for as long as the process runs, and a failed
// Load or Lock at the next request.
type CredentialStore interface {
	// Load returns ErrTokenNotFound when there is no credential under key.
	Load(ctx context.Context, key string) (Credential, error)
	Save(ctx context.Context, key string, c Credential) error
	Delete(ctx context.Context, key string) error
	// Lock excludes every other holder of key, in this process and in any other
	// that shares the store, until unlock. A holder that dies lets go. The
	// context bounds the wait only: the lock is held for as long as a refreshed
	// token waits to be saved. A store that only one process uses can return a
	// function that does nothing.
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
