package auth

import (
	"bytes"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"golang.org/x/oauth2"
)

func TestNoTypeThatHoldsASecretPrintsIt(t *testing.T) {
	t.Parallel()
	const secret = "SECRET-value"
	cred := Credential{RefreshToken: secret, AccessToken: secret, ClientSecret: secret}
	record := TokenRecord{Token: &oauth2.Token{AccessToken: secret, RefreshToken: secret}, ClientSecret: secret}
	source := &StoredTokens{refresher: &Refresher{state: &credentialState{cred: cred}}}
	values := []any{
		cred, &cred,
		record, &record,
		source, *source,
		&seed{cred: cred},
		&credentialState{cred: cred, stored: cred, dead: [2]string{secret, secret}},
		tokenStoreFile{Tokens: map[string]TokenRecord{"srv": record}},
		LoginOptions{ClientSecret: secret}, &LoginOptions{ClientSecret: secret},
		&resolvedLoginOpts{clientSecret: secret},
		callbackPayload{code: secret},
		&spendOnceRoundTripper{body: []byte(secret)},
	}
	for _, value := range values {
		var log bytes.Buffer
		slog.New(slog.NewJSONHandler(&log, nil)).Info("x", "v", value)
		slog.New(slog.NewTextHandler(&log, nil)).Info("x", "v", value)
		printed := log.String() + fmt.Sprintf("%v %+v %#v %s %q %x", value, value, value, value, value, value)
		assert.NotContains(t, printed, "SECRET", "%T", value)
		assert.NotContains(t, printed, fmt.Sprintf("%x", "SECRET"), "%T", value)
		assert.NotContains(t, printed, "83 69 67 82 69 84", "%T as bytes", value)
	}
}
