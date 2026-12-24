package netutil

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuoteText(t *testing.T) {
	for in, want := range map[string]string{
		`Get "https://host:8/K3y?k=K3y": EOF`:                         `Get "https://host:8": EOF`,
		`call: Post "http://u:K3y@host/a": EOF: rejected`:             `call: Post "http://host": EOF: rejected`,
		`Delete "http://[::1]:8?k=\"K3y\"": EOF`:                      `Delete "http://[::1]:8": EOF`,
		`Put "http://host": EOF; Head "http://h/K3y": no`:             `Put "http://host": EOF; Head "http://h": no`,
		`missing endpoint: parse "/K3y%zz": invalid URL escape "%zz"`: `missing endpoint: parse: not a valid URL`,
		`Post "http://h/K3y": failed to parse Location header "/K3y%zz": parse "/K3y%zz": ` +
			`invalid URL escape "%zz": rejected`: `Post "http://h": failed to parse the Location header: rejected`,
		`Post "/K3y?k=K3y": stopped after 10 redirects`: `Post "(relative address)": stopped after 10 redirects`,
		`Get "//u:K3y@host/K3y": redirect not followed`: `Get "//host": redirect not followed`,
		`nothing to "cut": here`:                        `nothing to "cut": here`,
	} {
		assert.Equal(t, want, QuoteText(in), in)
	}
}

func TestQuoteOrigin(t *testing.T) {
	require.NoError(t, QuoteOrigin(nil))
	plain := errors.New("plain")
	assert.Same(t, plain, QuoteOrigin(plain))

	clean := QuoteOrigin(&url.Error{Op: "Get", URL: "http://h/K3y", Err: context.Canceled})
	require.EqualError(t, clean, `Get "http://h": context canceled`)
	require.ErrorIs(t, clean, context.Canceled)
	var sent *url.Error
	require.ErrorAs(t, clean, &sent)
}
