package netutil

import (
	"context"
	"errors"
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
		`Post "/K3y?k=K3y": stopped after 10 redirects`:                         `Post "(relative address)": stopped after 10 redirects`,
		`Get "//u:K3y@host/K3y": redirect not followed`:                         `Get "//host": redirect not followed`,
		`Get "http://u:K3y@K3y@host/a": EOF`:                                    `Get "http://host": EOF`,
		`x: malformed MIME header line: "Location: http://h/K3y\x01": rejected`: `x: malformed MIME header line: rejected`,
		`nothing to "cut": here`:                                                `nothing to "cut": here`,
	} {
		assert.Equal(t, want, QuoteText(in), in)
	}
}

func TestCutAddress(t *testing.T) {
	const keyed = "http://h:8/p-K3y/mcp?k=K3y"
	for in, want := range map[string]string{
		"no page at " + keyed:                   "no page at http://h:8",
		`resource "` + keyed + `" is not there`: `resource "http://h:8" is not there`,
		"Cannot POST /p-K3y/mcp?k=K3y":          "Cannot POST (relative address)",
		"Cannot POST /p-K3y/mcp":                "Cannot POST (relative address)",
		`issuer URL "http://h:8?k=K3y"`:         `issuer URL "http://h:8"`,
	} {
		assert.Equal(t, want, CutAddress(in, keyed), in)
	}
	// Such an address holds nothing to cut.
	for _, address := range []string{"", "%zz", "http://h/", "http://h/mcp", "http://h/sse/"} {
		const text = "see http://h/mcp and http://h/help"
		assert.Equal(t, text, CutAddress(text, address), address)
	}
}

func TestReword(t *testing.T) {
	plain := errors.New("plain")
	assert.Same(t, plain, Reword(plain, "plain"))

	reworded := Reword(context.Canceled, "gone")
	require.EqualError(t, reworded, "gone")
	require.ErrorIs(t, reworded, context.Canceled)
}
