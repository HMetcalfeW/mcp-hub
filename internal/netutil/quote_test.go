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
		`Post "/K3y?k=K3y": stopped after 10 redirects`:                                                      `Post "(relative address)": stopped after 10 redirects`,
		`Get "//u:K3y@host/K3y": redirect not followed`:                                                      `Get "//host": redirect not followed`,
		`Get "http://u:K3y@K3y@host/a": EOF`:                                                                 `Get "http://host": EOF`,
		`x: malformed MIME header line: "Location: http://h/K3y\x01": rejected`:                              `x: malformed MIME header line: rejected`,
		`Post "http://h": net/http: HTTP/1.x transport connection broken: bad Content-Length "/K3y?sid=K3y"`: `Post "http://h": net/http: HTTP/1.x transport connection broken: bad Content-Length`,
		`transport connection broken: unsupported transfer encoding: "/K3y\"": x`:                            `transport connection broken: unsupported transfer encoding:: x`,
		`transport connection broken: too many transfer encodings: ["/K3y" "K3y"]`:                           `transport connection broken: too many transfer encodings:`,
		`nothing to "cut": here`:                                                                             `nothing to "cut": here`,
	} {
		assert.Equal(t, want, QuoteText(in), in)
	}
}

func TestCutAddress(t *testing.T) {
	const keyed = "http://h:8/p-K3y/mcp?k=K3y"
	for name, c := range map[string]struct {
		address string
		cut     map[string]string
		kept    []string
	}{
		"a key in the path and the query": {
			address: keyed,
			cut: map[string]string{
				"no page at " + keyed:                            "no page at http://h:8",
				`resource "` + keyed + `" is not there`:          `resource "http://h:8" is not there`,
				"at http://h:8/p-K3y/mcp/connect?x=K3y now":      "at http://h:8 now",
				"at HTTP://H:8/p-K3y/mcp.":                       "at http://h:8.",
				"(see " + keyed + "), then " + keyed + ".":       "(see http://h:8), then http://h:8.",
				keyed + "," + keyed:                              "http://h:8",
				"<" + keyed + ">: gone":                          "<http://h:8>: gone",
				"at http://u:K3y@h:8/p-K3y/mcp":                  "at http://h:8",
				"Cannot POST /p-K3y/mcp?k=K3y":                   "Cannot POST (relative address)",
				"Cannot POST /p-K3y/mcp?other=K3y.":              "Cannot POST (relative address).",
				"Cannot POST /p-K3y/mcp":                         "Cannot POST (relative address)",
				"Cannot POST /p-K3y/mcp/: no route":              "Cannot POST (relative address): no route",
				"path=/p-K3y/mcp, or '/p-K3y/mcp'":               "path=(relative address), or '(relative address)'",
				"[/p-K3y/mcp]":                                   "[(relative address)]",
				"no /other?k=K3y here":                           "no /other here",
				"no /p-K3y/mcp/messages?x=1 here":                "no (relative address) here",
				"no /p-K3y/mcp_ or /p-K3y/mcp%20.":               "no (relative address) or (relative address).",
				"/p-K3y/mcp-tools /p-K3y/mcp.json":               "(relative address) (relative address)",
				"/p-K3y/mcp//tools/{id}":                         "(relative address)}",
				"http://h:8/p-K3y/mcp_ and " + keyed + "%20":     "http://h:8 and http://h:8",
				"no /other?k=K3y&x=1 here":                       "no /other&x=1 here",
				`issuer URL "http://h:8/p-K3y/mcp?k=K3y" is bad`: `issuer URL "http://h:8" is bad`,
			},
			kept: []string{
				"http://h:80/p-K3y/mcpx",
				"/repos/p-K3y/mcp",
				"https://other.test/p-K3y/mcp",
				"./p-K3y/mcp -/p-K3y/mcp +/p-K3y/mcp @/p-K3y/mcp ~/p-K3y/mcp %/p-K3y/mcp _/p-K3y/mcp",
				"http://[::1]/p-K3y/mcp",
				"?k=K3yz",
			},
		},
		"a path that is a word": {
			address: "http://host/github",
			cut: map[string]string{
				"http://host/github/connect?x=1": "http://host",
				"Cannot GET /github?x=1":         "Cannot GET (relative address)",
			},
			kept: []string{
				"https://api.test/repos/github/hub", "/srv/github/x", "http://host/githubx",
				"https://login.test/oauth/github/authorize", "http://host.test/github2",
			},
		},
		"a short path": {
			address: "http://127.0.0.1:38211/v1",
			cut: map[string]string{
				"POST /v1: no":                 "POST (relative address): no",
				"/v1, /v1/; (/v1) [/v1]!":      "(relative address), (relative address); ((relative address)) [(relative address)]!",
				"/v1\n'/v1' `/v1` \\\"/v1\\\"": "(relative address)\n'(relative address)' `(relative address)` \\\"(relative address)\\\"",
				"<pre>POST /v1</pre> /v1<br>":  "<pre>POST (relative address)</pre> (relative address)<br>",
				"Is it /v1? Or /v1...":         "Is it (relative address)? Or (relative address)...",
				"/v1/?x=1":                     "(relative address)",
			},
			kept: []string{
				"http://127.0.0.1:38211/v1beta/models", "http://127.0.0.1:3821/v1beta", "/v1.2", "/etc/v1x",
				"/v1/{id} /v1/$id /v1/<id> /v1/* /v1/users",
				"/v1:batch /v1_x /v1~x /v1%20 /v1@x /v1-x /v1+x /v1=x",
				"http://127.0.0.1:38211/v1:batch http://127.0.0.1:38211/v1_ http://127.0.0.1:38211/v1~",
				"http://127.0.0.1:38211/v1% http://127.0.0.1:38211/v1@ http://127.0.0.1:38211/v1-x",
			},
		},
		"one letter": {address: "http://h/a/", cut: map[string]string{"in /a or /a/": "in (relative address) or (relative address)"}, kept: []string{"/etc/apps", "and/a", "/a/*", "/a/b"}},
		"an IPv6 host": {
			address: "http://[::1]:8/K3y",
			cut:     map[string]string{`Cannot reach "http://[::1]:8/K3y".`: `Cannot reach "http://[::1]:8".`},
			kept:    []string{"http://[::1]:80/other"},
		},
		"escaped characters": {
			address: "http://h/K3y%20a",
			cut: map[string]string{
				"at http://h/K3y%20a": "at http://h",
				"no route /K3y a":     "no route (relative address)",
				"no route /K3y%20a":   "no route (relative address)",
			},
		},
		// An echoed query is cut also where the path holds no key.
		"a key in the query of the usual path": {
			address: "http://h/mcp?api_key=K3y",
			cut: map[string]string{
				"no page at http://h/mcp?api_key=K3y": "no page at http://h",
				"Cannot POST /mcp?api_key=K3y":        "Cannot POST /mcp",
			},
			kept: []string{"Cannot POST /mcp"},
		},
		"a key in the query alone": {
			address: "http://h?k=K3y",
			cut:     map[string]string{"at http://h?k=K3y and http://h/?k=K3y&x": "at http://h and http://h"},
			kept:    []string{"http://h/help", "http://h:8"},
		},
		"a path that is not UTF-8": {
			address: "http://h/caf%E9/mcp",
			cut: map[string]string{
				"at http://h/caf%E9/mcp": "at http://h",
				"no /caf\xe9/mcp":        "no (relative address)",
			},
			kept: []string{"no /caf\ufffd/mcp"},
		},
		"a host and a query that are not UTF-8": {
			address: "http://h%E9/K3y?k=\xe9",
			cut:     map[string]string{"at http://h\xe9/K3y and ?k=\xe9": "at http://h\xe9 and "},
		},
		// Such an address holds nothing to cut.
		"no address": {address: "", kept: []string{"see http://h/mcp"}},
		"not one":    {address: "%zz", kept: []string{"see %zz"}},
		"the root":   {address: "http://h/", kept: []string{"see http://h/mcp and http://h/help"}},
		"/mcp":       {address: "http://h/mcp", kept: []string{"see http://h/mcp/x and /mcp"}},
		"/sse/":      {address: "http://h/sse/", kept: []string{"see http://h/sse/x and /sse"}},
	} {
		t.Run(name, func(t *testing.T) {
			for in, want := range c.cut {
				got := CutAddress(in, c.address)
				assert.Equal(t, want, got, in)
				assert.Equal(t, want, CutAddress(got, c.address), "again: %s", in)
			}
			for _, text := range c.kept {
				assert.Equal(t, text, CutAddress(text, c.address))
			}
		})
	}
}

// An address can hold any bytes, also once it is decoded.
func FuzzCutAddress(f *testing.F) {
	for _, address := range []string{
		"http://h/caf%E9/mcp", "http://h%E9/a?b", "http://h/\xff\xfe?\xc3", "http://u@h?\x80", "http://h/%2F", "//h/(?i)[",
	} {
		f.Add("at http://h/a?b", address)
	}
	f.Fuzz(func(t *testing.T, text, address string) {
		assert.NotPanics(t, func() {
			CutAddress(text, address)
			CutAddress(address+" "+text, address)
		})
	})
}

func TestReword(t *testing.T) {
	plain := errors.New("plain")
	assert.Same(t, plain, Reword(plain, "plain"))

	reworded := Reword(context.Canceled, "gone")
	require.EqualError(t, reworded, "gone")
	require.ErrorIs(t, reworded, context.Canceled)
}
