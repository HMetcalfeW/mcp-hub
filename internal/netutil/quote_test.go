package netutil

import (
	"context"
	"errors"
	"net/url"
	"runtime/debug"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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
	const (
		key   = "k3y-0123456789abcdef"
		keyed = "http://host.test:8/p/" + key + "?k=K3y"
		one   = "https://host.test/" + key
	)
	for name, c := range map[string]struct {
		address string
		cut     map[string]string
		kept    []string
	}{
		"after its own host": {
			address: keyed,
			cut: map[string]string{
				"no page at " + keyed:                        "no page at http://host.test:8",
				"at https://host.test:8/p/" + key + ".":      "at https://host.test:8.",
				"at http://host.test/p/" + key:               "at http://host.test",
				"at ws://host.test:9999/p/" + key:            "at ws://host.test:9999",
				"at HTTP://Host.TEST:8/p/" + key + ": no":    "at HTTP://Host.TEST:8: no",
				"at //host.test/p/" + key + "/":              "at //host.test",
				"at http://host.test/p/" + key + "/x?y=1 no": "at http://host.test no",
				"at http://host.test/p/" + key + "tail":      "at http://host.test",
				keyed + " and " + keyed:                      "http://host.test:8 and http://host.test:8",
				keyed + "," + keyed:                          "http://host.test:8",
			},
			kept: []string{
				"http://other.test/p/" + key,
				"http://a.host.test/p/" + key,
				"http://host.test.example/p/" + key,
				"http://host.test:8/api/p/" + key,
				"http://host.test:x/p/" + key,
				"at host.test/p/" + key,
				"at http:/host.test/p/" + key,
			},
		},
		"after a character that is written quoted": {
			address: keyed,
			cut: map[string]string{
				`{"m":"no page:\n/p/` + key + `"}`:              `{"m":"no page:\n(relative address)"}`,
				`{"m":"GET\t/p/` + key + `\t200"}`:              `{"m":"GET\t(relative address)\t200"}`,
				`\a/p/` + key + ` \b/p/` + key:                  `\a(relative address) \b(relative address)`,
				`\f/p/` + key + ` \r/p/` + key + ` \v/p/` + key: `\f(relative address) \r(relative address) \v(relative address)`,
				`\x1b/p/` + key + ` \u001f/p/` + key:            `\x1b(relative address) \u001f(relative address)`,
				`\u200B/p/` + key + ` \U000e0001/p/` + key:      `\u200B(relative address) \U000e0001(relative address)`,
			},
			kept: []string{"n/p/" + key, "x1b/p/" + key, `\w/p/` + key, `\ncn/p/` + key},
		},
		"spaces around the address, and a slash after an escaped path": {
			address: " http://host.test/p%20q/" + key + "/ ",
			cut: map[string]string{
				"POST /p q/" + key + ": no":   "POST (relative address): no",
				"POST /p%20q/" + key + ": no": "POST (relative address): no",
			},
		},
		"the path alone": {
			address: keyed,
			cut: map[string]string{
				"/p/" + key:                                  "(relative address)",
				"POST /p/" + key + ": no route":              "POST (relative address): no route",
				"POST /p/" + key + "?other=1.":               "POST (relative address).",
				"POST /p/" + key + "/messages?s=1 gone":      "POST (relative address) gone",
				"/repos/p/" + key + " is not /p/" + key:      "/repos/p/" + key + " is not (relative address)",
				`"/p/` + key + `" '/p/` + key + `'`:          `"(relative address)" '(relative address)'`,
				"`/p/" + key + "` (/p/" + key + ")":          "`(relative address)` ((relative address))",
				"[/p/" + key + "] {/p/" + key + "}":          "[(relative address)] {(relative address)}",
				`{"m":"\"/p/` + key + `\""}`:                 `{"m":"\"(relative address)\""}`,
				"<pre>/p/" + key + "</pre>":                  "<pre>(relative address)</pre>",
				"“/p/" + key + "” ‘/p/" + key + "’":          "“(relative address)” ‘(relative address)’",
				"«/p/" + key + "»":                           "«(relative address)»",
				"/p/" + key + "… /p/" + key + "—no":          "(relative address)… (relative address)—no",
				"/p/" + key + "–no":                          "(relative address)–no",
				"/p/" + key + "\u00a0no\n/p/" + key:          "(relative address)\u00a0no\n(relative address)",
				"é /p/" + key + "! Why /p/" + key + "?":      "é (relative address)! Why (relative address)?",
				"It is /p/" + key + ". Or /p/" + key + "...": "It is (relative address). Or (relative address)...",
				"path=/p/" + key + ";url:/p/" + key:          "path=(relative address)",
				"[POST]/p/" + key + " (GET)/p/" + key:        "[POST](relative address) (GET)(relative address)",
				"找不到/p/" + key + "，请重试":                      "找不到(relative address)",
				"é/p/" + key + "é":                           "é(relative address)",
				"http://[::1]/p/" + key:                      "http://[::1](relative address)",
				"/p/" + key + "?x=é&k=K3y here":              "(relative address) here",
			},
			kept: []string{
				"/repos/p/" + key,
				"a/p/" + key + " 1/p/" + key,
				"./p/" + key + " -/p/" + key + " +/p/" + key + " @/p/" + key,
				"~/p/" + key + " %/p/" + key + " _/p/" + key + " //p/" + key,
				"/P/" + key,
			},
		},
		"one long segment": {
			address: one,
			cut: map[string]string{
				"at http://host.test:443/" + key: "at http://host.test:443",
				"no /" + key + "/sse":            "no (relative address)",
			},
		},
		"sixteen characters": {
			address: "http://h/0123456789abcdef/",
			cut:     map[string]string{"at http://h/0123456789abcdef": "at http://h"},
		},
		"fifteen characters": {address: "http://h/0123456789abcde", kept: []string{"at http://h/0123456789abcde"}},
		"fifteen characters in more bytes": {
			address: "http://h/ééééééééééééééé",
			kept:    []string{"at http://h/ééééééééééééééé and /%C3%A9%C3%A9"},
		},
		"two short segments": {
			address: "http://h/a/b",
			cut:     map[string]string{"in /a/b or http://h/a/b": "in (relative address) or http://h"},
			kept:    []string{"/etc/a/b"},
		},
		"a host as short as what stands before the path": {
			address: "http://h/a/b",
			kept:    []string{"h/a/b", "/h/a/b", "//hh/a/b"},
		},
		"a query with a quote": {
			address: "http://h/p/" + key + `?k=ab"K3y`,
			cut: map[string]string{
				"at http://h/p/" + key + `?k=ab"K3y: no`: "at http://h: no",
				"no /p/" + key + `?k=ab"K3y&x=1 here`:    "no (relative address) here",
			},
		},
		"an IPv6 host": {
			address: "http://[FE80::1]:8/" + key,
			cut: map[string]string{
				`Cannot reach "http://[fe80::1]:8/` + key + `".`: `Cannot reach "http://[fe80::1]:8".`,
				"at http://[fe80::1]/" + key:                     "at http://[fe80::1]",
				"at http://[fe80::2]/" + key:                     "at http://[fe80::2](relative address)",
			},
		},
		"escaped characters": {
			address: "http://h/long%20" + key,
			cut: map[string]string{
				"at http://h/long%20" + key: "at http://h",
				"at http://h/long " + key:   "at http://h",
				"no route /long " + key:     "no route (relative address)",
				"no route /long%20" + key:   "no route (relative address)",
			},
		},
		"a key in the query of the usual path": {
			address: "http://h/mcp?api_key=K3y",
			cut: map[string]string{
				"no page at http://h/mcp?api_key=K3y": "no page at http://h/mcp",
				"Cannot POST /mcp?api_key=K3y":        "Cannot POST /mcp",
				"no /other?api_key=K3y&x=1 here":      "no /other here",
				`"?api_key=K3y".`:                     `"".`,
			},
			kept: []string{"Cannot POST /mcp", "?api_key=other", "api_key=K3y"},
		},
		"a key in the query alone": {
			address: "http://h?k=K3y",
			cut:     map[string]string{"at http://h?k=K3y and http://h/?k=K3y&x": "at http://h and http://h/"},
			kept:    []string{"http://h/help", "http://h:8"},
		},
		"a path that is not UTF-8": {
			address: "http://h/caf%E9/" + key,
			cut: map[string]string{
				"at http://h/caf%E9/" + key: "at http://h",
				"no /caf\xe9/" + key:        "no (relative address)",
			},
			kept: []string{"no /caf\ufffd/" + key},
		},
		"a host and a query that are not UTF-8": {
			address: "http://h%E9/" + key + "?k=\xe9",
			cut:     map[string]string{"at http://h\xe9/" + key + " and ?k=\xe9": "at http://h\xe9 and "},
		},
		// Such an address holds nothing to cut.
		"no address": {address: "", kept: []string{"see http://h/mcp"}},
		"not one":    {address: "%zz", kept: []string{"see %zz"}},
		"no host":    {address: "/p/" + key, kept: []string{"see /p/" + key}},
		"the root":   {address: "http://h/", kept: []string{"see http://h/mcp and http://h/help"}},
		"/mcp":       {address: "http://h/mcp", kept: []string{"see http://h/mcp/x and /mcp"}},
		"/sse/":      {address: "http://h/sse/", kept: []string{"see http://h/sse/x and /sse"}},
		"/v1":        {address: "http://h/v1", kept: []string{"see http://h/v1, /v1 and /v1..."}},
		"/github": {
			address: "http://h/github",
			kept:    []string{"see http://h/github/connect?x=1", "https://login.test/oauth/github/authorize"},
		},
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
		"http://h/caf%E9/mcp", "http://h%E9/a/b?c", "http://h/\xff\xfe/?\xc3", "http://u@h:8/0123456789abcdef?\x80",
		"http://h/%2F/%2F", "//[::1]/(?i)[/x", "http://h/a/b?k", "http://h/0123456789abcdef",
	} {
		f.Add("at http://h/a/b?c \"", address)
	}
	f.Add("0", "//0//0\xd8#\xd80") // What stands on both sides of a cut can read as the path.
	f.Fuzz(func(t *testing.T, text, address string) {
		u, err := url.Parse(strings.TrimSpace(address))
		if err != nil || u.Host == "" {
			assert.Equal(t, text, CutAddress(text, address))
			return
		}
		path := strings.TrimRight(u.EscapedPath(), "/")
		for _, in := range []string{text, address, path + text, "//" + u.Host + path + text} {
			got := CutAddress(in, address)
			assert.Equal(t, got, CutAddress(got, address), "twice: %q", in)
			segment := strings.TrimPrefix(strings.TrimRight(u.Path, "/"), "/")
			if utf8.RuneCountInString(segment) < shortPath && strings.Count(path, "/") < 2 {
				continue // It may hold nothing to hide.
			}
			assert.False(t, strings.HasPrefix(got, path), "at the start: %q", got)
			assert.NotContains(t, got, "//"+u.Host+path, "after the host")
		}
	})
}

// A server decides how long its error is, and a stack that overflows ends the
// daemon. Nor may the time grow faster than the text.
func TestCutAddressOfAVeryLongText(t *testing.T) {
	old := debug.SetMaxStack(1 << 20)
	t.Cleanup(func() { debug.SetMaxStack(old) })

	const path, size = "/p/k3y-0123456789abcdef", 16 << 20
	of := func(part string) string { return strings.Repeat(part, size/len(part)) }
	for name, text := range map[string]string{
		"dots":               path + of("."),
		"slashes":            path + of("/"),
		"the path":           of(path),
		"the path, kept":     of("x" + path),
		"the path, cut":      of(path + " "),
		"after a line end":   of(`\n` + path),
		"the host":           of("//h"),
		"the host, cut":      of("//h:8" + path + " "),
		"digits and path":    of("1") + path,
		"closing marks":      of("?"),
		"closing marks, cut": path + of("?)"),
	} {
		for _, address := range []string{"http://h/v1", "http://h" + path + "?k=1", "http://h/a/a/a/a/a/a/a/a", "http://h/mcp??", "http://h/mcp?)"} {
			done := make(chan struct{})
			go func() {
				defer close(done)
				CutAddress(text, address)
			}()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Fatalf("%s, %s: still cutting", name, address)
			}
		}
	}
}

func TestReword(t *testing.T) {
	plain := errors.New("plain")
	assert.Same(t, plain, Reword(plain, "plain"))

	reworded := Reword(context.Canceled, "gone")
	require.EqualError(t, reworded, "gone")
	require.ErrorIs(t, reworded, context.Canceled)
}
