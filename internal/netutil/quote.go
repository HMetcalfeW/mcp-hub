package netutil

import (
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const quoted = `"(?:[^"\\]|\\.)*"`

var (
	// requestAddress is what an HTTP client puts in front of an error. After a
	// redirect it did not follow, this is the Location as the server wrote it.
	requestAddress = regexp.MustCompile(`\b((?:Get|Post|Put|Patch|Delete|Head|Options) )"((?:[^"\\]|\\.)*)": `)
	// origin is the scheme and host of an address, and the user info to leave out.
	origin = regexp.MustCompile(`^((?:[a-zA-Z][a-zA-Z0-9+.-]*:)?//)(?:[^/?#]*@)?([^/?#\\]*)`)
	// badHeader is net/textproto quoting a header line it cannot read.
	badHeader = regexp.MustCompile(`(malformed MIME header[a-z :]*): ` + quoted)
	// badLocation and badURL quote an address the server chose, and their reason
	// can quote a part of it again.
	badLocation = regexp.MustCompile(`failed to parse Location header ` + quoted +
		`(?:: parse ` + quoted + `: (?:[^":]|` + quoted + `)*)?`)
	badURL = regexp.MustCompile(`\bparse ` + quoted + `: (?:[^":]|` + quoted + `)*`)
	// badAnswer is net/http quoting the status line or a header of an answer.
	badAnswer = regexp.MustCompile(`(transport connection broken: [^"\n]*[^"\n \[])[ \[]+(?:` + quoted + `[ \]]?)+`)
)

// QuoteText cuts every request address in the text of an error down to scheme,
// host and port, as the rest of it can hold a secret. An address with no host
// is left out. It matches text because go-sdk drops the chain of some errors,
// so it is not for text a server wrote.
func QuoteText(text string) string {
	text = requestAddress.ReplaceAllStringFunc(text, func(found string) string {
		parts := requestAddress.FindStringSubmatch(found)
		kept := "(relative address)"
		if o := origin.FindStringSubmatch(parts[2]); o != nil {
			kept = o[1] + o[2]
		}
		return parts[1] + `"` + kept + `": `
	})
	text = badHeader.ReplaceAllString(text, "$1")
	text = badAnswer.ReplaceAllString(text, "$1")
	text = badLocation.ReplaceAllString(text, "failed to parse the Location header")
	return badURL.ReplaceAllString(text, "parse: not a valid URL")
}

// CutAddress cuts a server's own address, where a text repeats it, down to
// scheme, host and port. It searches for the text of the address, not for a
// pattern built from it, so no address can make it fail. An address with no
// query, no user info and only the usual path /mcp or /sse holds no key.
func CutAddress(text, address string) string {
	u, err := url.Parse(strings.TrimSpace(address))
	if err != nil || u.Host == "" {
		return text
	}
	path := strings.TrimRight(u.EscapedPath(), "/")
	plain := path == "" || path == "/mcp" || path == "/sse"
	if plain && u.RawQuery == "" && u.User == nil {
		return text
	}
	// A server may repeat the path as it is written, or decoded.
	paths := []string{path}
	if decoded := strings.TrimRight(u.Path, "/"); decoded != "" {
		paths = append(paths, decoded)
	}

	scheme := u.Scheme + "://"
	text = replaceEach(text, scheme+u.Host, func(at int) int {
		i := at + len(scheme)
		if !hasFold(text[at:], scheme) {
			return -1
		}
		authority := text[i:]
		if n := strings.IndexAny(authority, "/?#\" \t\n\f\r"); n >= 0 {
			authority = authority[:n]
		}
		i += strings.LastIndexByte(authority, '@') + 1
		if !hasFold(text[i:], u.Host) {
			return -1
		}
		i += len(u.Host)
		for _, p := range paths {
			after, found := strings.CutPrefix(text[i:], p)
			if !found {
				continue
			}
			end := len(text) - len(after)
			switch {
			case path == "" && u.User == nil:
				// Only the query tells this address from any other on its host.
				if strings.HasPrefix(strings.TrimPrefix(after, "/"), "?") {
					return addressEnd(text, end)
				}
			case manySegments(p):
				return addressEnd(text, end)
			case after != "" && strings.IndexByte("/?#", after[0]) >= 0:
				if further := addressEnd(text, end); further > end || !goesOn(after) {
					return further
				}
			case !goesOn(after):
				return end
			}
		}
		return -1
	})
	if !plain {
		text = replaceEach(text, "(relative address)", func(at int) int {
			// What stands before a path tells whether it is part of another address.
			before, _ := utf8.DecodeLastRuneInString(text[:at])
			if isWord(before) || strings.ContainsRune("-._~%+@/]", before) {
				return -1
			}
			for _, p := range paths {
				rest, found := strings.CutPrefix(text[at:], p)
				if !found {
					continue
				}
				if manySegments(p) {
					return addressEnd(text, at+len(p))
				}
				// One segment is a common word, so it has to stand alone.
				after := strings.TrimLeft(rest, "/")
				end := len(text) - len(after)
				if strings.HasPrefix(after, "?") {
					return addressEnd(text, end)
				}
				// A "<" after a slash can start a placeholder, as in /v1/<id>.
				if endsPhrase(after) && (after == rest || !strings.HasPrefix(after, "<") || strings.HasPrefix(after, "</")) {
					return end
				}
			}
			return -1
		})
	}
	if query := "?" + u.RawQuery; u.RawQuery != "" {
		text = replaceEach(text, "", func(at int) int {
			if after, found := strings.CutPrefix(text[at:], query); found && !goesOn(after) {
				return at + len(query)
			}
			return -1
		})
	}
	return text
}

// replaceEach puts with in place of each stretch of text that match finds:
// match gives the end of the stretch that starts at a position, or -1.
func replaceEach(text, with string, match func(at int) int) string {
	var out strings.Builder
	done := 0
	for at := 0; at < len(text); at++ {
		if end := match(at); end > at {
			out.WriteString(text[done:at] + with)
			done, at = end, end-1
		}
	}
	return out.String() + text[done:]
}

func hasFold(text, prefix string) bool {
	return len(text) >= len(prefix) && strings.EqualFold(text[:len(prefix)], prefix)
}

func manySegments(path string) bool { return strings.Count(path, "/") > 1 }

// addressEnd is where the address that reaches at ends: at a space or a quote,
// less the punctuation that ends a sentence or closes a bracket.
func addressEnd(text string, at int) int {
	rest := text[at:]
	if n := strings.IndexAny(rest, " \t\n\f\r\"<>`\\"); n >= 0 {
		rest = rest[:n]
	}
	return at + len(strings.TrimRight(rest, ".,;:!?)]}'"))
}

// endsPhrase says whether after ends what stands before it: it is the end, or
// begins with a space, a quote or punctuation that closes a phrase. A full
// stop, colon or exclamation mark does only if what follows it does too.
func endsPhrase(after string) bool {
	r, size := utf8.DecodeRuneInString(after)
	if r == '.' || r == ':' || r == '!' {
		return endsPhrase(after[size:])
	}
	return after == "" || unicode.IsSpace(r) || strings.ContainsRune("\"'`\\,;)]}<>", r)
}

// goesOn says whether after continues the host name or path segment before it.
// A full stop or colon does only when a letter or digit follows it.
func goesOn(after string) bool {
	r, size := utf8.DecodeRuneInString(after)
	if r == '.' || r == ':' {
		next, _ := utf8.DecodeRuneInString(after[size:])
		return isWord(next)
	}
	return isWord(r) || strings.ContainsRune("-_~%@", r)
}

func isWord(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }

// Reword is err with msg as its message, or err itself if that is its message.
func Reword(err error, msg string) error {
	if msg == err.Error() {
		return err
	}
	return &rewordedError{msg: msg, err: err}
}

type rewordedError struct {
	msg string
	err error
}

func (e *rewordedError) Error() string { return e.msg }
func (e *rewordedError) Unwrap() error { return e.err }
