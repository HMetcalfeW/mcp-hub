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
// scheme, host and port. Only the address as a whole is matched, so that other
// addresses and file names that share a part of it stay as they are. An address
// with no query, no user info and only the usual path /mcp or /sse holds no key.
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
	paths := "(?:" + regexp.QuoteMeta(path) + "|" + regexp.QuoteMeta(strings.TrimRight(u.Path, "/")) + ")"

	after := `([/?#]` + rest + `)?`
	if path == "" && u.User == nil {
		// Only the query tells this address from any other on its host.
		after = `(/?\?` + rest + `)`
	}
	whole := `(?i:` + regexp.QuoteMeta(u.Scheme) + `://)(?:[^/?#\s"]*@)?(?i:` + regexp.QuoteMeta(u.Host) + `)`
	text = replaceAlone(text, whole+paths+after, "", u.Scheme+"://"+u.Host)
	if !plain {
		// What stands before a path tells whether it is part of another address.
		text = replaceAlone(text, paths+`/*(\?`+rest+`)?`, "-._~%+@/]", "(relative address)")
	}
	if u.RawQuery != "" {
		text = replaceAlone(text, `\?`+regexp.QuoteMeta(u.RawQuery), "", "")
	}
	return text
}

// rest is what can follow in an address, up to a space or a quote.
const rest = "[^\\s\"<>`\\\\]*"

// replaceAlone puts with in place of each match of pattern that does not go on
// into a longer word, and has no letter, digit or one of joined before it. The
// group of pattern, if it matched, took all that followed, and gives back the
// punctuation that ends a sentence or closes a bracket.
func replaceAlone(text, pattern, joined, with string) string {
	var out strings.Builder
	done := 0
	for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatchIndex(text, -1) {
		start, end := m[0], m[1]
		if joined != "" {
			before, _ := utf8.DecodeLastRuneInString(text[:start])
			if isWord(before) || strings.ContainsRune(joined, before) {
				continue
			}
		}
		if len(m) > 2 && m[2] >= 0 {
			end = m[2] + len(strings.TrimRight(text[m[2]:end], ".,;:!?)]}'"))
		}
		if (len(m) <= 2 || m[2] < 0 || end == m[2]) && goesOn(text[end:]) {
			continue
		}
		out.WriteString(text[done:start] + with)
		done = end
	}
	return out.String() + text[done:]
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
