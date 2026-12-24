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

// shortPath is how long the only segment of a path has to be to be taken for
// a key. Real keys are longer, and short names, such as /v1 or /github, are
// common words that stand in other text.
const shortPath = 16

// CutAddress cuts a server's own path and query out of a text that repeats
// them. It searches for their text, not for a pattern built from them, so no
// address can make it fail.
//
// A path of one segment shorter than shortPath is left alone. Any other is cut,
// with all that follows it, where it stands after the server's host name, on
// any port and with any scheme, or where no other address can hold it. The
// query is cut wherever it stands.
func CutAddress(text, address string) string {
	u, err := url.Parse(strings.TrimSpace(address))
	if err != nil || u.Host == "" {
		return text
	}
	// Before the path, whose cut takes a query only as far as an address can go.
	if u.RawQuery != "" {
		text = cutEach(text, "?"+u.RawQuery, func(string) (string, bool) { return "", true })
	}
	// A server may repeat the path as it is written, or decoded.
	written := strings.TrimRight(u.EscapedPath(), "/")
	decoded := strings.TrimRight(u.Path, "/")
	if strings.Count(written, "/") > 1 || utf8.RuneCountInString(strings.TrimPrefix(decoded, "/")) >= shortPath {
		host := strings.TrimSuffix(u.Host, ":"+u.Port())
		instead := func(before string) (string, bool) {
			if afterHost(before, host) {
				return "", true
			}
			return "(relative address)", before == "" || !strings.Contains(inAddress, before[len(before)-1:]) || endsInEscape(before)
		}
		text = cutEach(text, written, instead)
		text = cutEach(text, decoded, instead)
	}
	return text
}

// inAddress is what makes a path that follows it part of another address.
const inAddress = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~%+@/"

// anEscape is a character as Go and JSON quote it, such as a line break.
var anEscape = regexp.MustCompile(`\\([abfnrtv]|x[0-9a-f]{2}|u[0-9a-fA-F]{4}|U[0-9a-f]{8})$`)

// endsInEscape says whether the letter or digit at the end of before is not
// part of an address, but of a quoted character.
func endsInEscape(before string) bool {
	return anEscape.MatchString(before[max(0, len(before)-len(`\U00000000`)):])
}

// afterHost says whether before ends in "//" and host, with or without a port.
func afterHost(before, host string) bool {
	if name, found := strings.CutSuffix(strings.TrimRight(before, "0123456789"), ":"); found {
		before = name
	}
	n := len(before) - len(host)
	return n >= 2 && before[n-2:n] == "//" && strings.EqualFold(before[n:], host)
}

// cutEach looks for each place where find stands in text, and asks instead,
// with the text before it, what to put there. If it is to be cut, that takes
// the place of find and of the rest of the address it starts.
func cutEach(text, find string, instead func(before string) (string, bool)) string {
	if find == "" {
		return text
	}
	var out strings.Builder
	done := 0
	// Where the address cut last ends, without and with its closing marks. What stands in those marks ends
	// there too, so no part of a text is searched for an end twice.
	end, closed := 0, 0
	for from := 0; ; {
		i := strings.Index(text[from:], find)
		if i < 0 {
			return out.String() + text[done:]
		}
		at := from + i
		with, cut := instead(text[:at])
		if !cut {
			from = at + 1
			continue
		}
		out.WriteString(text[done:at])
		out.WriteString(with)
		done = at + len(find)
		if done > closed {
			end, closed = addressEnd(text, done)
		}
		done = max(done, end)
		from = done
	}
}

// addressEnd is where the address that reaches at ends: at a space, a quote or
// another mark that no address is written with. end leaves out the
// punctuation that ends a sentence or closes a bracket, and closed does not.
func addressEnd(text string, at int) (end, closed int) {
	rest := text[at:]
	if n := strings.IndexFunc(rest, endsAddress); n >= 0 {
		rest = rest[:n]
	}
	return at + len(strings.TrimRight(rest, ".,;:!?)]}'")), at + len(rest)
}

func endsAddress(r rune) bool {
	return unicode.IsSpace(r) || strings.ContainsRune("\"<>`\\“”‘’«»…—–", r)
}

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
