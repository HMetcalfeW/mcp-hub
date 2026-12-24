package netutil

import "regexp"

const quoted = `"(?:[^"\\]|\\.)*"`

var (
	// requestAddress is what an HTTP client puts in front of an error. After a
	// redirect it did not follow, this is the Location as the server wrote it.
	requestAddress = regexp.MustCompile(`\b((?:Get|Post|Put|Patch|Delete|Head|Options) )"((?:[^"\\]|\\.)*)": `)
	// origin is the scheme and host of an address, and the user info to leave out.
	origin = regexp.MustCompile(`^((?:[a-zA-Z][a-zA-Z0-9+.-]*:)?//)(?:[^/?#@]*@)?([^/?#\\]*)`)
	// badLocation and badURL quote an address the server chose, and their reason
	// can quote a part of it again.
	badLocation = regexp.MustCompile(`failed to parse Location header ` + quoted +
		`(?:: parse ` + quoted + `: (?:[^":]|` + quoted + `)*)?`)
	badURL = regexp.MustCompile(`\bparse ` + quoted + `: (?:[^":]|` + quoted + `)*`)
)

// QuoteText cuts every request address in the text of an error down to scheme,
// host and port, as the rest of it can hold a secret. An address with no host
// is left out. It matches text because go-sdk drops the chain of some errors.
func QuoteText(text string) string {
	text = requestAddress.ReplaceAllStringFunc(text, func(found string) string {
		parts := requestAddress.FindStringSubmatch(found)
		kept := "(relative address)"
		if o := origin.FindStringSubmatch(parts[2]); o != nil {
			kept = o[1] + o[2]
		}
		return parts[1] + `"` + kept + `": `
	})
	text = badLocation.ReplaceAllString(text, "failed to parse the Location header")
	return badURL.ReplaceAllString(text, "parse: not a valid URL")
}

// QuoteOrigin is err with QuoteText applied to its message. errors.Is and
// errors.As see through it.
func QuoteOrigin(err error) error {
	if err == nil {
		return nil
	}
	return Reword(err, QuoteText(err.Error()))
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
