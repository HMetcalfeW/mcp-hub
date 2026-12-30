package hub

import (
	"context"
	"net/http"
	"time"
)

// Server is one MCP server reached over HTTP.
type Server struct {
	Name             string            // letters, digits, ".", "_", "-"; at most 64; no "__" or final "_"
	URL              string            // https, or http to a loopback host
	Tags             []string          // extra search words
	Tokens           TokenSource       // nil sends none; pass the same value to keep the connection
	Transport        http.RoundTripper // nil is a clone of http.DefaultTransport; it sees the token
	Accepted         map[string]string // tool name to the Hash a person accepted as read-only
	TrustAnnotations bool              // believe what the server says in its tools' favour
	Limits           Limits            // a non-zero field overrides Options.Limits
	// OnlyTools and HideTools remove tools: they are not searched or listed, and
	// a call is ErrHiddenTool. A pattern is a tool name, in which "*" stands for
	// any run of characters; nothing else is special, and letter case counts.
	OnlyTools []string // nil is every tool; empty is refused
	HideTools []string // wins over OnlyTools
}

// TokenSource supplies one server's access token. It must be safe for
// concurrent use. Later versions may look for further methods by type
// assertion; an implementation may add them and never has to.
type TokenSource interface {
	// Token is called for every request, so it answers from memory. An error
	// means sign-in is required, unless it wraps ErrUnavailable or ctx has ended.
	Token(ctx context.Context) (string, error)
	// Rejected reports that the server refused token. When it returns nil and
	// the next Token differs, the hub sends the request once more.
	Rejected(ctx context.Context, token string, r Rejection) error
}

// Rejection is what the server said when it refused a token.
type Rejection struct {
	Status    int      // 401, or 403 with insufficient_scope
	Challenge []string // the WWW-Authenticate values
}

// State is a server's connection state.
type State string

// The states.
const (
	StateIdle           State = "idle" // not connected
	StateReady          State = "ready"
	StateSignInRequired State = "sign_in_required"
	StateUnavailable    State = "unavailable"
)

// ServerInfo is what a server says it is, cut to 128 bytes each.
type ServerInfo struct{ Name, Version string }

// ServerStatus is one server now.
type ServerStatus struct {
	Name       string
	State      State
	Reason     string // the hub's own words, never the server's
	Cause      Cause  // empty when nothing failed
	HTTPStatus int    // of the failing answer, where there was one
	Tools      int    // those not hidden
	Hidden     int    // listed, and removed by OnlyTools or HideTools
	// Unmatched are the OnlyTools and HideTools patterns that match no tool of
	// the list: a misspelt one hides nothing.
	Unmatched []string
	// OverLimit is how many more tools the server lists than Limits.Tools,
	// hidden ones not counted. The hub stops reading at ten times the limit.
	OverLimit       int
	Unusable        int       // left out: no name of its own, or a definition that cannot be read
	Listed          time.Time // when the tool list was last read
	NextTry         time.Time // when an unavailable server is tried again
	ProtocolVersion string    // agreed with the server
	ServerInfo      ServerInfo
}

// Status reports every server, ordered by name, without touching the network.
func (h *Hub) Status() []ServerStatus {
	var out []ServerStatus
	for _, s := range h.inScope(nil) {
		out = append(out, s.status())
	}
	return out
}

func (s *server) status() ServerStatus { return serverStatus(s.link.Status()) }
