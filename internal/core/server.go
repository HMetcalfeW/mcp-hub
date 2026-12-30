package core

import (
	"context"
	"errors"
	"net/http"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// Server is one server reached over HTTP: what a connection to it is made from
// and what its tool list is classified by.
type Server struct {
	// Spec is its name, its URL and the bounds on one connection. The
	// connection sets its RoundTripper.
	Spec      pool.UpstreamSpec
	Tokens    TokenSource       // nil sends none
	Transport http.RoundTripper // nil is a clone of http.DefaultTransport

	Tags             []string          // extra search words
	Accepted         map[string]string // tool name to the definition hash accepted as read-only
	TrustAnnotations bool
	Filter           servercfg.ToolFilter
	Tools            int // the most tools used of its list, hidden ones not counted
	DefinitionBytes  int // the most one tool definition may take
}

// Target is the tool of that name under s's settings. It has no Filter: the
// holder of s refuses hidden tools itself, by the settings then in force.
func (s Server) Target(name string) Target {
	t := Target{
		ID:               catalog.CanonicalToolID(s.Spec.Name, name),
		Server:           s.Spec.Name,
		Name:             name,
		TrustAnnotations: s.TrustAnnotations,
	}
	if hash, ok := s.Accepted[name]; ok {
		t.Overrides = []servercfg.ReadOnlyOverride{{Tool: name, DefinitionHash: hash}}
	}
	return t
}

// TokenSource supplies one server's access token. It is safe for concurrent use
// and does not panic.
type TokenSource interface {
	// Token is called for every request. An error means sign-in is required,
	// unless it is ErrLater or ctx has ended.
	Token(ctx context.Context) (string, error)
	// Rejected reports that the server refused token. When it returns nil and
	// the next Token differs, the request is sent once more.
	Rejected(ctx context.Context, token string, r Rejection) error
}

// Rejection is what the server said when it refused a token.
type Rejection struct {
	Status    int      // 401, or 403 with insufficient_scope
	Challenge []string // the WWW-Authenticate values
}

// ErrLater is in the error of a TokenSource that cannot give a token now, where
// signing in would not help.
var ErrLater = errors.New("no access token can be had now")
