package hub

import "github.com/HMetcalfeW/mcp-hub/internal/failure"

// Cause is why a server could not be used, for a program to group failures by.
type Cause string

// The causes.
const (
	CauseDNS         Cause = "dns"         // its host name does not resolve
	CauseUnreachable Cause = "unreachable" // no connection could be made
	CauseTLS         Cause = "tls"         // the TLS handshake or certificate
	CauseTimeout     Cause = "timeout"     // no answer in time
	CauseNetwork     Cause = "network"     // the connection failed in another way
	CauseHTTP        Cause = "http"        // an HTTP status that is not success
	CauseProtocol    Cause = "protocol"    // an answer that is not MCP, or an error to initialize or list
	CauseTooLarge    Cause = "too_large"   // an answer over Limits.ResponseBytes
	CauseSignIn      Cause = "sign_in"     // a token is missing or refused
	CauseForbidden   Cause = "forbidden"   // the account may not use it
	CauseClosed      Cause = "closed"      // the hub or SetServers closed the connection
)

// causeOf is failure.CauseOf in this package's type.
func causeOf(err, wire error, status int) (Cause, int) {
	cause, status := failure.CauseOf(err, wire, status)
	return Cause(cause), status
}
