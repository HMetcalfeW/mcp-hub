package hub

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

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

// causeOf classifies a failure from the error that came back, the error of the
// round trip under it and the HTTP status of its answer; both may be zero. It
// returns the status too.
func causeOf(err, wire error, status int) (Cause, int) {
	all := errors.Join(err, wire)
	var (
		dns     *net.DNSError
		op      *net.OpError
		timeout net.Error
		cert    *tls.CertificateVerificationError
		record  tls.RecordHeaderError
	)
	isOp := errors.As(all, &op)
	switch {
	case errors.Is(all, pool.ErrResponseTooLarge):
		return CauseTooLarge, status
	case errors.Is(all, auth.ErrAuthRequired) || status == http.StatusUnauthorized:
		return CauseSignIn, status
	case errors.Is(all, auth.ErrForbidden) || status == http.StatusForbidden:
		return CauseForbidden, status
	case errors.As(all, &dns):
		return CauseDNS, status
	case errors.As(all, &cert), errors.As(all, &record), isOp && (op.Op == "remote error" || op.Op == "local error"):
		return CauseTLS, status
	case errors.Is(all, context.DeadlineExceeded), errors.As(all, &timeout) && timeout.Timeout():
		return CauseTimeout, status
	case isOp && op.Op == "dial":
		return CauseUnreachable, status
	case status >= http.StatusMultipleChoices:
		return CauseHTTP, status
	case status >= http.StatusOK:
		return CauseProtocol, status
	default:
		return CauseNetwork, status
	}
}
