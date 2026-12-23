package engine

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// CauseOf sorts a failure by the error, else by wire, the failure of the last
// HTTP request, and by status, that of its answer. Both may be unset. The words
// are those of hub.Cause.
func CauseOf(err, wire error, status int) (string, int) {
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
		return "too_large", status
	case errors.Is(all, auth.ErrAuthRequired) || status == http.StatusUnauthorized:
		return "sign_in", status
	case errors.Is(all, auth.ErrForbidden) || status == http.StatusForbidden:
		return "forbidden", status
	case errors.As(all, &dns):
		return "dns", status
	case errors.As(all, &cert), errors.As(all, &record), isOp && (op.Op == "remote error" || op.Op == "local error"):
		return "tls", status
	case errors.Is(all, context.DeadlineExceeded), errors.As(all, &timeout) && timeout.Timeout():
		return "timeout", status
	case isOp && op.Op == "dial":
		return "unreachable", status
	case status >= http.StatusMultipleChoices:
		return "http", status
	case status >= http.StatusOK:
		return "protocol", status
	default:
		return "network", status
	}
}
