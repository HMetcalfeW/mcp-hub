// Package core holds what the hub and the daemon have to say alike of a tool
// call. Both import it, and it knows neither.
package core

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// ErrTooLarge is an answer over the size limit.
var ErrTooLarge = errors.New("upstream response over the size limit")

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
	case errors.Is(all, ErrTooLarge):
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

// CauseOfTraced is CauseOf for what a trace of several requests keeps. Where the
// last one got no answer, a status is an earlier one's and says nothing of err.
// The trace holds on to one where that request never left, for Sent to go by.
func CauseOfTraced(err, wire error, status int) (string, int) {
	if wire != nil {
		status = 0
	}
	return CauseOf(err, wire, status)
}

// Unsent says that err kept a request from leaving: neither a failed dial nor a
// refused certificate lets it.
func Unsent(err error) bool {
	var (
		op   *net.OpError
		cert *tls.CertificateVerificationError
	)
	return errors.As(err, &op) && op.Op == "dial" || errors.As(err, &cert)
}

// Sent says whether the server may have run a call. It has not where the request
// never left (posted), or the answer's status refused the token or the account,
// or said that the session the request named is gone.
func Sent(posted bool, status int, session bool) bool {
	return posted && status != http.StatusUnauthorized && status != http.StatusForbidden &&
		(status != http.StatusNotFound || !session)
}
