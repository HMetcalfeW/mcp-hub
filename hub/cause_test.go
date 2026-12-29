package hub

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCauseOf(t *testing.T) {
	for name, tc := range map[string]struct {
		err    error
		status int
		want   Cause
	}{
		"certificate": {&tls.CertificateVerificationError{Err: io.EOF}, 0, CauseTLS},
		"not TLS":     {tls.RecordHeaderError{Msg: "not TLS"}, 0, CauseTLS},
		"alert":       {&net.OpError{Op: "remote error", Err: io.EOF}, 0, CauseTLS},
		"deadline":    {context.DeadlineExceeded, http.StatusOK, CauseTimeout},
		"slow dial":   {&net.OpError{Op: "dial", Err: context.DeadlineExceeded}, 0, CauseTimeout},
		"reset":       {io.ErrUnexpectedEOF, 0, CauseNetwork},
		"cancelled":   {context.Canceled, 0, CauseNetwork},
		"not MCP":     {io.ErrUnexpectedEOF, http.StatusOK, CauseProtocol},
	} {
		cause, status := causeOf(nil, tc.err, tc.status)
		assert.Equal(t, tc.want, cause, name)
		assert.Equal(t, tc.status, status, name)
	}
}
