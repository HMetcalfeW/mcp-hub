package hub

import (
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/core"
)

// A setting that does not reach the core, or changes nothing there, is silently
// without effect.
func TestEverySettingReachesTheCore(t *testing.T) {
	convert := func(s Server) core.Server { return (&Hub{}).coreServer(s, resolveLimits(s.Limits, Limits{})) }
	base := Server{Name: "s", URL: "https://a.example/mcp"}
	was := convert(base)
	check := func(name string, changed Server) {
		now := convert(changed)
		assert.NotEqual(t, was, now, name)
		assert.False(t, (&link{made: was}).same(now) && sameForTools(was, now), "%s: same connection and tools", name)
	}
	fields := reflect.TypeFor[Server]()
	for i := range fields.NumField() {
		f, next := fields.Field(i), base
		v := reflect.ValueOf(&next).Elem().Field(i)
		switch {
		case f.Name == "Limits":
			continue // below
		case f.Type == reflect.TypeFor[TokenSource]():
			v.Set(reflect.ValueOf(oneToken("t")))
		case f.Type == reflect.TypeFor[http.RoundTripper]():
			v.Set(reflect.ValueOf(&http.Transport{}))
		case v.Kind() == reflect.String:
			v.SetString("b")
		case v.Kind() == reflect.Bool:
			v.SetBool(true)
		case v.Type() == reflect.TypeFor[[]string]():
			v.Set(reflect.ValueOf([]string{"x"}))
		case v.Type() == reflect.TypeFor[map[string]string]():
			v.Set(reflect.ValueOf(map[string]string{"x": "y"}))
		default:
			t.Fatalf("Server.%s: add a change for it", f.Name)
		}
		check(f.Name, next)
	}
	// Those the core is not given: Call and Decide stay in the hub, the others go
	// to the pool.
	elsewhere := map[string]bool{"Connect": true, "List": true, "Call": true, "Decide": true, "Fresh": true, "RetryMax": true}
	limits := reflect.TypeFor[Limits]()
	for i := range limits.NumField() {
		name, next := limits.Field(i).Name, base
		reflect.ValueOf(&next.Limits).Elem().Field(i).SetInt(1)
		if elsewhere[name] {
			assert.Equal(t, was, convert(next), name)
		} else {
			check("Limits."+name, next)
		}
	}
}

func TestNoFieldOfAStatusIsLost(t *testing.T) {
	from := core.Status{
		Name: "n", State: core.StateReady, Reason: "r", Cause: "dns", HTTPStatus: 1, Tools: 2, Hidden: 3,
		Unmatched: []string{"u"}, OverLimit: 4, TooLarge: 5, Unusable: 6, Listed: time.Unix(7, 0),
		NextTry: time.Unix(8, 0), ProtocolVersion: "p", ServerInfo: core.ServerInfo{Name: "i", Version: "v"},
	}
	in, out := reflect.ValueOf(from), reflect.ValueOf(serverStatus(from))
	for i := range in.NumField() {
		name := in.Type().Field(i).Name
		require.False(t, in.Field(i).IsZero(), "set %s above", name)
		if name != "TooLarge" { // said in Reason, where nothing else is
			assert.EqualValues(t, in.Field(i).Interface(), out.FieldByName(name).Interface(), name)
		}
	}
	for i := range out.NumField() {
		assert.False(t, out.Field(i).IsZero(), out.Type().Field(i).Name)
	}
}

// The connection knows causes by the words of failure.CauseOf, so a misspelt one
// would pass for a cause it does not know.
func TestTheConnectionKnowsEveryCause(t *testing.T) {
	_, unknown := describe("", 0)
	for _, c := range []Cause{
		CauseDNS, CauseUnreachable, CauseTLS, CauseTimeout, CauseHTTP,
		CauseProtocol, CauseTooLarge, CauseSignIn, CauseForbidden, CauseClosed,
	} {
		_, reason := describe(string(c), http.StatusBadGateway)
		assert.NotEqual(t, unknown, reason, c)
	}
	for want, err := range map[Cause]error{
		CauseDNS:         &net.DNSError{},
		CauseTLS:         &tls.CertificateVerificationError{Err: io.EOF},
		CauseUnreachable: &net.OpError{Op: "dial", Err: io.EOF},
	} {
		assert.Equal(t, string(want), goneBy(err))
	}
}
