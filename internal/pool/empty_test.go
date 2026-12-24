package pool

import (
	"net/http"
	"reflect"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheMemoryOfAnEmptyServerHoldsNoTransport(t *testing.T) {
	remember := func() weak.Pointer[http.Transport] {
		transport := &http.Transport{}
		ctx := withEmptyKey(t.Context(), UpstreamSpec{Name: "own", RoundTripper: transport})
		rememberEmpty(ctx)
		assert.True(t, knownEmpty(ctx))
		other := withEmptyKey(t.Context(), UpstreamSpec{Name: "own", RoundTripper: &http.Transport{}})
		assert.False(t, knownEmpty(other), "another owner's server is another server")
		return weak.Make(transport)
	}
	held := remember()
	runtime.GC()
	assert.Nil(t, held.Value())
}

// The memory of a transport that is gone is not another's that gets its address.
func TestAnEmptyServersAddressIsNotRemembered(t *testing.T) {
	seen, again := map[uintptr]bool{}, 0
	for range 500 {
		transport := &http.Transport{}
		ctx := withEmptyKey(t.Context(), UpstreamSpec{Name: "address", RoundTripper: transport})
		require.False(t, knownEmpty(ctx))
		rememberEmpty(ctx)
		at := reflect.ValueOf(transport).Pointer()
		if seen[at] {
			again++
		}
		seen[at] = true
		runtime.GC()
	}
	require.Positive(t, again, "no address came back, so this shows nothing")
}

// A struct has no address to be known by, so nothing is remembered of a server behind one.
func TestAnEmptyServerBehindAStructIsNotRemembered(t *testing.T) {
	spec := UpstreamSpec{
		Name: "struct", Transport: TransportHTTP, URL: "https://example.com",
		RoundTripper: wrappedRoundTripper{http.DefaultTransport},
	}
	require.NoError(t, spec.Validate())
	ctx := withEmptyKey(t.Context(), spec)
	rememberEmpty(ctx)
	assert.False(t, knownEmpty(ctx))
}

func TestAnOldEmptyServerIsForgotten(t *testing.T) {
	old := emptyKey{name: "old"}
	emptyServers.Store(old, time.Now().Add(-emptyRemembered))
	ctx := withEmptyKey(t.Context(), UpstreamSpec{Name: "new"})
	rememberEmpty(ctx)
	_, held := emptyServers.Load(old)
	assert.False(t, held)
}
