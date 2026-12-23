package pool

import (
	"net/http"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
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

func TestAnOldEmptyServerIsForgotten(t *testing.T) {
	old := emptyKey{name: "old"}
	emptyServers.Store(old, time.Now().Add(-emptyRemembered))
	ctx := withEmptyKey(t.Context(), UpstreamSpec{Name: "new"})
	rememberEmpty(ctx)
	_, held := emptyServers.Load(old)
	assert.False(t, held)
}
