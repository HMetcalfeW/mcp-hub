package pool

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestWhatIsRememberedOfAnEmptyServer(t *testing.T) {
	own := withEmptyKey(t.Context(), UpstreamSpec{Name: "own", RoundTripper: http.DefaultTransport})
	rememberEmpty(own)
	assert.False(t, knownEmpty(own), "a RoundTripper would be held with all it points to")

	old := emptyKey{name: "old"}
	emptyServers.Store(old, time.Now().Add(-emptyRemembered))
	plain := withEmptyKey(t.Context(), UpstreamSpec{Name: "plain"})
	t.Cleanup(func() { emptyServers.Delete(emptyKey{name: "plain"}) })
	rememberEmpty(plain)
	assert.True(t, knownEmpty(plain))
	_, held := emptyServers.Load(old)
	assert.False(t, held, "an entry past its time is dropped")
}
