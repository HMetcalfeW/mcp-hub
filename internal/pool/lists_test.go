package pool

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Run with -race: readers use the lists they hold while others are read.
func TestAListHeldStaysAsItWas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemServer(t, "a", true)
		u := acquire(t, newMemPool(t, Options{Fresh: time.Hour}), m)
		old := u.Lists()
		tools, readAt, version := old.Tools(), old.ToolsReadAt(), old.Version()

		m.addTool("late")
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 100 {
					assert.Equal(t, names(tools), names(old.Tools()))
					assert.Equal(t, readAt, old.ToolsReadAt())
					assert.Equal(t, version, old.Version())
					held := old.Tools()
					clear(held) // a reader's own copy
				}
			})
		}
		time.Sleep(time.Minute)
		for range 4 {
			wg.Go(func() {
				_, err := u.RefreshTools(context.Background())
				assert.NoError(t, err)
				_, err = u.FreshLists(context.Background())
				assert.NoError(t, err)
			})
		}
		wg.Wait()

		now := u.Lists()
		require.Contains(t, names(now.Tools()), "late")
		assert.NotEqual(t, version, now.Version())
		assert.True(t, now.ToolsReadAt().After(readAt))
		assert.NotContains(t, names(old.Tools()), "late")
		assert.Equal(t, readAt, old.ToolsReadAt())
	})
}
