package pool

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Listed is when the tools were last read.
func (u *Upstream) Listed() time.Time { return u.Lists().ToolsReadAt() }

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
				_, refreshed := u.RefreshTools(context.Background())
				_, read := u.FreshLists(context.Background())
				assert.NoError(t, errors.Join(refreshed, read))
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

// A read of one list must not undo another that was published while it was.
func TestAListPublishedMeanwhileIsKept(t *testing.T) {
	u, first := &Upstream{}, true
	u.publish(func(l *Lists) {
		if first {
			first = false
			u.publish(func(l *Lists) { l.prompts = []*mcp.Prompt{{Name: "p"}} })
		}
		l.tools = []*mcp.Tool{{Name: "t"}}
	})
	assert.Len(t, u.Tools(), 1)
	assert.Len(t, u.Prompts(), 1)
}
