package hub

import (
	"maps"
	"slices"
	"sync"
)

// tracker counts running work by kind.
type tracker struct {
	mu      sync.Mutex
	stopped bool
	kinds   map[string]int
	total   int
	empty   chan struct{} // closed: stopped, and nothing running
}

// add is false once the tracker has stopped.
func (t *tracker) add(kind string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return false
	}
	if t.kinds == nil {
		t.kinds = map[string]int{}
	}
	t.kinds[kind]++
	t.total++
	return true
}

func (t *tracker) done(kind string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.kinds[kind]--
	t.total--
	if t.stopped && t.total == 0 {
		close(t.empty)
	}
}

func (t *tracker) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	t.stopped, t.empty = true, make(chan struct{})
	if t.total == 0 {
		close(t.empty)
	}
}

// idle is for a stopped tracker.
func (t *tracker) idle() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.empty
}

func (t *tracker) running() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	for _, kind := range slices.Sorted(maps.Keys(t.kinds)) {
		if t.kinds[kind] > 0 {
			out = append(out, kind)
		}
	}
	return out
}
