// Package goroutine marks the goroutines a hub starts, so that a test can tell
// them from all others.
package goroutine

import (
	"context"
	"runtime/pprof"
)

// Label is the profiler label on every goroutine a hub starts, and on those
// they start in turn.
const Label = "mcp-hub"

// Do runs fn on the calling goroutine with the label set.
func Do(ctx context.Context, fn func(context.Context)) {
	pprof.Do(ctx, pprof.Labels(Label, "hub"), fn)
}
