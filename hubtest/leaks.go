package hubtest

import (
	"bytes"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
)

// leakWait is how long a goroutine that is ending is waited for.
var leakWait = 5 * time.Second

// CheckLeaks fails the test if a goroutine a hub started is still running when
// the test ends. Call it once, before the first hub is made, so that it runs
// after the cleanups that close them. It ignores every other goroutine, but
// cannot tell one hub from another, so it does not fit parallel tests.
func CheckLeaks(tb testing.TB) {
	tb.Helper()
	tb.Cleanup(func() {
		tb.Helper()
		deadline := time.Now().Add(leakWait)
		for {
			left := running()
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				tb.Errorf("goroutines of a hub still running; is Hub.Close called?\n%s", strings.Join(left, "\n\n"))
				return
			}
			<-time.After(time.Millisecond)
		}
	})
}

// running returns the stacks of the labelled goroutines.
func running() []string {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 1); err != nil {
		return []string{err.Error()}
	}
	var out []string
	for block := range strings.SplitSeq(buf.String(), "\n\n") {
		if strings.Contains(block, `"`+goroutine.Label+`":`) {
			out = append(out, block)
		}
	}
	return out
}
