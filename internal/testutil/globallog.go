package testutil

import (
	"bytes"
	"log"
	"testing"
)

// GlobalLog captures what is written to the process's global logger, without
// its timestamps, until the test ends. The test must not be parallel.
func GlobalLog(tb testing.TB) *bytes.Buffer {
	tb.Helper()
	var buf bytes.Buffer
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	tb.Cleanup(func() {
		log.SetOutput(out)
		log.SetFlags(flags)
	})
	return &buf
}
