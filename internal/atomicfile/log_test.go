package atomicfile

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// The wanted lines are what these failures wrote to the global logger when the
// package chose it itself, up to the system's error text. Not parallel: it reads
// that logger.
func TestLogLines(t *testing.T) {
	buf := testutil.GlobalLog(t)
	dir := t.TempDir()
	full := filepath.Join(dir, "full")
	require.NoError(t, os.MkdirAll(filepath.Join(full, "child"), 0o700))

	removeTempFile(full, slog.Default())
	f, err := os.CreateTemp(dir, "lock")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	releaseLock(f, -1, "p.lock", slog.Default())

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	for i := range lines {
		lines[i], _, _ = strings.Cut(lines[i], " err=")
	}
	assert.Equal(t, []string{
		"WARN failed to remove temp file func=atomicfile.WriteFile path=" + full,
		"WARN failed to unlock lock file func=atomicfile.Lock path=p.lock",
		"WARN failed to close lock file func=atomicfile.Lock path=p.lock",
	}, lines)
}
