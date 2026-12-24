package daemon

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCappedLogKeepsOneOlderFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hubd.log")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	w := cappedLog(file, path, 25)

	for _, line := range []string{"a", "b", "c", "d", "e"} {
		_, err := w.Write([]byte(strings.Repeat(line, 9) + "\n"))
		require.NoError(t, err)
	}

	now, err := os.ReadFile(path)
	require.NoError(t, err)
	old, err := os.ReadFile(path + ".1")
	require.NoError(t, err)
	assert.Equal(t, "eeeeeeeee\n", string(now))
	assert.Equal(t, "ccccccccc\nddddddddd\n", string(old))

	other := filepath.Join(t.TempDir(), "other")
	require.NoError(t, os.WriteFile(other, nil, 0o600))
	assert.Same(t, file, cappedLog(file, other, 25), "another file is left alone")
}

// An older file that cannot be written does not lift the limit.
func TestCappedLogHoldsWithoutAnOlderFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hubd.log")
	require.NoError(t, os.Mkdir(path+".1", 0o700))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	w := cappedLog(file, path, 25)

	for _, line := range []string{"a", "b", "c"} {
		_, err := w.Write([]byte(strings.Repeat(line, 9) + "\n"))
		require.NoError(t, err)
	}

	now, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "ccccccccc\n", string(now))
}

// What other handles wrote past the limit is not copied.
func TestCappedLogCopiesOnlyTheEnd(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hubd.log")
	require.NoError(t, os.WriteFile(path, []byte(strings.Repeat("a", 100)+"the end"), 0o600))
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })

	_, err = cappedLog(file, path, 10).Write([]byte("b"))
	require.NoError(t, err)

	old, err := os.ReadFile(path + ".1")
	require.NoError(t, err)
	assert.Equal(t, "aaathe end", string(old))
}
