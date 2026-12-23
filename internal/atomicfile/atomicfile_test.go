package atomicfile

import (
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func assertPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	testutil.AssertMode(t, want, info)
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.NotContains(t, e.Name(), ".tmp-")
	}
}

func fixturePath(t *testing.T, kind string) string {
	t.Helper()
	switch kind {
	case "file":
		p := filepath.Join(t.TempDir(), "f")
		require.NoError(t, os.WriteFile(p, []byte("x"), 0o600))
		return filepath.Join(p, "t")
	case "ro":
		if runtime.GOOS == "windows" {
			t.Skip("Windows directory mode bits do not restrict writes")
		}
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory write permissions")
		}
		d := filepath.Join(t.TempDir(), "ro")
		require.NoError(t, os.Mkdir(d, 0o500))
		t.Cleanup(func() { _ = os.Chmod(d, 0o700) })
		return filepath.Join(d, "t")
	case "target-dir", "lock-dir":
		p := filepath.Join(t.TempDir(), "state.json")
		require.NoError(t, os.Mkdir(map[string]string{"target-dir": p, "lock-dir": p + ".lock"}[kind], 0o700))
		return p
	}
	return kind
}

func TestEnsurePrivateDir(t *testing.T) {
	t.Parallel()
	for name, pre := range map[string]os.FileMode{"creates nested 0700 dir": 0, "tightens 0755 dir to 0700": 0o755} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "a", "b")
			if pre != 0 {
				require.NoError(t, os.MkdirAll(dir, pre))
				require.NoError(t, os.Chmod(dir, pre))
			}
			require.NoError(t, EnsurePrivateDir(dir))
			assert.DirExists(t, dir)
			assertPerm(t, dir, 0o700)
		})
	}
}

func TestWriteFile(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, rel        string
		initial, payload []byte
	}{
		{"create nested 0600 file", filepath.Join("nested", "state.json"), nil, []byte("hello\n")},
		{"overwrite existing", "config.toml", []byte("old"), []byte("new")},
		{"empty payload", "empty.dat", nil, []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), tc.rel)
			if tc.initial != nil {
				require.NoError(t, WriteFile(path, tc.initial, nil))
			}
			require.NoError(t, WriteFile(path, tc.payload, nil))
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, tc.payload, got)
			assertPerm(t, path, 0o600)
			if tc.rel != filepath.Base(tc.rel) {
				assertPerm(t, filepath.Dir(path), 0o700)
			}
			assertNoTempFiles(t, filepath.Dir(path))
		})
	}
}

func TestLock(t *testing.T) {
	t.Parallel()
	t.Run("permissions and 0644 tightening", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		for _, tc := range []struct {
			rel     string
			preLock bool
		}{{filepath.Join("nested", "store.json"), false}, {"tokens.json", true}} {
			p := filepath.Join(root, tc.rel)
			if tc.preLock {
				require.NoError(t, os.WriteFile(p+".lock", nil, 0o644))
				require.NoError(t, os.Chmod(p+".lock", 0o644))
			}
			u, err := Lock(p, nil)
			require.NoError(t, err)
			t.Cleanup(u)
			if !tc.preLock {
				assertPerm(t, filepath.Dir(p), 0o700)
			}
			assertPerm(t, p+".lock", 0o600)
		}
	})
	t.Run("idempotent unlock preserves subsequent holder", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "state.json")
		u1, err := Lock(path, nil)
		require.NoError(t, err)
		u1()
		u2, err := Lock(path, nil)
		require.NoError(t, err)
		t.Cleanup(u2)
		u1() // Repeat unlock must not release u2's flock.
		probe, err := os.OpenFile(path+".lock", os.O_RDWR, 0o600)
		require.NoError(t, err)
		t.Cleanup(func() { _ = probe.Close() })
		err = TryLockFD(int(probe.Fd()))
		assert.True(t, IsLockBusy(err), "got %v", err)
	})
}

func TestErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, op, kind, wantErr string
		dirPerm                 os.FileMode
		noTemp                  bool
	}{
		{"dir/empty", "dir", "", "required", 0, false},
		{"dir/whitespace", "dir", " \t\n ", "required", 0, false},
		{"dir/file-blocker", "dir", "file", "create directory", 0, false},
		{"write/empty", "write", "", "required", 0, false},
		{"write/whitespace", "write", "  \t ", "required", 0, false},
		{"write/file-blocker", "write", "file", "create directory", 0, false},
		{"write/ro-0500", "write", "ro", "create temp file", 0o500, false},
		{"write/target-dir", "write", "target-dir", "rename", 0, true},
		{"lock/empty", "lock", "", "required", 0, false},
		{"lock/whitespace", "lock", " \n\t ", "required", 0, false},
		{"lock/file-blocker", "lock", "file", "create lock directory", 0, false},
		{"lock/ro-0500", "lock", "ro", "open lock", 0o500, false},
		{"lock/lock-dir", "lock", "lock-dir", "open lock", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := fixturePath(t, tc.kind)
			var err error
			switch tc.op {
			case "dir":
				err = EnsurePrivateDir(p)
			case "write":
				err = WriteFile(p, []byte("payload"), nil)
			case "lock":
				var u func()
				u, err = Lock(p, nil)
				assert.Nil(t, u)
			}
			require.ErrorContains(t, err, tc.wantErr)
			if tc.dirPerm != 0 {
				assertPerm(t, filepath.Dir(p), tc.dirPerm)
			}
			if tc.noTemp {
				assertNoTempFiles(t, filepath.Dir(p))
			}
		})
	}
}

func TestLockConcurrency(t *testing.T) {
	t.Parallel()
	const workers, iters = 12, 6
	path := filepath.Join(t.TempDir(), "counter.dat")
	require.NoError(t, WriteFile(path, nil, nil))
	var wg sync.WaitGroup
	var inCrit atomic.Int32
	var overlapped atomic.Bool
	errs := make(chan error, workers)
	step := func() error {
		unlock, err := Lock(path, nil)
		if err != nil {
			return err
		}
		defer unlock()
		if inCrit.Add(1) > 1 {
			overlapped.Store(true)
		}
		defer inCrit.Add(-1)
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return WriteFile(path, append(data, 'x'), nil)
	}
	for range workers {
		wg.Go(func() {
			for range iters {
				if err := step(); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	if len(errs) > 0 {
		require.NoError(t, <-errs)
	}
	assert.False(t, overlapped.Load())
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Len(t, raw, workers*iters)
	assertPerm(t, path, 0o600)
	assertPerm(t, path+".lock", 0o600)
	assertNoTempFiles(t, filepath.Dir(path))
}

func TestInternalErrorPaths(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := filepath.Join(dir, "file.tmp")
	f, err := os.Create(p)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.ErrorContains(t, writeAndSyncTemp(f, []byte("x")), "chmod temp file")
	_, err = lockOpenFile(f, p)
	require.ErrorContains(t, err, "chmod lock")
	releaseLock(f, -1, p, nil) // -1 avoids touching any live fd.
	ro, err := os.Open(p)
	require.NoError(t, err)
	require.ErrorContains(t, writeAndSyncTemp(ro, []byte("y")), "write temp file")
	removeTempFile(filepath.Join(dir, "missing"), nil)
	nonEmpty := filepath.Join(dir, "nonempty")
	require.NoError(t, os.Mkdir(nonEmpty, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(nonEmpty, "c"), []byte("x"), 0o600))
	removeTempFile(nonEmpty, nil)
	assert.DirExists(t, nonEmpty)
	fd, err := validateFD(42, "test.lock")
	require.NoError(t, err)
	assert.Equal(t, 42, fd)
	_, err = validateFD(math.MaxUint, "test.lock")
	require.ErrorContains(t, err, "invalid lock file descriptor")
	require.Error(t, flockExclusive(-1))
}
