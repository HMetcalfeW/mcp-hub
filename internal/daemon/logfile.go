package daemon

import (
	"errors"
	"io"
	"os"
	"sync"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// maxLogBytes is the size of hubd.log at which it starts again.
const maxLogBytes = 10 << 20

// LogWriter returns w, kept under a size when it is the daemon's own log file:
// what the file holds then moves to the same name with ".1", replacing what was
// there.
func LogWriter(w io.Writer) io.Writer {
	file, ok := w.(*os.File)
	if !ok {
		return w
	}
	dir, err := config.RuntimeDir()
	if err != nil {
		return w
	}
	return cappedLog(file, config.LogPath(dir), maxLogBytes)
}

func cappedLog(file *os.File, path string, limit int64) io.Writer {
	open, err := file.Stat()
	if err != nil {
		return file
	}
	named, err := os.Stat(path)
	if err != nil || !os.SameFile(open, named) {
		return file
	}
	return &cappedFile{file: file, path: path, limit: limit}
}

// cappedFile copies and cuts rather than renames, because others write to the
// file through handles that stay open: the process's stderr above all.
type cappedFile struct {
	mu    sync.Mutex
	file  *os.File // opened to append
	path  string
	limit int64
}

func (c *cappedFile) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if info, err := c.file.Stat(); err == nil && info.Size() > 0 && info.Size()+int64(len(p)) > c.limit {
		c.cut()
	}
	return c.file.Write(p)
}

// cut empties the file, keeping its end in the older file. It empties it also
// when that cannot be written: the limit holds.
func (c *cappedFile) cut() {
	c.keepOlder()
	_ = os.Truncate(c.path, 0)
}

// keepOlder copies the last limit bytes of the file, or nothing.
func (c *cappedFile) keepOlder() {
	src, err := os.Open(c.path)
	if err != nil {
		return
	}
	defer func() { _ = src.Close() }()
	// A file that is no longer than the limit is copied from its start.
	_, _ = src.Seek(-c.limit, io.SeekEnd)
	dst, err := os.OpenFile(c.path+".1", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return
	}
	_, err = io.Copy(dst, src)
	if errors.Join(err, dst.Close()) != nil {
		_ = os.Remove(c.path + ".1")
	}
}
