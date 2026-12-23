package daemon

import (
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

// cut keeps the file as it is when it cannot be copied.
func (c *cappedFile) cut() {
	old, err := os.ReadFile(c.path)
	//nolint:gosec // G703: the path is the daemon's own log
	if err != nil || os.WriteFile(c.path+".1", old, 0o600) != nil {
		return
	}
	_ = os.Truncate(c.path, 0)
}
