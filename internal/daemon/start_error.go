package daemon

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// lastLogBytes is how much of the end of the daemon's log is searched for its last error.
const lastLogBytes = 64 << 10

// daemonLog is the log of a daemon that is about to be started, and how long it was before that.
type daemonLog struct {
	path   string
	before int64
}

func daemonLogNow(runtimeDir string) daemonLog {
	log := daemonLog{path: config.LogPath(runtimeDir)}
	if info, err := os.Stat(log.path); err == nil {
		log.before = info.Size()
	}
	return log
}

// timeoutError says that the daemon gave no answer in time, and first why when its log has an error from this start.
func (l daemonLog) timeoutError(sockPath string, timeout time.Duration, cause error) error {
	if reason := l.lastError(); reason != "" {
		return fmt.Errorf("the daemon did not start: %s (its log: %s; health check at %s timed out after %s: %w)",
			reason, l.path, sockPath, timeout, cause)
	}
	return fmt.Errorf("daemon health check at %s timed out after %s (its log: %s): %w", sockPath, timeout, l.path, cause)
}

// lastError is the error the daemon wrote last since the start, or "".
func (l daemonLog) lastError() string {
	file, err := os.Open(l.path)
	if err != nil {
		return ""
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return ""
	}
	from := l.before
	if info.Size() < from {
		from = 0 // the log started again
	}
	from = max(from, info.Size()-lastLogBytes)
	raw, err := io.ReadAll(io.NewSectionReader(file, from, info.Size()-from))
	if err != nil {
		return ""
	}
	last := ""
	for line := range strings.Lines(string(raw)) {
		if _, attrs, ok := strings.Cut(line, " level=ERROR "); ok {
			last = errorOf(strings.TrimSpace(attrs))
		}
	}
	return last
}

// errorOf returns the value of the error attribute of a log line, or the whole line when it has none.
func errorOf(attrs string) string {
	_, value, ok := strings.Cut(attrs, " error=")
	if !ok {
		return attrs
	}
	if quoted, err := strconv.QuotedPrefix(value); err == nil {
		if text, err := strconv.Unquote(quoted); err == nil {
			return text
		}
	}
	value, _, _ = strings.Cut(value, " ")
	return value
}
