package daemon

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// lastLogBytes is how much of the end of the daemon's log is searched for the error that ended it.
const lastLogBytes = 64 << 10

const failureMessage = "the daemon failed"

// failurePrefix is what a line of LogFailure has between its time and its error. No other line has it there: what a
// server says is in quotes behind the message of the line that reports it.
var failurePrefix = fmt.Sprintf("level=ERROR msg=%q func=daemon.LogFailure error=", failureMessage)

// LogFailure logs the error that ends the daemon. The command that started it looks for this line, and for no other.
func LogFailure(logger *slog.Logger, err error) {
	logger.Error(failureMessage, "func", "daemon.LogFailure", "error", err)
}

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

// timeoutError says that the daemon gave no answer in time, and first why when its log says so.
func (l daemonLog) timeoutError(sockPath string, timeout time.Duration, cause error) error {
	if reason := l.lastError(); reason != "" {
		return fmt.Errorf("the daemon did not start: %s (its log: %s; health check at %s timed out after %s: %w)",
			reason, l.path, sockPath, timeout, cause)
	}
	return fmt.Errorf("daemon health check at %s timed out after %s (its log: %s): %w", sockPath, timeout, l.path, cause)
}

// lastError is the last error that ended a daemon since the start, or "".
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
		_, afterTime, _ := strings.Cut(line, " ")
		if value, ok := strings.CutPrefix(afterTime, failurePrefix); ok {
			last = strings.TrimSpace(value)
			if text, err := strconv.Unquote(last); err == nil {
				last = text
			}
		}
	}
	return last
}
