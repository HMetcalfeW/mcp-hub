package pool

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	defaultConnectTimeout    = 15 * time.Second
	defaultListToolsTimeout  = 15 * time.Second
	defaultTerminateDuration = 3 * time.Second
	pgidPollInterval         = 25 * time.Millisecond
	sigkillWaitDuration      = 250 * time.Millisecond
	stderrTailLimit          = 4096
)

var baselineEnvKeys = []string{
	"PATH",
	"HOME",
	"USER",
	"LOGNAME",
	"TMPDIR",
	"TEMP",
	"TMP",
	"SHELL",
	"TERM",
	"LANG",
	"LC_ALL",
	"LC_CTYPE",
	"XDG_CONFIG_HOME",
	"XDG_CACHE_HOME",
	"XDG_DATA_HOME",
	"XDG_RUNTIME_DIR",
	"SSL_CERT_FILE",
	"SSL_CERT_DIR",
}

// buildEnv constructs a sanitized environment from the safe baseline plus, for
// session-scoped upstreams only, the allowlisted variable names in spec.Env.
func buildEnv(spec UpstreamSpec, lookup func(string) (string, bool)) []string {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	env := make([]string, 0, len(baselineEnvKeys)+len(spec.Env))
	seen := make(map[string]struct{}, len(baselineEnvKeys)+len(spec.Env))

	for _, key := range baselineEnvKeys {
		if val, ok := lookup(key); ok {
			env = append(env, key+"="+val)
			seen[key] = struct{}{}
		}
	}
	if spec.Scope != ScopeSession {
		return env
	}
	for _, key := range spec.Env {
		if _, exists := seen[key]; exists {
			continue
		}
		if val, ok := lookup(key); ok {
			env = append(env, key+"="+val)
			seen[key] = struct{}{}
		}
	}
	return env
}

// newCommand prepares an exec.Cmd in its own process group so teardown can
// terminate grandchildren via -pgid.
func newCommand(
	spec UpstreamSpec,
	cwd string,
	envLookup func(string) (string, bool),
	stderr io.Writer,
) *exec.Cmd {
	//nolint:gosec // G204: command and args come from configured upstream spec
	cmd := exec.CommandContext(context.Background(), spec.Command, spec.Args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if spec.Scope == ScopeSession && cwd != "" {
		cmd.Dir = cwd
	}
	cmd.Env = buildEnv(spec, envLookup)
	cmd.Stderr = stderr
	return cmd
}

type stderrCollector struct {
	mu         sync.Mutex
	serverName string
	logger     *slog.Logger
	extra      io.Writer
	pending    []byte
	ring       []byte
}

func newStderrCollector(serverName string, logger *slog.Logger, extra io.Writer) *stderrCollector {
	return &stderrCollector{
		serverName: serverName,
		logger:     logger,
		extra:      extra,
	}
}

func (c *stderrCollector) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.appendRing(p)
	if c.extra != nil {
		return c.extra.Write(p)
	}
	c.consumeLines(p)
	return len(p), nil
}

func (c *stderrCollector) appendRing(p []byte) {
	if len(p) >= stderrTailLimit {
		c.ring = append(c.ring[:0], p[len(p)-stderrTailLimit:]...)
		return
	}
	if overflow := len(c.ring) + len(p) - stderrTailLimit; overflow > 0 {
		copy(c.ring, c.ring[overflow:])
		c.ring = c.ring[:len(c.ring)-overflow]
	}
	c.ring = append(c.ring, p...)
}

func (c *stderrCollector) consumeLines(p []byte) {
	c.pending = append(c.pending, p...)
	for {
		idx := bytes.IndexByte(c.pending, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimRight(string(c.pending[:idx]), "\r")
		c.pending = c.pending[idx+1:]
		if line != "" {
			c.logger.Debug("upstream stderr",
				"func", "pool.stderrWriter",
				"server", c.serverName,
				"line", line,
			)
		}
	}
	if len(c.pending) >= stderrTailLimit {
		c.logger.Debug("upstream stderr",
			"func", "pool.stderrWriter",
			"server", c.serverName,
			"line", string(c.pending),
		)
		c.pending = c.pending[:0]
	}
}

func (c *stderrCollector) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.extra != nil || len(c.pending) == 0 {
		return
	}
	line := strings.TrimRight(string(c.pending), "\r")
	c.pending = c.pending[:0]
	if line != "" {
		c.logger.Debug("upstream stderr",
			"func", "pool.stderrWriter",
			"server", c.serverName,
			"line", line,
		)
	}
}

func (c *stderrCollector) Tail() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.TrimSpace(string(c.ring))
}

// killProcessGroup sends SIGTERM to -pgid, polls until all processes exit or
// terminateDuration elapses, and escalates to SIGKILL if any survive.
func killProcessGroup(pgid int, terminateDuration time.Duration, logger *slog.Logger) {
	// Never signal pgid <= 0, which would target the caller's own process group.
	if pgid <= 0 {
		return
	}
	if terminateDuration <= 0 {
		terminateDuration = defaultTerminateDuration
	}
	err := syscall.Kill(-pgid, syscall.SIGTERM)
	if errors.Is(err, syscall.ESRCH) {
		return
	}
	if err != nil {
		logger.Debug("failed to SIGTERM upstream process group",
			"func", "pool.killProcessGroup",
			"pgid", pgid,
			"error", err,
		)
	}
	if waitGroupExit(pgid, terminateDuration) {
		return
	}
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		logger.Warn("failed to SIGKILL upstream process group",
			"func", "pool.killProcessGroup",
			"pgid", pgid,
			"error", err,
		)
		return
	}
	_ = waitGroupExit(pgid, sigkillWaitDuration)
}

func waitGroupExit(pgid int, timeout time.Duration) bool {
	if err := syscall.Kill(-pgid, 0); errors.Is(err, syscall.ESRCH) {
		return true
	}
	ticker := time.NewTicker(pgidPollInterval)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		select {
		case <-deadline.C:
			return errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
		case <-ticker.C:
			if err := syscall.Kill(-pgid, 0); errors.Is(err, syscall.ESRCH) {
				return true
			}
		}
	}
}

func closeSessionAndGroup(
	session *mcp.ClientSession,
	pgid int,
	terminateDuration time.Duration,
	logger *slog.Logger,
	killGroup func(),
) error {
	if killGroup == nil {
		killGroup = func() {
			killProcessGroup(pgid, terminateDuration, logger)
		}
	}
	if session == nil {
		killGroup()
		return nil
	}

	closeCh := make(chan error, 1)
	go func() {
		closeCh <- session.Close()
	}()

	var closeErr error
	timer := time.NewTimer(terminateDuration)
	defer timer.Stop()

	select {
	case closeErr = <-closeCh:
		killGroup()
	case <-timer.C:
		// A stubborn child or a grandchild holding stdout open can block session.Close;
		// tearing down -pgid forces EOF on stdout so session.Close unblocks cleanly.
		killGroup()
		closeErr = <-closeCh
	}

	if closeErr == nil {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(closeErr, &exitErr) {
		logger.Debug("upstream exited with status during close",
			"func", "pool.closeSessionAndGroup",
			"pgid", pgid,
			"error", closeErr,
		)
		return nil
	}
	return closeErr
}
