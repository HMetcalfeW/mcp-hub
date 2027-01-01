package pool

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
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

	for _, key := range append(slices.Clip(baselineEnvKeys), platformEnvKeys...) {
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

// newCommand prepares an exec.Cmd in its own process group (Unix) or for its own
// job object (Windows) so teardown can terminate grandchildren.
func newCommand(
	spec UpstreamSpec,
	cwd string,
	envLookup func(string) (string, bool),
	stderr io.Writer,
) *exec.Cmd {
	//nolint:gosec // G204: command and args come from configured upstream spec
	cmd := exec.CommandContext(context.Background(), spec.Command, spec.Args...)
	setProcessAttr(cmd)
	if spec.Scope == ScopeSession && cwd != "" {
		cmd.Dir = cwd
	}
	cmd.Env = buildEnv(spec, envLookup)
	cmd.Stderr = stderr
	return cmd
}

// killers holds, by PID, what stops the kill of a started server's group.
var killers sync.Map

// abortable kills the server's process group when abort ends, from its start
// until killProcessGroup has ended it. exec's own cancel is not enough: it stops
// once the server has exited, though what the server started may live on.
type abortable struct {
	mcp.Transport
	cmd   *exec.Cmd
	abort context.Context
}

func (t abortable) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	if err == nil {
		killers.Store(t.cmd.Process.Pid, context.AfterFunc(t.abort, func() { killNow(t.cmd) }))
	}
	return conn, err
}

// release is called once a group has ended: its ID may then be given to another.
func release(pgid int) {
	if stop, ok := killers.LoadAndDelete(pgid); ok {
		if stop, ok := stop.(func() bool); ok {
			stop()
		}
	}
}

type stderrCollector struct {
	mu         sync.Mutex
	serverName string
	logger     *slog.Logger
	extra      io.Writer
	pending    []byte
	ring       []byte

	// drained closes when the process's stderr reaches EOF, so that nothing
	// still holds it open.
	drained   chan struct{}
	drainOnce sync.Once
}

func newStderrCollector(serverName string, logger *slog.Logger, extra io.Writer) *stderrCollector {
	return &stderrCollector{
		serverName: serverName,
		logger:     logger,
		extra:      extra,
		drained:    make(chan struct{}),
	}
}

// ReadFrom is what os/exec's copy of stderr ends up calling.
func (c *stderrCollector) ReadFrom(r io.Reader) (int64, error) {
	n, err := io.Copy(struct{ io.Writer }{c}, r)
	if err == nil {
		c.drainOnce.Do(func() { close(c.drained) })
	}
	return n, err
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
	if c == nil {
		return
	}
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

// waitDrained reports whether stderr reached EOF. The process group is gone by
// now, so the wait is as short as the one after SIGKILL: callers of Close have
// deadlines of their own.
func (c *stderrCollector) waitDrained() bool {
	select {
	case <-c.drained:
		return true
	case <-time.After(sigkillWaitDuration):
		return false
	}
}

func closeSessionAndGroup(
	session *mcp.ClientSession,
	pgid int,
	terminateDuration time.Duration,
	logger *slog.Logger,
	stderr *stderrCollector,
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
	goSafe(logger, "", "session close", nil, func() {
		err := errPanicked
		defer func() { closeCh <- err }()
		err = session.Close()
	})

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
	// go-sdk gives up on a child whose Wait has not returned and signals it.
	// ErrProcessDone says the child itself is gone. Wait also waits for stderr,
	// which stays open if a process outside the group still holds it.
	if errors.Is(closeErr, os.ErrProcessDone) {
		if stderr != nil && !stderr.waitDrained() {
			logger.Warn("a process the upstream started may still run: stderr stayed open after the upstream exited",
				"func", "pool.closeSessionAndGroup",
				"server", stderr.serverName,
				"pgid", pgid,
			)
		}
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
