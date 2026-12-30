package hub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	approvalTTL = 5 * time.Minute
	// overrun is how long past its context Close waits: what the connections
	// take to be cut, and a moment for the calls they held to end.
	overrun = pool.CloseOverrun + 200*time.Millisecond
)

// Options are plain values. Every function and method the program supplies,
// those of the errors they return included, may call Status.
type Options struct {
	Name    string // sent to servers as clientInfo; required
	Version string // sent with Name; required
	Policy  Policy // nil is DefaultPolicy
	// Observe gets one record per call; nil observes nothing. Its context has
	// the values of the one given to Call and is never cancelled, so return
	// promptly.
	Observe func(context.Context, CallRecord)
	Log     LogFunc // nil discards
	Limits  Limits  // a zero field takes its default
	// Changed hears that a server's definitions that are not hidden are others
	// or their tiers are others than before: its first list, a new one, or new
	// settings of the Server.
	// ServerTools.Generation has moved then. It runs on a goroutine of its own,
	// several at once, and not after Close returned. Nil hears nothing.
	Changed func(server string)
}

// Hub holds the servers, their tool lists and their connections. It is safe for
// concurrent use.
type Hub struct {
	opts    Options
	logger  *slog.Logger
	confirm *guard.Confirmer

	ctx    context.Context // ends when Close stops waiting for calls
	cancel context.CancelFunc

	gens atomic.Uint64 // the generations given out

	closeGrace time.Duration // of each connection's pool

	mu       sync.Mutex
	closed   bool
	servers  map[string]*server
	done     chan struct{} // closed once the first Close has its answer
	closeErr error         // that answer
	unclosed []string      // the servers not closed in time

	// retired ends the closing of replaced connections, when the context given to
	// Close ends. ctx cannot: Close cancels it before that.
	retired    context.Context
	endRetired context.CancelFunc

	ops        tracker // Search, Tool and Call in flight
	background tracker // goroutines and the program's functions, by kind
}

// New checks o and returns a hub with no servers. It opens no connection.
func New(o Options) (*Hub, error) {
	if strings.TrimSpace(o.Name) == "" || strings.TrimSpace(o.Version) == "" {
		return nil, errors.New("hub: set Options.Name and Options.Version")
	}
	if o.Policy == nil {
		o.Policy = DefaultPolicy
	}
	ctx, cancel := context.WithCancel(context.Background())
	retired, endRetired := context.WithCancel(context.Background())
	h := &Hub{
		opts:    o,
		confirm: guard.NewConfirmer(guard.ConfirmerOptions{TTL: approvalTTL}),
		ctx:     ctx,
		cancel:  cancel,
		servers: map[string]*server{},
		done:    make(chan struct{}),

		closeGrace: pool.DefaultCloseGrace,

		retired:    retired,
		endRetired: endRetired,
	}
	h.logger = slog.New(&logHandler{log: h.log, closing: h.isClosed})
	return h, nil
}

// SetServers replaces the whole set. A server whose connection settings did not
// change keeps its connection; Tokens and Transport count as unchanged when ==
// says so. One invalid server refuses the set and changes nothing.
func (h *Hub) SetServers(servers []Server) error {
	if err := validate(servers); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errClosed()
	}
	next := make(map[string]*server, len(servers))
	for _, s := range servers {
		s.Tags, s.Accepted = slices.Clone(s.Tags), maps.Clone(s.Accepted)
		s.OnlyTools, s.HideTools = slices.Clone(s.OnlyTools), slices.Clone(s.HideTools)
		limits := resolveLimits(s.Limits, h.opts.Limits)
		settings := h.coreServer(s, limits)
		var l *core.Conn
		// The limits too: not all of them are in what a link is made from.
		if old := h.servers[s.Name]; old != nil && old.limits == limits && old.link.Same(settings) {
			l = old.link
		} else {
			l = h.pooledLink(settings, limits)
		}
		if l.Use(settings) {
			h.changed(s.Name) // on a goroutine, so h.mu is not held for it
		}
		next[s.Name] = &server{cfg: s, settings: settings, limits: limits, link: l}
	}
	for name, old := range h.servers {
		if now := next[name]; now == nil || now.link != old.link {
			h.retire(old.link)
		}
	}
	h.servers = next
	return nil
}

func validate(servers []Server) error {
	seen := map[string]bool{}
	for _, s := range servers {
		// "a_" and "a" would make the same ID for tools "b" and "_b".
		if servercfg.ValidateServerName(s.Name) != nil || strings.HasSuffix(s.Name, "_") {
			return fmt.Errorf("%w: %q is not a name: use at most 64 letters, digits, \".\", \"_\" and \"-\", without \"__\" or a final \"_\"",
				ErrInvalidServer, s.Name)
		}
		// The parser's error can quote the address, and so its secrets.
		if netutil.ValidateHTTPURL(s.URL) != nil {
			return fmt.Errorf("%w: server %q: give an https URL, or http to a loopback host, without user name or fragment",
				ErrInvalidServer, s.Name)
		}
		if err := servercfg.ValidateToolFilter(s.filter()); err != nil {
			return fmt.Errorf("%w: server %q: OnlyTools or HideTools: %w", ErrInvalidServer, s.Name, err)
		}
		if seen[s.Name] {
			return fmt.Errorf("%w: server %q is given twice; names must differ", ErrInvalidServer, s.Name)
		}
		seen[s.Name] = true
	}
	return nil
}

func (s Server) filter() servercfg.ToolFilter {
	return servercfg.ToolFilter{Only: s.OnlyTools, Hide: s.HideTools}
}

// retire closes a connection that is no longer used, once its calls have ended.
func (h *Hub) retire(l *core.Conn) {
	if l.RetireUnused() {
		return
	}
	h.spawn("disconnect", func() { h.disconnect(h.retired, l) })
}

// disconnect closes a connection, and keeps the name of one that Close could not
// close in time.
func (h *Hub) disconnect(ctx context.Context, l *core.Conn) {
	err := l.Close(ctx)
	if err == nil {
		return
	}
	if errors.Is(err, pool.ErrNotClosed) {
		h.keepUnclosed(l.Name)
	}
	// Last: the program's logger may not return.
	h.log(LevelWarn, "a server did not close cleanly", "server", l.Name)
}

// keepUnclosed adds to what Close reports. A replaced connection that failed to
// close before Close began is not part of that.
func (h *Hub) keepUnclosed(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		h.unclosed = append(h.unclosed, name)
	}
}

// changed tells Options.Changed. It does not wait, so a caller may hold a lock.
func (h *Hub) changed(server string) {
	if h.opts.Changed != nil {
		h.spawn("changed", func() { h.opts.Changed(server) })
	}
}

// spawn runs fn on a labelled goroutine that Close waits for. It is false once
// the hub has stopped.
func (h *Hub) spawn(kind string, fn func()) bool {
	if !h.background.add(kind) {
		return false
	}
	goroutine.Do(h.ctx, func(context.Context) {
		go func() {
			defer h.background.done(kind)
			defer h.recovered(kind)
			fn()
		}()
	})
	return true
}

// recovered ends a panic of the program's code or the hub's, and is deferred.
func (h *Hub) recovered(task string) {
	if recover() != nil {
		h.log(LevelError, "recovered from a panic", "task", task)
	}
}

// begin counts one operation, and returns a context that also ends when Close
// stops waiting.
func (h *Hub) begin(ctx context.Context) (context.Context, func(), error) {
	if !h.ops.add("call") {
		return ctx, nil, errClosed()
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(h.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
		h.ops.done("call")
	}, nil
}

func (h *Hub) isClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

func (h *Hub) server(name string) *server {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.servers[name]
}

// inScope returns the named servers, or all of them for nil, ordered by name.
func (h *Hub) inScope(names []string) []*server {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []*server
	for _, name := range slices.Sorted(maps.Keys(h.servers)) {
		if names == nil || slices.Contains(names, name) {
			out = append(out, h.servers[name])
		}
	}
	return out
}

// Close refuses new work, lets calls in flight run until ctx ends, then cancels
// them and closes the connections.
//
// ctx is how long Close may take. It returns once every connection is closed,
// every goroutine the hub started has ended and the last record has been
// observed, or else soon after ctx ends: about a second is left for an orderly
// close, also when ctx had ended before. A server not closed by then has its
// requests cancelled and its processes killed, and the error names it and wraps
// the error of ctx. With a context that never ends,
// Close waits for the calls in flight however long they take, and then a few
// seconds for the servers. When a function the program supplied does not return,
// the error names the kind of work it holds up. A later Close waits for the first
// and returns its error.
func (h *Hub) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		select {
		case <-h.done:
			return h.closeErr
		case <-ctx.Done():
			return fmt.Errorf("hub: waiting for Close: %w", ctx.Err())
		}
	}
	h.closed = true
	defer close(h.done)
	servers := h.servers
	h.mu.Unlock()
	late, stop := pool.Outlast(ctx, overrun)
	defer stop()
	defer context.AfterFunc(ctx, h.endRetired)()
	defer h.endRetired()

	h.ops.stop()
	select {
	case <-h.ops.idle():
	case <-ctx.Done():
	}
	h.cancel()

	for _, s := range servers {
		h.spawn("disconnect", func() { h.disconnect(ctx, s.link) })
	}
	h.background.stop()
	// Longer than a pool waits, so that a pool names its server first.
	grace, cancel := context.WithTimeout(late, h.closeGrace+overrun)
	defer cancel()
	for _, t := range []*tracker{&h.ops, &h.background} {
		select {
		case <-t.idle():
		case <-grace.Done():
		}
	}
	h.closeErr = h.closeReport(ctx)
	return h.closeErr
}

// closeReport says what Close left unfinished.
func (h *Hub) closeReport(ctx context.Context) error {
	h.mu.Lock()
	unclosed := slices.Clone(h.unclosed)
	h.mu.Unlock()
	var errs []error
	if len(unclosed) > 0 {
		errs = append(errs, fmt.Errorf("hub: %w", pool.NotClosed(ctx, unclosed)))
	}
	if stuck := append(h.background.running(), h.ops.running()...); len(stuck) > 0 {
		errs = append(errs, fmt.Errorf("hub: still running after Close: %s; make the program's functions return when their context ends",
			strings.Join(stuck, ", ")))
	}
	return errors.Join(errs...)
}
