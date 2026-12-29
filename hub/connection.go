package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// link is the connection to one server and the last tool list read on it. It
// outlives a SetServers that leaves the connection settings alone.
type link struct {
	name      string
	cfg       Server
	limits    Limits
	pool      *pool.Pool // of this server alone, for its own limits
	spec      pool.UpstreamSpec
	wire      *tokenTransport
	log       func(Level, string, ...any)
	closeIdle func()

	mu      sync.Mutex
	used    bool
	set     Server               // as now set; its filter and classification
	filter  servercfg.ToolFilter // of set
	retired bool                 // replaced before its first use, so never to connect
	loading *load
	up      *pool.Upstream
	read    *pool.Lists // the list last taken from up; nil before any
	tools   toolSet     // what set makes of it
	warned  bool        // about tools over Limits.Tools

	cause Cause // why the last load failed; empty when it did not
	code  int   // the HTTP status of that failure

	changed func()         // tells the program; does not wait
	gens    *atomic.Uint64 // the hub's
}

// toolSet is one list and what one Server's settings make of it. It is replaced
// and never changed, so its slices and map are read without link.mu.
type toolSet struct {
	usable  []*mcp.Tool // those read within the size limit, each name once
	tooBig  []string    // names of the definitions over it
	unnamed int         // tools without a name of their own, or unreadable

	entries      map[string]*entry // of those not hidden, up to Limits.Tools
	hidden, over int               // of usable, those hidden and those past the limit
	gen          uint64            // 0 before a list was read
}

// load is one connect and tools/list, shared by all who need it.
type load struct {
	done chan struct{}
	up   *pool.Upstream
	err  error
}

func (h *Hub) newLink(s Server, limits Limits) *link {
	base, closeIdle := s.Transport, func() {}
	if base == nil {
		base = http.DefaultTransport
		if t, ok := base.(*http.Transport); ok {
			clone := t.Clone()
			base, closeIdle = clone, clone.CloseIdleConnections
		}
	}
	wire := h.transport(s, base)
	l := &link{
		name:    s.Name,
		cfg:     s,
		limits:  limits,
		gens:    &h.gens,
		changed: func() { h.changed(s.Name) },
		spec: pool.UpstreamSpec{
			Name:          s.Name,
			Transport:     pool.TransportHTTP,
			URL:           s.URL,
			MaxInflight:   limits.Inflight,
			ResponseBytes: limits.ResponseBytes,
			RoundTripper:  wire,
		},
		wire:      wire,
		log:       h.log,
		closeIdle: closeIdle,
	}
	// A program that asked to hear of changes hears of an announced one without
	// having to ask for the list.
	var events *pool.UpstreamEventCallbacks
	if h.opts.Changed != nil {
		events = &pool.UpstreamEventCallbacks{OnToolListChanged: func(string, string) { h.relist(l) }}
	}
	l.pool = pool.New(pool.Options{
		ClientInfo:       &mcp.Implementation{Name: h.opts.Name, Version: h.opts.Version},
		Logger:           h.logger,
		Events:           events,
		ConnectTimeout:   limits.Connect,
		ListToolsTimeout: limits.List,
		Fresh:            limits.Fresh,
		RetryMax:         limits.RetryMax,
		MaxTools:         readBound(limits.Tools),
		CloseGrace:       h.closeGrace,
		NeutralHints:     true,
		ToolsOnly:        true,
		NoInputRounds:    true,
	})
	return l
}

// readBound is how many tools are read from a server that may use n. The rest
// are counted, so that a person can be told what is missing, and a hidden tool
// can be shown again without a new read.
func readBound(n int) int {
	return 10 * min(n, math.MaxInt/10)
}

func (l *link) same(s Server, limits Limits) bool {
	return l.cfg.URL == s.URL && l.limits == limits &&
		sameValue(l.cfg.Tokens, s.Tokens) && sameValue(l.cfg.Transport, s.Transport)
}

// sameValue is a == b, and false where that would panic.
func sameValue(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return reflect.ValueOf(a).Comparable() && a == b
}

// use takes the settings of the Server now set, and reports a new generation.
// A list is classified again only for other settings than it was classified by.
func (l *link) use(s Server) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	same := sameForTools(l.set, s)
	l.set, l.filter = s, s.filter()
	return !same && l.read != nil && l.classify(l.tools)
}

// sameForTools reports that a and b make the same of a list: they agree in every
// field that classify reads. Name and Limits are those of the link already.
func sameForTools(a, b Server) bool {
	return a.TrustAnnotations == b.TrustAnnotations && maps.Equal(a.Accepted, b.Accepted) &&
		slices.Equal(a.Tags, b.Tags) &&
		slices.Equal(a.OnlyTools, b.OnlyTools) && slices.Equal(a.HideTools, b.HideTools)
}

// classify makes l.tools of the list in next, and reports a new generation: the
// definitions of the tools not hidden, or their tiers, are others than before.
// Limits.Tools bounds those not hidden. The caller holds mu.
func (l *link) classify(next toolSet) bool {
	next.entries, next.hidden, next.over = map[string]*entry{}, 0, 0
	visible := 0
	for _, t := range next.usable {
		switch {
		case l.filter.Hidden(t.Name) != "":
			next.hidden++
		case visible < l.limits.Tools:
			visible++
			if e := newEntry(l.set, t); e != nil {
				next.entries[t.Name] = e
			}
		default:
			next.over++
		}
	}
	next.gen = l.tools.gen
	moved := next.gen == 0 || !maps.EqualFunc(l.tools.entries, next.entries, func(a, b *entry) bool {
		return a.hash == b.hash && a.tier == b.tier && a.source == b.source
	})
	if moved {
		next.gen = l.gens.Add(1)
	}
	l.tools = next
	return moved
}

// hidden names the setting that hides the tool, or returns "".
func (l *link) hidden(name string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.filter.Hidden(name)
}

// retireUnused is true when nothing has used l, and keeps it so.
func (l *link) retireUnused() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.retired = !l.used
	return l.retired
}

func (l *link) close(ctx context.Context) error {
	err := l.pool.Close(ctx)
	l.closeIdle()
	return err
}

// relist reads the list a server announced, once. The pool passes notices on
// no faster than a list may be read, so a server cannot have it read more often.
func (h *Hub) relist(l *link) {
	h.spawn("relist", func() {
		l.mu.Lock()
		up := l.up
		l.mu.Unlock()
		if up == nil || !up.Healthy() {
			h.load(l) // a first read that is running, or a new connection
			return
		}
		// A read that fails leaves the list known to be old, and the next use
		// reads it.
		_ = l.refresh(h.ctx, up)
	})
}

// load connects if needed and reads the tool list again if it is old. It does
// not wait; concurrent callers get the same load.
func (h *Hub) load(l *link) *load {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.loading != nil {
		return l.loading
	}
	ld := &load{done: make(chan struct{})}
	if l.retired {
		ld.err = pool.ErrPoolClosed
		close(ld.done)
		return ld
	}
	l.loading, l.used = ld, true
	if !h.spawn("connect", func() { h.runLoad(l, ld) }) {
		l.loading, ld.err = nil, pool.ErrPoolClosed
		close(ld.done)
	}
	return ld
}

func (h *Hub) runLoad(l *link, ld *load) {
	finished := false
	defer func() {
		// Only a panic gets here unfinished; the waiters still need an answer.
		if !finished {
			h.finishLoad(l, ld, nil, errors.New("internal error"))
		}
	}()
	var (
		up  *pool.Upstream
		err error
	)
	for range 2 {
		if up, err = l.pool.Acquire(h.ctx, "", "", l.spec); err != nil {
			break
		}
		if err = l.freshen(h.ctx, up); err == nil {
			break
		}
		if up.Healthy() {
			break
		}
		// The connection was lost. Listing again is safe.
	}
	finished = true
	h.finishLoad(l, ld, up, err)
}

func (h *Hub) finishLoad(l *link, ld *load, up *pool.Upstream, err error) {
	// Before the lock: this reads err, which runs the methods of the program's
	// errors.
	var (
		cause Cause
		code  int
	)
	if err != nil {
		cause, code = causeOfUnready(err)
	}
	l.mu.Lock()
	changed := (l.cause == "") != (err == nil)
	l.loading, l.cause, l.code = nil, cause, code
	ld.up, ld.err = up, err
	l.mu.Unlock()
	close(ld.done)

	switch {
	case !changed || h.ctx.Err() != nil || errors.Is(err, pool.ErrPoolClosed): // closed by the hub or by SetServers
	case err != nil:
		_, reason := describe(cause, code)
		h.log(LevelWarn, "server not usable", "server", l.name, "reason", reason)
	default:
		h.log(LevelInfo, "server usable again", "server", l.name)
	}
}

// connect waits for a load and returns its connection.
func (h *Hub) connect(ctx context.Context, l *link) (*pool.Upstream, error) {
	ld := h.load(l)
	select {
	case <-ld.done:
		return ld.up, ld.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// refresh reads the list again whatever its age.
func (l *link) refresh(ctx context.Context, up *pool.Upstream) error {
	var err error
	goroutine.Do(ctx, func(ctx context.Context) {
		if _, err = up.RefreshTools(ctx); err == nil {
			l.take(up)
		}
	})
	return err
}

// freshen reads the list again if it may be old, and keeps it. A server that
// reports a change during every read is taken at what was read last.
func (l *link) freshen(ctx context.Context, up *pool.Upstream) error {
	if _, err := up.FreshTools(ctx); err != nil && !errors.Is(err, pool.ErrListChanged) {
		return err
	}
	l.take(up)
	return nil
}

// take keeps the newest list of up, unless it is the one already held.
func (l *link) take(up *pool.Upstream) {
	if l.keep(up) {
		l.changed()
	}
}

// keep is take, and reports a new generation.
func (l *link) keep(up *pool.Upstream) bool {
	l.mu.Lock()
	// Asked for under the lock, so that an older list never replaces a newer one.
	read := up.Lists()
	if up == l.up && l.read != nil && read.Version() == l.read.Version() {
		l.mu.Unlock()
		return false
	}
	first := l.read == nil
	l.up, l.read = up, read
	usable, tooBig, unnamed := sift(read.Tools(), l.limits.DefinitionBytes)
	moved := l.classify(toolSet{usable: usable, tooBig: tooBig, unnamed: unnamed})
	count, over := len(l.tools.entries), l.tools.over
	warn := over > 0 && !l.warned
	l.warned = l.warned || warn
	l.mu.Unlock()

	// Not under the lock: the program's logger may ask for the status.
	if first {
		l.log(LevelInfo, "server listed", "server", l.name, "tools", count, "protocol_version", up.ProtocolVersion())
	}
	if warn {
		l.log(LevelWarn, "tools left out: the server lists more than Limits.Tools", "server", l.name, "tools", over)
	}
	return moved
}

// sift returns the tools that can be decided on, the names of those whose
// definition is over the limit, and how many have no name of their own or cannot
// be encoded.
func sift(tools []*mcp.Tool, limit int) (usable []*mcp.Tool, tooBig []string, unusable int) {
	usable = make([]*mcp.Tool, 0, len(tools))
	seen := map[string]bool{}
	for _, t := range tools {
		if t == nil || t.Name == "" || seen[t.Name] {
			unusable++
			continue
		}
		// What encodes can be classified and hashed.
		switch raw, err := json.Marshal(t); {
		case err != nil:
			unusable++
		case len(raw) > limit:
			tooBig = append(tooBig, t.Name)
		default:
			seen[t.Name] = true
			usable = append(usable, t)
		}
	}
	return usable, tooBig, unusable
}

func (l *link) status() ServerStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	set := l.tools
	s := ServerStatus{Name: l.name, State: StateIdle, Tools: len(set.entries), Hidden: set.hidden, OverLimit: set.over, Unusable: set.unnamed}
	if l.read != nil {
		s.Listed = l.read.ToolsReadAt()
		names := slices.Clone(set.tooBig)
		for _, t := range set.usable {
			names = append(names, t.Name)
		}
		s.Unmatched = l.filter.Unmatched(names)
	}
	if l.up != nil {
		s.ProtocolVersion = l.up.ProtocolVersion()
		name, version := l.up.ServerInfo()
		s.ServerInfo = ServerInfo{Name: clip(name), Version: clip(version)}
	}
	signedOut, code := l.wire.signedOut()
	gone := l.wire.unreached()
	switch {
	case l.cause != "":
		s.Cause, s.HTTPStatus = l.cause, l.code
		s.State, s.Reason = describe(l.cause, l.code)
		s.NextTry = l.pool.NextTry(l.name)
	case signedOut:
		s.Cause, s.HTTPStatus = CauseSignIn, code
		s.State, s.Reason = describe(CauseSignIn, code)
	case gone != "":
		s.Cause = gone
		s.State, s.Reason = describe(gone, 0)
	case l.up != nil && l.up.Healthy():
		s.State = StateReady
	}
	if s.Reason == "" {
		tooLarge := 0
		for _, name := range set.tooBig {
			if l.filter.Hidden(name) == "" {
				tooLarge++
			}
		}
		s.Reason = leftOut(set.over, tooLarge, set.unnamed)
	}
	return s
}

// leftOut says which of a server's tools cannot be used.
func leftOut(over, tooLarge, unusable int) string {
	var why []string
	if over > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: over Limits.Tools", over))
	}
	if tooLarge > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: definition over the size limit", tooLarge))
	}
	if unusable > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: name missing or listed twice, or definition unreadable", unusable))
	}
	return strings.Join(why, "; ")
}

// clip bounds a string a server wrote.
func clip(s string) string {
	const most = 128
	if len(s) <= most {
		return s
	}
	return strings.ToValidUTF8(s[:most], "")
}

// describe says what a cause means, without the server's text.
func describe(cause Cause, code int) (State, string) {
	if cause == CauseSignIn {
		return StateSignInRequired, "sign-in required"
	}
	reason := map[Cause]string{
		CauseDNS:         "its host name does not resolve",
		CauseUnreachable: "no connection could be made",
		CauseTLS:         "the TLS connection failed",
		CauseTimeout:     "it did not answer in time",
		CauseTooLarge:    "its answer is over the size limit",
		CauseForbidden:   "it refuses access",
		CauseProtocol:    "it does not answer as an MCP server",
		CauseClosed:      "its connection was closed",
	}[cause]
	switch {
	case cause == CauseHTTP:
		reason = "it answers HTTP " + strconv.Itoa(code)
	case reason == "":
		reason = "it cannot be reached"
	}
	return StateUnavailable, reason
}
