package hub

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/failure"
	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// linkOptions is what the owner of a link gives it.
type linkOptions struct {
	ctx   context.Context                   // of loads
	spawn func(kind string, fn func()) bool // on a goroutine; false once the owner has stopped
	log   func(slog.Level, string, ...any)
	// changed says that the definitions or their tiers are others. It does not wait.
	changed   func()
	overLimit func(tools int) // says that tools are left out for Server.Tools
	gens      *atomic.Uint64  // the generations given out to all of the owner's links
}

// link is the connection to one server and the last tool list read on it. It
// outlives settings that differ only in what a list is classified by.
type link struct {
	linkOptions
	name      string
	made      core.Server // what the connection was made from
	pool      *pool.Pool  // of this server alone; the owner sets it before any use
	spec      pool.UpstreamSpec
	wire      *tokenTransport
	closeIdle func()

	mu      sync.Mutex
	used    bool
	set     core.Server // as now set; its filter and classification
	retired bool        // replaced before its first use, so never to connect
	loading *load
	up      *pool.Upstream
	read    *pool.Lists // the list last taken from up; nil before any
	tools   toolSet     // what set makes of it
	warned  bool        // about tools over Server.Tools

	cause string // why the last load failed; empty when it did not
	code  int    // the HTTP status of that failure
}

// toolSet is one list and what one Server's settings make of it. It is replaced
// and never changed, so its slices and map are read without link.mu.
type toolSet struct {
	usable  []*mcp.Tool // those read within the size limit, each name once
	tooBig  []string    // names of the definitions over it
	unnamed int         // tools without a name of their own, or unreadable

	entries      map[string]*entry // of those not hidden, up to Server.Tools
	hidden, over int               // of usable, those hidden and those past the limit
	gen          uint64            // 0 before a list was read
}

// entry is a listed tool with what one server's settings make of it.
type entry struct {
	def    *mcp.Tool
	tier   guard.Tier
	source catalog.TierSource
	hash   string
	doc    catalog.Doc
}

func newEntry(set core.Server, def *mcp.Tool) *entry {
	c, err := core.Classify(set.Target(def.Name), def)
	if err != nil {
		return nil
	}
	return &entry{
		def: def, tier: c.Tier, source: c.Source, hash: c.Hash,
		doc: catalog.NewDoc(set.Spec.Name, set.Tags, def),
	}
}

// load is one connect and tools/list, shared by all who need it.
type load struct {
	done chan struct{}
	up   *pool.Upstream
	err  error
}

// newLink is a link to s, which connects at its first load.
func newLink(s core.Server, o linkOptions) *link {
	base, closeIdle := s.Transport, func() {}
	if base == nil {
		base = http.DefaultTransport
		if t, ok := base.(*http.Transport); ok {
			clone := t.Clone()
			base, closeIdle = clone, clone.CloseIdleConnections
		}
	}
	wire := newTransport(s, base)
	spec := s.Spec
	spec.RoundTripper = wire
	return &link{linkOptions: o, name: s.Spec.Name, made: s, spec: spec, wire: wire, closeIdle: closeIdle}
}

// same reports that l is a connection for s: s differs at most in what a list is
// classified by.
func (l *link) same(s core.Server) bool {
	return l.made.Spec.Equal(s.Spec) && l.made.Tools == s.Tools && l.made.DefinitionBytes == s.DefinitionBytes &&
		sameValue(l.made.Tokens, s.Tokens) && sameValue(l.made.Transport, s.Transport)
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
func (l *link) use(s core.Server) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	same := sameForTools(l.set, s)
	l.set = s
	return !same && l.read != nil && l.classify(l.tools)
}

// sameForTools reports that a and b make the same of a list: they agree in every
// field that classify reads and that same lets differ.
func sameForTools(a, b core.Server) bool {
	return a.TrustAnnotations == b.TrustAnnotations && maps.Equal(a.Accepted, b.Accepted) &&
		slices.Equal(a.Tags, b.Tags) &&
		slices.Equal(a.Filter.Only, b.Filter.Only) && slices.Equal(a.Filter.Hide, b.Filter.Hide)
}

// classify makes l.tools of the list in next, and reports a new generation: the
// definitions of the tools not hidden, or their tiers, are others than before.
// Server.Tools bounds those not hidden. The caller holds mu.
func (l *link) classify(next toolSet) bool {
	next.entries, next.hidden, next.over = map[string]*entry{}, 0, 0
	visible := 0
	for _, t := range next.usable {
		switch {
		case l.set.Filter.Hidden(t.Name) != "":
			next.hidden++
		case visible < l.set.Tools:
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
	return l.set.Filter.Hidden(name)
}

// list returns the tools that are not hidden, their generation, and false before
// a list was ever read. The map is not to be changed.
func (l *link) list() (map[string]*entry, uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tools.entries, l.tools.gen, l.read != nil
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
func (l *link) relist() {
	l.spawn("relist", func() {
		l.mu.Lock()
		up := l.up
		l.mu.Unlock()
		if up == nil || !up.Healthy() {
			l.load() // a first read that is running, or a new connection
			return
		}
		// A read that fails leaves the list known to be old, and the next use
		// reads it.
		_ = l.refresh(l.ctx, up)
	})
}

// load connects if needed and reads the tool list again if it is old. It does
// not wait; concurrent callers get the same load.
func (l *link) load() *load {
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
	if !l.spawn("connect", func() { l.runLoad(ld) }) {
		l.loading, ld.err = nil, pool.ErrPoolClosed
		close(ld.done)
	}
	return ld
}

func (l *link) runLoad(ld *load) {
	finished := false
	defer func() {
		// Only a panic gets here unfinished; the waiters still need an answer.
		if !finished {
			l.finishLoad(ld, nil, errors.New("internal error"))
		}
	}()
	var (
		up  *pool.Upstream
		err error
	)
	for range 2 {
		if up, err = l.pool.Acquire(l.ctx, "", "", l.spec); err != nil {
			break
		}
		if err = l.freshen(l.ctx, up); err == nil {
			break
		}
		if up.Healthy() {
			break
		}
		// The connection was lost. Listing again is safe.
	}
	finished = true
	l.finishLoad(ld, up, err)
}

func (l *link) finishLoad(ld *load, up *pool.Upstream, err error) {
	// Before the lock: this reads err, which runs the methods of the program's
	// errors.
	var (
		cause string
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
	case !changed || l.ctx.Err() != nil || errors.Is(err, pool.ErrPoolClosed): // closed by the hub or by SetServers
	case err != nil:
		_, reason := describe(cause, code)
		l.log(slog.LevelWarn, "server not usable", "server", l.name, "reason", reason)
	default:
		l.log(slog.LevelInfo, "server usable again", "server", l.name)
	}
}

// connect waits for a load and returns its connection.
func (l *link) connect(ctx context.Context) (*pool.Upstream, error) {
	ld := l.load()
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
	usable, tooBig, unnamed := sift(read.Tools(), l.set.DefinitionBytes)
	moved := l.classify(toolSet{usable: usable, tooBig: tooBig, unnamed: unnamed})
	count, over := len(l.tools.entries), l.tools.over
	warn := over > 0 && !l.warned
	l.warned = l.warned || warn
	l.mu.Unlock()

	// Not under the lock: the program's logger may ask for the status.
	if first {
		l.log(slog.LevelInfo, "server listed", "server", l.name, "tools", count, "protocol_version", up.ProtocolVersion())
	}
	if warn {
		l.overLimit(over)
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

func (l *link) status() core.Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	set := l.tools
	s := core.Status{Name: l.name, State: core.StateIdle, Tools: len(set.entries), Hidden: set.hidden, OverLimit: set.over, Unusable: set.unnamed}
	if l.read != nil {
		s.Listed = l.read.ToolsReadAt()
		names := slices.Clone(set.tooBig)
		for _, t := range set.usable {
			names = append(names, t.Name)
		}
		s.Unmatched = l.set.Filter.Unmatched(names)
	}
	if l.up != nil {
		s.ProtocolVersion = l.up.ProtocolVersion()
		name, version := l.up.ServerInfo()
		s.ServerInfo = core.ServerInfo{Name: clip(name), Version: clip(version)}
	}
	signedOut, code := l.wire.signedOut()
	gone := l.wire.unreached()
	switch {
	case l.cause != "":
		s.Cause, s.HTTPStatus = l.cause, l.code
		s.State, s.Reason = describe(l.cause, l.code)
		s.NextTry = l.pool.NextTry(l.name)
	case signedOut:
		s.Cause, s.HTTPStatus = "sign_in", code
		s.State, s.Reason = describe(s.Cause, code)
	case gone != "":
		s.Cause = gone
		s.State, s.Reason = describe(gone, 0)
	case l.up != nil && l.up.Healthy():
		s.State = core.StateReady
	}
	for _, name := range set.tooBig {
		if l.set.Filter.Hidden(name) == "" {
			s.TooLarge++
		}
	}
	return s
}

// clip bounds a string a server wrote.
func clip(s string) string {
	const most = 128
	if len(s) <= most {
		return s
	}
	return strings.ToValidUTF8(s[:most], "")
}

// causeOfUnready is why a server could not be connected to or listed, and the
// status it answered with. err carries what the requests of that connect or list
// met. What else its connection sends, such as an event stream, is not among them.
func causeOfUnready(err error) (string, int) {
	_, status, wire := pool.TraceOf(err, &pool.Trace{}).Result()
	return failure.CauseOf(err, wire, status)
}

// describe says what a cause means, without the server's text.
func describe(cause string, code int) (core.State, string) {
	if cause == "sign_in" {
		return core.StateSignInRequired, "sign-in required"
	}
	reason := map[string]string{
		"dns":         "its host name does not resolve",
		"unreachable": "no connection could be made",
		"tls":         "the TLS connection failed",
		"timeout":     "it did not answer in time",
		"too_large":   "its answer is over the size limit",
		"forbidden":   "it refuses access",
		"protocol":    "it does not answer as an MCP server",
		"closed":      "its connection was closed",
	}[cause]
	switch {
	case cause == "http":
		reason = "it answers HTTP " + strconv.Itoa(code)
	case reason == "":
		reason = "it cannot be reached"
	}
	return core.StateUnavailable, reason
}
