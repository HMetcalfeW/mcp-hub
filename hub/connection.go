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

// ConnOptions is what the owner of a Conn gives it.
type ConnOptions struct {
	Ctx   context.Context                   // of loads
	Spawn func(kind string, fn func()) bool // on a goroutine; false once the owner has stopped
	Log   func(slog.Level, string, ...any)
	// Changed says that the definitions or their tiers are others. It does not wait.
	Changed   func()
	OverLimit func(tools int) // says that tools are left out for Server.Tools
	Gens      *atomic.Uint64  // the generations given out to all of the owner's connections
}

// Conn is the connection to one server and the last tool list read on it. It
// outlives settings that differ only in what a list is classified by.
type Conn struct {
	ConnOptions
	Name      string
	made      core.Server // what the connection was made from
	Pool      *pool.Pool  // of this server alone; the owner sets it before any use
	spec      pool.UpstreamSpec
	wire      *tokenTransport
	closeIdle func()

	mu      sync.Mutex
	used    bool
	set     core.Server // as now set; its filter and classification
	retired bool        // replaced before its first use, so never to connect
	loading *Load
	up      *pool.Upstream
	read    *pool.Lists // the list last taken from up; nil before any
	tools   toolSet     // what set makes of it
	warned  bool        // about tools over Server.Tools

	cause string // why the last load failed; empty when it did not
	code  int    // the HTTP status of that failure
}

// toolSet is one list and what one Server's settings make of it. It is replaced
// and never changed, so its slices and map are read without Conn.mu.
type toolSet struct {
	usable  []*mcp.Tool // those read within the size limit, each name once
	tooBig  []string    // names of the definitions over it
	unnamed int         // tools without a name of their own, or unreadable

	entries      map[string]*Entry // of those not hidden, up to Server.Tools
	hidden, over int               // of usable, those hidden and those past the limit
	gen          uint64            // 0 before a list was read
}

// Entry is a listed tool with what one server's settings make of it.
type Entry struct {
	Def    *mcp.Tool
	Tier   guard.Tier
	Source catalog.TierSource
	Hash   string
	Doc    catalog.Doc
}

func newEntry(set core.Server, def *mcp.Tool) *Entry {
	c, err := core.Classify(set.Target(def.Name), def)
	if err != nil {
		return nil
	}
	return &Entry{
		Def: def, Tier: c.Tier, Source: c.Source, Hash: c.Hash,
		Doc: catalog.NewDoc(set.Spec.Name, set.Tags, def),
	}
}

// Load is one connect and tools/list, shared by all who need it.
type Load struct {
	Done chan struct{}  // closed once Up and Err are set
	Up   *pool.Upstream // nil where no connection was made
	Err  error
}

// NewConn is a connection to s, which connects at its first load.
func NewConn(s core.Server, o ConnOptions) *Conn {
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
	return &Conn{ConnOptions: o, Name: s.Spec.Name, made: s, spec: spec, wire: wire, closeIdle: closeIdle}
}

// Same reports that l is a connection for s: s differs at most in what a list is
// classified by.
func (l *Conn) Same(s core.Server) bool {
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

// Use takes the settings of the Server now set, and reports a new generation.
// A list is classified again only for other settings than it was classified by.
func (l *Conn) Use(s core.Server) bool {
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
func (l *Conn) classify(next toolSet) bool {
	next.entries, next.hidden, next.over = map[string]*Entry{}, 0, 0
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
	moved := next.gen == 0 || !maps.EqualFunc(l.tools.entries, next.entries, func(a, b *Entry) bool {
		return a.Hash == b.Hash && a.Tier == b.Tier && a.Source == b.Source
	})
	if moved {
		next.gen = l.Gens.Add(1)
	}
	l.tools = next
	return moved
}

// Hidden names the setting that hides the tool, or returns "".
func (l *Conn) Hidden(name string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.set.Filter.Hidden(name)
}

// List returns the tools that are not hidden, their generation, and false before
// a list was ever read. The map is not to be changed.
func (l *Conn) List() (map[string]*Entry, uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tools.entries, l.tools.gen, l.read != nil
}

// RetireUnused is true when nothing has used l, and keeps it so.
func (l *Conn) RetireUnused() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.retired = !l.used
	return l.retired
}

// Close closes Pool, which lets calls in flight finish until ctx ends, and the
// idle connections of a transport made here.
func (l *Conn) Close(ctx context.Context) error {
	err := l.Pool.Close(ctx)
	l.closeIdle()
	return err
}

// Relist reads the list a server announced, once. The pool passes notices on
// no faster than a list may be read, so a server cannot have it read more often.
func (l *Conn) Relist() {
	l.Spawn("relist", func() {
		l.mu.Lock()
		up := l.up
		l.mu.Unlock()
		if up == nil || !up.Healthy() {
			l.Load() // a first read that is running, or a new connection
			return
		}
		// A read that fails leaves the list known to be old, and the next use
		// reads it.
		_ = l.Refresh(l.Ctx, up)
	})
}

// Load connects if needed and reads the tool list again if it is old. It does
// not wait; concurrent callers get the same load.
func (l *Conn) Load() *Load {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.loading != nil {
		return l.loading
	}
	ld := &Load{Done: make(chan struct{})}
	if l.retired {
		ld.Err = pool.ErrPoolClosed
		close(ld.Done)
		return ld
	}
	l.loading, l.used = ld, true
	if !l.Spawn("connect", func() { l.runLoad(ld) }) {
		l.loading, ld.Err = nil, pool.ErrPoolClosed
		close(ld.Done)
	}
	return ld
}

func (l *Conn) runLoad(ld *Load) {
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
		if up, err = l.Pool.Acquire(l.Ctx, "", "", l.spec); err != nil {
			break
		}
		if err = l.Freshen(l.Ctx, up); err == nil {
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

func (l *Conn) finishLoad(ld *Load, up *pool.Upstream, err error) {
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
	ld.Up, ld.Err = up, err
	l.mu.Unlock()
	close(ld.Done)

	switch {
	case !changed || l.Ctx.Err() != nil || errors.Is(err, pool.ErrPoolClosed): // closed by the hub or by SetServers
	case err != nil:
		_, reason := describe(cause, code)
		l.Log(slog.LevelWarn, "server not usable", "server", l.Name, "reason", reason)
	default:
		l.Log(slog.LevelInfo, "server usable again", "server", l.Name)
	}
}

// Connect waits for a load and returns its connection.
func (l *Conn) Connect(ctx context.Context) (*pool.Upstream, error) {
	ld := l.Load()
	select {
	case <-ld.Done:
		return ld.Up, ld.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Refresh reads the list again whatever its age.
func (l *Conn) Refresh(ctx context.Context, up *pool.Upstream) error {
	var err error
	goroutine.Do(ctx, func(ctx context.Context) {
		if _, err = up.RefreshTools(ctx); err == nil {
			l.Take(up)
		}
	})
	return err
}

// Freshen reads the list again if it may be old, and keeps it. A server that
// reports a change during every read is taken at what was read last.
func (l *Conn) Freshen(ctx context.Context, up *pool.Upstream) error {
	if _, err := up.FreshTools(ctx); err != nil && !errors.Is(err, pool.ErrListChanged) {
		return err
	}
	l.Take(up)
	return nil
}

// Take keeps the newest list of up, unless it is the one already held.
func (l *Conn) Take(up *pool.Upstream) {
	if l.keep(up) {
		l.Changed()
	}
}

// keep is Take, and reports a new generation.
func (l *Conn) keep(up *pool.Upstream) bool {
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
		l.Log(slog.LevelInfo, "server listed", "server", l.Name, "tools", count, "protocol_version", up.ProtocolVersion())
	}
	if warn {
		l.OverLimit(over)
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

// Status is the server now, without touching the network.
func (l *Conn) Status() core.Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	set := l.tools
	s := core.Status{Name: l.Name, State: core.StateIdle, Tools: len(set.entries), Hidden: set.hidden, OverLimit: set.over, Unusable: set.unnamed}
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
		s.NextTry = l.Pool.NextTry(l.Name)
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

// WhyUnready is why a server could not be connected to or listed: the cause, the
// status it answered with, and what the cause means in words.
func WhyUnready(err error) (cause string, code int, reason string) {
	cause, code = causeOfUnready(err)
	_, reason = describe(cause, code)
	return cause, code, reason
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
