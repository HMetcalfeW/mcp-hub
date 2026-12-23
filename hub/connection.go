package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/goroutine"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// overread is how many times Limits.Tools are read from a server at most, so
// that hidden tools do not use up the limit and can be shown again without a
// new read.
const overread = 10

// link is the connection to one server and the last tool list read on it. It
// outlives a SetServers that leaves the connection settings alone.
type link struct {
	name      string
	cfg       Server
	limits    Limits
	pool      *pool.Pool // of this server alone, for its own limits
	spec      pool.UpstreamSpec
	closeIdle func()

	mu      sync.Mutex
	used    bool
	set     Server               // as now set; its filter and classification
	filter  servercfg.ToolFilter // of set
	loading *load
	up      *pool.Upstream
	tools   []*mcp.Tool     // those read, each name once
	tooBig  map[string]bool // of tools, those over the definition size limit
	listed  time.Time
	read    uint64 // counts the lists taken
	failure error  // of the last load

	changed func()         // tells the program; does not wait
	gens    *atomic.Uint64 // the hub's
	gen     uint64         // 0 before a list was read
	hashes  string         // of the tools not hidden, when gen was taken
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
			RoundTripper:  h.transport(s, base),
		},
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
		MaxTools:         min(limits.Tools, math.MaxInt/overread) * overread,
		DrainOnClose:     true,
		NeutralHints:     true,
		ToolsOnly:        true,
		NoInputRounds:    true,
	})
	return l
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
func (l *link) use(s Server) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.set, l.filter = s, s.filter()
	return l.regenerate()
}

// visible returns the tools a program sees. Those not hidden are taken up to
// Limits.Tools, and leftOut counts those of them whose definition is too large.
// The caller holds mu.
func (l *link) visible() (tools []*mcp.Tool, hidden, leftOut int) {
	for _, t := range l.tools {
		switch {
		case l.filter.Hidden(t.Name) != "":
			hidden++
		case len(tools)+leftOut >= l.limits.Tools:
		case l.tooBig[t.Name]:
			leftOut++
		default:
			tools = append(tools, t)
		}
	}
	return tools, hidden, leftOut
}

// regenerate takes a new generation when the definitions of the tools not
// hidden, or their tiers, are others than before, and reports that. The caller holds mu.
func (l *link) regenerate() bool {
	if l.read == 0 {
		return false
	}
	tools, _, _ := l.visible()
	hashes := make([]string, 0, len(tools))
	for _, t := range tools {
		if c, err := classification(l.set, t); err == nil {
			hashes = append(hashes, c.Hash+string(c.Tier)+string(c.Source))
		}
	}
	slices.Sort(hashes)
	if joined := strings.Join(hashes, ""); l.gen == 0 || joined != l.hashes {
		l.hashes, l.gen = joined, l.gens.Add(1)
		return true
	}
	return false
}

// hidden names the setting that hides the tool, or returns "".
func (l *link) hidden(name string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.filter.Hidden(name)
}

func (l *link) wasUsed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *link) close(ctx context.Context) error {
	err := l.pool.Close(ctx)
	l.closeIdle()
	return err
}

// relist reads the list a server announced. A load that is running may have
// read before the notice, so another follows it.
func (h *Hub) relist(l *link) {
	h.spawn("relist", func() {
		<-h.load(l).done
		<-h.load(l).done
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
		var tools []*mcp.Tool
		if tools, err = up.FreshTools(h.ctx); err == nil {
			l.take(up, tools)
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
	l.mu.Lock()
	changed := (l.failure == nil) != (err == nil)
	l.loading, l.failure = nil, err
	ld.up, ld.err = up, err
	l.mu.Unlock()
	close(ld.done)

	switch {
	case !changed || h.ctx.Err() != nil:
	case err != nil:
		_, reason := describe(err)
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
		var tools []*mcp.Tool
		if tools, err = up.RefreshTools(ctx); err == nil {
			l.take(up, tools)
		}
	})
	return err
}

// take keeps a list read on up, unless it is the one already held.
func (l *link) take(up *pool.Upstream, tools []*mcp.Tool) {
	if l.keep(up, tools) {
		l.changed()
	}
}

// keep is take, and reports a new generation.
func (l *link) keep(up *pool.Upstream, tools []*mcp.Tool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	listed := up.Listed()
	if up == l.up && listed.Equal(l.listed) {
		return false
	}
	l.up, l.listed, l.tooBig = up, listed, map[string]bool{}
	l.read++
	l.tools = make([]*mcp.Tool, 0, len(tools))
	seen := map[string]bool{}
	for _, t := range tools {
		if t == nil || t.Name == "" || seen[t.Name] {
			continue
		}
		if raw, err := json.Marshal(t); err != nil || len(raw) > l.limits.DefinitionBytes {
			l.tooBig[t.Name] = true
		}
		seen[t.Name] = true
		l.tools = append(l.tools, t)
	}
	return l.regenerate()
}

func (l *link) status() ServerStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := ServerStatus{Name: l.name, State: StateIdle, Listed: l.listed}
	tools, hidden, leftOut := l.visible()
	s.Tools, s.Hidden = len(tools), hidden
	if l.read > 0 {
		names := make([]string, len(l.tools))
		for i, t := range l.tools {
			names[i] = t.Name
		}
		s.Unmatched = l.filter.Unmatched(names)
	}
	switch {
	case l.failure != nil:
		s.State, s.Reason = describe(l.failure)
		s.NextTry = l.pool.NextTry(l.name)
	case l.up != nil && l.up.Healthy():
		s.State = StateReady
	}
	if leftOut > 0 && s.Reason == "" {
		s.Reason = fmt.Sprintf("%d tools left out: definition over the size limit", leftOut)
	}
	return s
}

// describe says what a failed connect or list means, without the server's text.
func describe(err error) (State, string) {
	switch {
	case errors.Is(err, auth.ErrAuthRequired):
		return StateSignInRequired, "sign-in required"
	case errors.Is(err, pool.ErrResponseTooLarge):
		return StateUnavailable, "its answer is over the size limit"
	case errors.Is(err, auth.ErrForbidden):
		return StateUnavailable, "it refuses access"
	case errors.Is(err, context.DeadlineExceeded):
		return StateUnavailable, "it did not answer in time"
	default:
		return StateUnavailable, "it cannot be reached"
	}
}
