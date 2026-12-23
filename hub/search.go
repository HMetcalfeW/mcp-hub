package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
)

const (
	defaultMatches = 20
	defaultWait    = 2 * time.Second
)

// Tool is one tool as the hub knows it.
type Tool struct {
	ID         string // <server>__<tool>
	Server     string
	Definition *mcp.Tool // a copy of what the server sent
	Tier       Tier
	TierSource TierSource
	ClaimsRead bool // the server says read-only, whether or not that is believed
	// Hash is SHA-256 over the definition's name, title, description, input and
	// output schemas and annotations: what says what the tool does. It leaves
	// out _meta and icons, so a change of those alone voids no approval or
	// Server.Accepted entry, though a client that is given them may act on them.
	// A program that passes them on removes them, or compares them itself with
	// what a person last saw and asks again when they differ.
	Hash string
}

// SearchRequest is one search.
type SearchRequest struct {
	Query   string
	Servers []string      // nil is every server
	Limit   int           // 0 is 20; negative is no limit
	Wait    time.Duration // 0 is 2s: how long to wait for tool lists being read; negative is not at all
}

// SearchResult is the ranked matches and what could not be searched.
type SearchResult struct {
	Matches     []Match
	Matched     int            // before Limit
	Tools       int            // in scope
	Unavailable []ServerStatus // servers whose tools are missing from this answer
}

// Match is one hit. Scores compare only within one result.
type Match struct {
	Tool  Tool
	Score float64
}

// server is one Server as set, over its connection.
type server struct {
	cfg  Server
	link *link

	// Guarded by link.mu.
	read    uint64 // the list entries were made from
	gen     uint64 // and its generation
	entries map[string]*entry

	listing    []Tool // List's copies, made at listingGen
	listingGen uint64
}

// entry is a listed tool with what one server's settings make of it.
type entry struct {
	def    *mcp.Tool
	tier   Tier
	source TierSource
	hash   string
	doc    catalog.Doc
}

// list returns the server's tools that are not hidden, and false before a list was ever read.
func (s *server) list() (map[string]*entry, bool) {
	l := s.link
	l.mu.Lock()
	defer l.mu.Unlock()
	return s.listLocked()
}

// listLocked is list for a caller that holds link.mu.
func (s *server) listLocked() (map[string]*entry, bool) {
	l := s.link
	if s.read != l.read || s.gen != l.gen {
		s.read, s.gen = l.read, l.gen
		tools, _, _ := l.visible()
		s.entries = make(map[string]*entry, len(tools))
		for _, def := range tools {
			if e := classify(l.set, def); e != nil {
				s.entries[def.Name] = e
			}
		}
	}
	return s.entries, l.read > 0
}

// classification is the engine's, for a tool of set not being called.
func classification(set Server, def *mcp.Tool) (catalog.Classification, error) {
	target := (&server{cfg: set}).target(def.Name)
	c, err := catalog.Classify(def, false, target.Overrides)
	if err == nil && !set.TrustAnnotations {
		c = c.Distrust(def.Name, false)
	}
	return c, err
}

func classify(set Server, def *mcp.Tool) *entry {
	c, err := classification(set, def)
	if err != nil {
		return nil
	}
	return &entry{
		def: def, tier: Tier(c.Tier), source: TierSource(c.Source), hash: c.Hash,
		doc: catalog.NewDoc(set.Name, set.Tags, def),
	}
}

func (s *server) tool(def *mcp.Tool, tier Tier, source TierSource, hash string) Tool {
	return Tool{
		ID:         catalog.CanonicalToolID(s.cfg.Name, def.Name),
		Server:     s.cfg.Name,
		Definition: copyTool(def),
		Tier:       tier,
		TierSource: source,
		ClaimsRead: def.Annotations != nil && def.Annotations.ReadOnlyHint,
		Hash:       hash,
	}
}

// copyTool keeps the program from changing what the hub holds.
func copyTool(def *mcp.Tool) *mcp.Tool {
	out := &mcp.Tool{}
	raw, err := json.Marshal(def)
	if err != nil || json.Unmarshal(raw, out) != nil {
		return &mcp.Tool{Name: def.Name} // a definition that was decoded encodes again
	}
	return out
}

// Search ranks tools against q.Query; an empty query lists them by ID. A server
// that cannot be read is reported in the result and fails nothing.
func (h *Hub) Search(ctx context.Context, q SearchRequest) (SearchResult, error) {
	ctx, end, err := h.begin(ctx)
	if err != nil {
		return SearchResult{}, err
	}
	defer end()

	servers := h.inScope(q.Servers)
	if err := h.await(ctx, "search", servers, q.Wait); err != nil {
		return SearchResult{}, err
	}

	var (
		out  SearchResult
		docs []catalog.Doc
	)
	found := map[string]func() Tool{}
	for _, s := range servers {
		entries, listed := s.list()
		if !listed {
			out.Unavailable = append(out.Unavailable, s.link.status())
			continue
		}
		for name, e := range entries {
			docs = append(docs, e.doc)
			found[catalog.CanonicalToolID(s.cfg.Name, name)] = func() Tool {
				return s.tool(e.def, e.tier, e.source, e.hash)
			}
		}
	}
	out.Tools = len(docs)
	hits := catalog.Rank(docs, strings.TrimSpace(q.Query))
	out.Matched = len(hits)
	limit := q.Limit
	if limit == 0 {
		limit = defaultMatches
	}
	if limit > 0 && limit < len(hits) {
		hits = hits[:limit]
	}
	for _, hit := range hits {
		out.Matches = append(out.Matches, Match{Tool: found[hit.ID](), Score: hit.Score})
	}
	return out, nil
}

// await reads the lists that need it, waiting at most wait.
func (h *Hub) await(ctx context.Context, op string, servers []*server, wait time.Duration) error {
	if wait == 0 {
		wait = defaultWait
	}
	loads := make([]*load, len(servers))
	for i, s := range servers {
		loads[i] = h.load(s.link)
	}
	timer := time.NewTimer(max(wait, 0))
	defer timer.Stop()
	for _, ld := range loads {
		select {
		case <-ld.done:
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("hub: %s: %w", op, ctx.Err())
		}
	}
	return nil
}

// Tool returns one tool with its full definition.
func (h *Hub) Tool(ctx context.Context, id string) (Tool, error) {
	ctx, end, err := h.begin(ctx)
	if err != nil {
		return Tool{}, err
	}
	defer end()
	s, name, err := h.resolve(id)
	if err != nil {
		return Tool{}, err
	}
	e, _, err := h.find(ctx, s, name)
	if err != nil {
		return Tool{}, err
	}
	return s.tool(e.def, e.tier, e.source, e.hash), nil
}

func (h *Hub) resolve(id string) (*server, string, error) {
	prefix, name, ok := strings.Cut(id, "__")
	if !ok || name == "" {
		return nil, "", fmt.Errorf("%w: %q is not a tool ID; use <server>__<tool>, as Search returns it", ErrUnknownTool, id)
	}
	s := h.server(prefix)
	if s == nil {
		return nil, "", unknownTool(prefix, "there is no such server")
	}
	return s, name, nil
}

// hiddenTool is the refusal of a tool that the setting by hides.
func hiddenTool(server, name, by string) error {
	return failed(server, fmt.Sprintf("tool %q is hidden by the server's filter (%s)", name, by),
		"change Server.OnlyTools or Server.HideTools to use it", ErrHiddenTool, ErrUnknownTool)
}

// find returns a tool from a list that is current, reading the list once more
// for a name it does not hold.
func (h *Hub) find(ctx context.Context, s *server, name string) (*entry, *load, error) {
	if by := s.link.hidden(name); by != "" {
		return nil, nil, hiddenTool(s.cfg.Name, name, by)
	}
	ld := h.load(s.link)
	select {
	case <-ld.done:
	case <-ctx.Done():
		return nil, nil, h.unusable(ctx, s, ctx.Err())
	}
	if ld.err != nil {
		return nil, ld, h.unusable(ctx, s, ld.err)
	}
	entries, _ := s.list()
	if e := entries[name]; e != nil {
		return e, ld, nil
	}
	if err := s.link.refresh(ctx, ld.up); err != nil {
		return nil, ld, h.unusable(ctx, s, err)
	}
	entries, _ = s.list()
	if e := entries[name]; e != nil {
		return e, ld, nil
	}
	return nil, ld, unknownTool(s.cfg.Name, fmt.Sprintf("it has no tool %q", name))
}
