package hub

import (
	"cmp"
	"context"
	"slices"
	"time"
)

// ListRequest is which servers to list.
type ListRequest struct {
	Servers []string      // nil is every server
	Wait    time.Duration // as SearchRequest.Wait
}

// ListResult has one entry for each server in scope, ordered by name.
type ListResult struct {
	Servers []ServerTools
}

// ServerTools is one server and its tools that are not hidden.
type ServerTools struct {
	Status ServerStatus
	// Tools, in name order, is nil before the server's list was ever read;
	// Status says why. A server that was listed and cannot be read now keeps its
	// last tools, as old as Status.Listed says.
	//
	// The definitions are copies that later calls of List return again until
	// Generation changes: do not modify them.
	Tools []Tool
	// Generation is another number only when the definitions in Tools are
	// others than before, and 0 while Tools is nil. A program that keeps its own
	// copy has nothing to do while it is the same. Tier and TierSource follow the
	// Server now set, which can change them without a new Generation.
	Generation uint64
}

// List returns every tool of the servers in scope with its full definition, for
// a program that offers them all to its client. A server that cannot be read
// fails nothing.
func (h *Hub) List(ctx context.Context, q ListRequest) (ListResult, error) {
	ctx, end, err := h.begin(ctx)
	if err != nil {
		return ListResult{}, err
	}
	defer end()

	servers := h.inScope(q.Servers)
	if err := h.await(ctx, "list", servers, q.Wait); err != nil {
		return ListResult{}, err
	}
	out := ListResult{Servers: make([]ServerTools, len(servers))}
	for i, s := range servers {
		out.Servers[i] = s.tools()
		out.Servers[i].Status = s.link.status()
	}
	return out, nil
}

// tools returns the listing of one server, copying the definitions only when the
// generation moved. The copies are made outside link.mu.
func (s *server) tools() ServerTools {
	l := s.link
	l.mu.Lock()
	entries, listed := s.listLocked()
	gen, held, heldGen := l.gen, s.listing, s.listingGen
	l.mu.Unlock()
	if !listed {
		return ServerTools{}
	}
	if heldGen != gen {
		held = make([]Tool, 0, len(entries))
		for _, e := range entries {
			held = append(held, s.tool(e.def, e.tier, e.source, e.hash))
		}
		slices.SortFunc(held, func(a, b Tool) int { return cmp.Compare(a.ID, b.ID) })
		l.mu.Lock()
		s.listing, s.listingGen = held, gen
		l.mu.Unlock()
	}
	return ServerTools{Tools: slices.Clone(held), Generation: gen}
}
