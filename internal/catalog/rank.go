package catalog

import "github.com/modelcontextprotocol/go-sdk/mcp"

// Doc is one tool, indexed for Rank.
type Doc struct{ doc searchDoc }

// NewDoc indexes a tool of a server with the given search tags.
func NewDoc(server string, tags []string, tool *mcp.Tool) Doc {
	match := ToolMatch{ID: CanonicalToolID(server, tool.Name), Server: server, Name: tool.Name}
	return Doc{indexDoc(match, tool, tokenizeServerAndTags(server, tags))}
}

// Hit is a doc that a query found.
type Hit struct {
	ID    string
	Score float64
}

// Rank returns the docs that query finds, in the order Search would, with scores
// that never rise along it. An empty query finds them all, by ID, scoring 0.
func Rank(docs []Doc, query string) []Hit {
	in := make([]searchDoc, len(docs))
	for i := range docs {
		in[i] = docs[i].doc
	}
	scored := scoreSearchDocs(in, query)

	// Tools found by a whole word come first whatever they score, so their
	// scores are raised over those of the rest.
	partial := 0.0
	for _, s := range scored {
		if !s.whole {
			partial = max(partial, s.score)
		}
	}
	hits := make([]Hit, len(scored))
	for i, s := range scored {
		if s.whole {
			s.score += partial
		}
		hits[i] = Hit{ID: s.match.ID, Score: s.score}
	}
	return hits
}
