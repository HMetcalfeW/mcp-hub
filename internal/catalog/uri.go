package catalog

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"unicode"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

// ResourceURIPrefix is the fixed scheme and host prefix for hub-namespaced resource URIs.
const ResourceURIPrefix = "mcp-hub://server/"

var (
	// ErrInvalidResourceURI reports a malformed, unsafe, or non-hub resource URI.
	ErrInvalidResourceURI = errors.New("invalid hub resource URI")
	// ErrInvalidPromptID reports a malformed or unresolvable canonical prompt identifier.
	ErrInvalidPromptID = errors.New("invalid prompt id")
)

// EncodeResourceURI wraps an upstream resource URI or RFC 6570 URI template in
// the lossless hub namespace mcp-hub://server/<serverName>/<rawURI>.
//
// rawURI is appended verbatim without percent-encoding so RFC 6570 template
// expressions ({id}, {+path}, {?q,page}, {#frag}) remain valid, and any
// upstream URI that mimics ResourceURIPrefix still routes back to serverName.
func EncodeResourceURI(serverName, rawURI string) (string, error) {
	if err := servercfg.ValidateServerName(serverName); err != nil {
		return "", fmt.Errorf("%w: invalid server name %q: %w", ErrInvalidResourceURI, serverName, err)
	}
	if err := validateRawResourceURI(rawURI); err != nil {
		return "", err
	}
	return ResourceURIPrefix + serverName + "/" + rawURI, nil
}

// DecodeResourceURI parses a hub-namespaced resource URI back into its exact
// upstream serverName and verbatim rawURI without normalizing or cleaning paths.
func DecodeResourceURI(hubURI string) (serverName, rawURI string, err error) {
	rest, ok := strings.CutPrefix(hubURI, ResourceURIPrefix)
	if !ok {
		return "", "", fmt.Errorf("%w: must start with %q", ErrInvalidResourceURI, ResourceURIPrefix)
	}
	// Cut on the first '/' without path.Clean so path-traversal segments in rawURI
	// can never escape the validated serverName boundary.
	srv, raw, ok := strings.Cut(rest, "/")
	if !ok {
		return "", "", fmt.Errorf("%w: missing server/uri separator", ErrInvalidResourceURI)
	}
	if err := servercfg.ValidateServerName(srv); err != nil {
		return "", "", fmt.Errorf("%w: invalid server name %q: %w", ErrInvalidResourceURI, srv, err)
	}
	if err := validateRawResourceURI(raw); err != nil {
		return "", "", err
	}
	return srv, raw, nil
}

// CanonicalPromptID formats the unambiguous <server>__<prompt> prompt identifier.
func CanonicalPromptID(serverName, promptName string) string {
	return serverName + toolIDDelimiter + promptName
}

// ResolvePromptID parses a canonical <server>__<prompt> identifier into its
// validated server name and prompt name.
func ResolvePromptID(id string) (serverName, promptName string, err error) {
	srv, prompt, ok := strings.Cut(id, toolIDDelimiter)
	if !ok {
		return "", "", fmt.Errorf("%w: %q must use <server>__<prompt>", ErrInvalidPromptID, id)
	}
	if err := servercfg.ValidateServerName(srv); err != nil {
		return "", "", fmt.Errorf("%w: %q: %w", ErrInvalidPromptID, id, err)
	}
	if prompt == "" || strings.TrimSpace(prompt) != prompt || hasControlChar(prompt) {
		return "", "", fmt.Errorf("%w: %q has empty or malformed prompt name", ErrInvalidPromptID, id)
	}
	return srv, prompt, nil
}

// RewriteContentResourceURIs rewrites *mcp.ResourceLink and *mcp.EmbeddedResource
// URIs in blocks into the hub namespace for serverName.
//
// Only modified resource entries are deep-cloned so upstream structs are never
// mutated, and non-resource blocks (TextContent, ImageContent, AudioContent)
// are preserved untouched. Resource URIs that cannot be encoded are cleared
// (fail-closed) rather than passed through un-namespaced, and log hears of
// each; nil discards.
func RewriteContentResourceURIs(serverName string, blocks []mcp.Content, log ...*slog.Logger) []mcp.Content {
	if len(blocks) == 0 {
		return blocks
	}
	var out []mcp.Content
	for i, block := range blocks {
		rewritten, changed := rewriteContentBlock("catalog.RewriteContentResourceURIs", serverName, block, hublog.Or(log...))
		if !changed {
			continue
		}
		if out == nil {
			out = slices.Clone(blocks)
		}
		out[i] = rewritten
	}
	if out != nil {
		return out
	}
	return blocks
}

// RewritePromptMessageResourceURIs rewrites *mcp.ResourceLink and
// *mcp.EmbeddedResource URIs inside prompt messages into the hub namespace for
// serverName without mutating the input slice or message structs. Resource URIs
// that cannot be encoded are cleared (fail-closed).
func RewritePromptMessageResourceURIs(serverName string, msgs []*mcp.PromptMessage, log ...*slog.Logger) []*mcp.PromptMessage {
	if len(msgs) == 0 {
		return msgs
	}
	var out []*mcp.PromptMessage
	for i, msg := range msgs {
		if msg == nil || msg.Content == nil {
			continue
		}
		rewritten, changed := rewriteContentBlock("catalog.RewritePromptMessageResourceURIs", serverName, msg.Content, hublog.Or(log...))
		if !changed {
			continue
		}
		if out == nil {
			out = slices.Clone(msgs)
		}
		cp := *msg
		cp.Content = rewritten
		out[i] = &cp
	}
	if out != nil {
		return out
	}
	return msgs
}

// RewriteReadResourceResultURIs rewrites ResourceContents URIs inside res into
// the hub namespace for serverName without mutating res or its elements.
// When an upstream omits ResourceContents.URI or returns a URI that cannot be
// encoded, fallbackHubURI is used if valid for serverName, or the URI is
// cleared (fail-closed).
func RewriteReadResourceResultURIs(serverName, fallbackHubURI string, res *mcp.ReadResourceResult, log ...*slog.Logger) *mcp.ReadResourceResult {
	if res == nil || len(res.Contents) == 0 {
		return res
	}
	logger := hublog.Or(log...)
	validFallback := validateFallbackHubURI(serverName, fallbackHubURI, logger)
	var contents []*mcp.ResourceContents
	for i, item := range res.Contents {
		newURI, ok := resolveRewrittenResourceContentsURI(serverName, validFallback, item, logger)
		if !ok {
			continue
		}
		if contents == nil {
			contents = slices.Clone(res.Contents)
		}
		cp := cloneResourceContents(item)
		cp.URI = newURI
		contents[i] = cp
	}
	if contents == nil {
		return res
	}
	out := *res
	out.Meta = cloneMeta(res.Meta)
	out.Contents = contents
	return &out
}

func validateRawResourceURI(rawURI string) error {
	if strings.TrimSpace(rawURI) == "" {
		return fmt.Errorf("%w: raw URI is required", ErrInvalidResourceURI)
	}
	if hasControlChar(rawURI) {
		return fmt.Errorf("%w: raw URI contains control characters", ErrInvalidResourceURI)
	}
	if hasParentDotSegment(rawURI) {
		return fmt.Errorf("%w: raw URI contains parent dot-segment traversal", ErrInvalidResourceURI)
	}
	return nil
}

// hasParentDotSegment reports whether the path portion of rawURI contains a
// parent traversal segment (".." or %2e/%2E-encoded variants) separated by '/'
// or '\'. Clients using WHATWG URL parsers or RFC 3986 normalization collapse
// such segments before routing, which would allow escaping the /<server>/
// boundary in mcp-hub://server/<server>/<rawURI>.
func hasParentDotSegment(rawURI string) bool {
	// WHATWG URL parsers strip trailing ASCII spaces before path normalization;
	// literal query/fragment suffixes outside RFC 6570 template expressions are
	// never dot-segment normalized.
	path := stripQueryAndFragment(strings.TrimRight(rawURI, " "))
	for seg := range strings.FieldsFuncSeq(path, isPathSeparator) {
		if isParentDotSegment(seg) {
			return true
		}
	}
	return false
}

func stripQueryAndFragment(rawURI string) string {
	inTemplate := false
	for i := range len(rawURI) {
		switch rawURI[i] {
		case '{':
			inTemplate = true
		case '}':
			inTemplate = false
		case '?', '#':
			if !inTemplate {
				return rawURI[:i]
			}
		}
	}
	return rawURI
}

func isPathSeparator(r rune) bool {
	return r == '/' || r == '\\'
}

func isParentDotSegment(seg string) bool {
	var dots int
	for i := 0; i < len(seg); {
		switch {
		case seg[i] == '.':
			dots++
			i++
		case i+3 <= len(seg) && seg[i] == '%' && seg[i+1] == '2' && (seg[i+2] == 'e' || seg[i+2] == 'E'):
			dots++
			i += 3
		default:
			return false
		}
		if dots > 2 {
			return false
		}
	}
	return dots == 2
}

func hasControlChar(s string) bool {
	return strings.IndexFunc(s, unicode.IsControl) >= 0
}

func rewriteContentBlock(caller, serverName string, block mcp.Content, log *slog.Logger) (mcp.Content, bool) {
	switch b := block.(type) {
	case *mcp.ResourceLink:
		return rewriteResourceLink(caller, serverName, b, log)
	case *mcp.EmbeddedResource:
		return rewriteEmbeddedResource(caller, serverName, b, log)
	default:
		return block, false
	}
}

func rewriteResourceLink(caller, serverName string, link *mcp.ResourceLink, log *slog.Logger) (mcp.Content, bool) {
	if link == nil {
		return link, false
	}
	hubURI, err := EncodeResourceURI(serverName, link.URI)
	if err != nil {
		log.Warn("clearing invalid resource link URI",
			"func", caller,
			"server", serverName,
			"err", err,
		)
		if link.URI == "" {
			return link, false
		}
		// Fail closed so clients normalizing control characters cannot turn an
		// untrusted upstream URI into a spoofed cross-server hub URI.
		cp := cloneResourceLink(link)
		cp.URI = ""
		return cp, true
	}
	cp := cloneResourceLink(link)
	cp.URI = hubURI
	return cp, true
}

func rewriteEmbeddedResource(caller, serverName string, emb *mcp.EmbeddedResource, log *slog.Logger) (mcp.Content, bool) {
	if emb == nil || emb.Resource == nil {
		return emb, false
	}
	hubURI, err := EncodeResourceURI(serverName, emb.Resource.URI)
	if err != nil {
		log.Warn("clearing invalid embedded resource URI",
			"func", caller,
			"server", serverName,
			"err", err,
		)
		if emb.Resource.URI == "" {
			return emb, false
		}
		// Fail closed so clients normalizing control characters cannot turn an
		// untrusted upstream URI into a spoofed cross-server hub URI.
		cp := cloneEmbeddedResource(emb)
		cp.Resource.URI = ""
		return cp, true
	}
	cp := cloneEmbeddedResource(emb)
	cp.Resource.URI = hubURI
	return cp, true
}

func validateFallbackHubURI(serverName, fallbackHubURI string, log *slog.Logger) string {
	if fallbackHubURI == "" {
		return ""
	}
	fallbackSrv, _, err := DecodeResourceURI(fallbackHubURI)
	if err != nil || fallbackSrv != serverName {
		log.Warn("ignoring invalid fallback hub URI for resource contents",
			"func", "catalog.RewriteReadResourceResultURIs",
			"server", serverName,
			"err", err,
		)
		return ""
	}
	return fallbackHubURI
}

func resolveRewrittenResourceContentsURI(serverName, validFallbackHubURI string, item *mcp.ResourceContents, log *slog.Logger) (string, bool) {
	if item == nil {
		return "", false
	}
	if item.URI == "" {
		if validFallbackHubURI == "" {
			return "", false
		}
		return validFallbackHubURI, true
	}
	hubURI, err := EncodeResourceURI(serverName, item.URI)
	if err != nil {
		log.Warn("clearing or falling back invalid read resource contents URI",
			"func", "catalog.RewriteReadResourceResultURIs",
			"server", serverName,
			"err", err,
		)
		// Fail closed so clients normalizing control characters cannot turn an
		// untrusted upstream URI into a spoofed cross-server hub URI.
		return validFallbackHubURI, true
	}
	return hubURI, true
}

func cloneResourceLink(rl *mcp.ResourceLink) *mcp.ResourceLink {
	cp := *rl
	if rl.Size != nil {
		v := *rl.Size
		cp.Size = &v
	}
	cp.Meta = cloneMeta(rl.Meta)
	cp.Annotations = cloneContentAnnotations(rl.Annotations)
	cp.Icons = cloneIcons(rl.Icons)
	return &cp
}

func cloneEmbeddedResource(er *mcp.EmbeddedResource) *mcp.EmbeddedResource {
	cp := *er
	cp.Resource = cloneResourceContents(er.Resource)
	cp.Meta = cloneMeta(er.Meta)
	cp.Annotations = cloneContentAnnotations(er.Annotations)
	return &cp
}

func cloneResourceContents(rc *mcp.ResourceContents) *mcp.ResourceContents {
	if rc == nil {
		return nil
	}
	cp := *rc
	// bytes.Clone preserves nil vs non-nil empty []byte{}, which ResourceContents.MarshalJSON
	// uses to distinguish text resources from empty blob resources.
	cp.Blob = bytes.Clone(rc.Blob)
	cp.Meta = cloneMeta(rc.Meta)
	return &cp
}
