package guard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// DefaultMaxOutputBytes is the default output byte ceiling for tool results.
	DefaultMaxOutputBytes = 16384
	// DefaultMaxErrorBytes is the default error text byte ceiling.
	DefaultMaxErrorBytes = 32768

	modePassthrough = "passthrough"

	skeletonMaxDepth      = 4
	skeletonMaxKeys       = 24
	skeletonMaxBytes      = 2048
	skeletonLargeStrBytes = 64
)

// ResultStore keeps a result too large to return, so it can be read back later.
type ResultStore interface {
	Put(toolID, payload string, isJSON bool) (resultID string, stored bool)
}

// OutputOptions controls output size capping, passthrough schema safety, and caching.
type OutputOptions struct {
	Mode            string // "meta" or "passthrough"
	ToolID          string
	MaxOutputBytes  int
	MaxErrorBytes   int
	HasOutputSchema bool
	// Cache may be left nil. A nil pointer of a concrete type is not nil here.
	Cache ResultStore
}

// GuardResult enforces error and output size guardrails while preserving non-text
// multimodal MCP content blocks and structured output contracts.
//
//nolint:revive // GuardResult name is required by the Milestone 2 internal/guard contract.
func GuardResult(res *mcp.CallToolResult, opts OutputOptions) (guarded *mcp.CallToolResult, resultID string) {
	if res == nil {
		return nil, ""
	}
	maxOut := opts.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = DefaultMaxOutputBytes
	}
	maxErr := opts.MaxErrorBytes
	if maxErr <= 0 {
		maxErr = DefaultMaxErrorBytes
	}

	out := cloneCallToolResult(res)
	if out.IsError {
		capErrorTextContent(out, maxErr)
		return out, ""
	}
	if opts.Mode == modePassthrough {
		return guardPassthroughResult(out, opts, maxOut)
	}
	return guardMetaResult(out, opts, maxOut)
}

func cloneCallToolResult(res *mcp.CallToolResult) *mcp.CallToolResult {
	cp := *res
	if res.Content != nil {
		cp.Content = make([]mcp.Content, len(res.Content))
		copy(cp.Content, res.Content)
	}
	return &cp
}

func capErrorTextContent(out *mcp.CallToolResult, maxErr int) {
	combined, firstTextIdx, firstText, ok := extractTextContent(out.Content)
	if !ok || len(combined) <= maxErr {
		return
	}
	truncated := truncateHeadTail(combined, maxErr)
	out.Content = replaceTextBlocks(out.Content, firstTextIdx, &mcp.TextContent{
		Text:        truncated,
		Meta:        firstText.Meta,
		Annotations: firstText.Annotations,
	})
}

func guardPassthroughResult(out *mcp.CallToolResult, opts OutputOptions, maxOut int) (*mcp.CallToolResult, string) {
	if opts.HasOutputSchema {
		// Never mutate StructuredContent or schema-backed output in passthrough mode.
		return out, ""
	}
	combined, firstTextIdx, firstText, ok := extractTextContent(out.Content)
	if !ok || len(combined) <= maxOut {
		return out, ""
	}
	truncated := truncateHeadTail(combined, maxOut)
	out.Content = replaceTextBlocks(out.Content, firstTextIdx, &mcp.TextContent{
		Text:        truncated,
		Meta:        firstText.Meta,
		Annotations: firstText.Annotations,
	})
	return out, ""
}

func guardMetaResult(out *mcp.CallToolResult, opts OutputOptions, maxOut int) (*mcp.CallToolResult, string) {
	combinedText, firstTextIdx, firstText, hasText := extractTextContent(out.Content)

	var structuredJSON []byte
	if out.StructuredContent != nil {
		if b, err := json.Marshal(out.StructuredContent); err == nil {
			structuredJSON = b
		}
	}

	textOverflow := hasText && len(combinedText) > maxOut
	structuredOverflow := len(structuredJSON) > maxOut
	if !textOverflow && !structuredOverflow {
		return out, ""
	}

	payload, isJSON := selectOverflowPayload(combinedText, textOverflow, structuredJSON, structuredOverflow)
	if structuredOverflow {
		out.StructuredContent = nil
	}

	var resultID string
	var cached bool
	if opts.Cache != nil {
		resultID, cached = opts.Cache.Put(opts.ToolID, payload, isJSON)
	}

	var skeleton string
	if isJSON {
		skeleton, _ = ShapeSkeleton([]byte(payload))
	}

	replacementText := formatOverflowText(payload, isJSON, skeleton, resultID, cached, maxOut)
	replacement := &mcp.TextContent{Text: replacementText}
	if firstText != nil {
		replacement.Meta = firstText.Meta
		replacement.Annotations = firstText.Annotations
	}
	out.Content = replaceTextBlocks(out.Content, firstTextIdx, replacement)
	return out, resultID
}

func selectOverflowPayload(
	combinedText string,
	textOverflow bool,
	structuredJSON []byte,
	structuredOverflow bool,
) (string, bool) {
	switch {
	case textOverflow && !structuredOverflow:
		return combinedText, isValidJSONString(combinedText)
	case !textOverflow && structuredOverflow:
		return string(structuredJSON), true
	default:
		// Both payloads overflowed; keep the larger one so oversized text is never
		// silently discarded in favor of a smaller structured payload.
		if len(combinedText) > len(structuredJSON) {
			return combinedText, isValidJSONString(combinedText)
		}
		return string(structuredJSON), true
	}
}

func extractTextContent(blocks []mcp.Content) (combined string, firstIdx int, first *mcp.TextContent, ok bool) {
	firstIdx = -1
	var parts []string
	for i, blk := range blocks {
		tc, isText := blk.(*mcp.TextContent)
		if !isText || tc == nil {
			continue
		}
		if firstIdx < 0 {
			firstIdx = i
			first = tc
		}
		parts = append(parts, tc.Text)
	}
	if firstIdx < 0 {
		return "", -1, nil, false
	}
	if len(parts) == 1 {
		return parts[0], firstIdx, first, true
	}
	return strings.Join(parts, "\n"), firstIdx, first, true
}

func replaceTextBlocks(blocks []mcp.Content, firstTextIdx int, replacement *mcp.TextContent) []mcp.Content {
	result := make([]mcp.Content, 0, len(blocks)+1)
	if firstTextIdx < 0 {
		result = append(result, replacement)
		result = append(result, blocks...)
		return result
	}
	for i, blk := range blocks {
		if _, isText := blk.(*mcp.TextContent); isText {
			if i == firstTextIdx {
				result = append(result, replacement)
			}
			continue
		}
		result = append(result, blk)
	}
	return result
}

func formatOverflowText(payload string, isJSON bool, skeleton, resultID string, cached bool, maxOut int) string {
	total := len(payload)
	// Reserve width for the worst-case offset digits so final text stays <= maxOut.
	maxHint := buildOverflowHint(total, maxOut, isJSON, resultID, cached, total)
	if len(maxHint) >= maxOut {
		if cached {
			compact := fmt.Sprintf("[truncated; result_id=%q]", resultID)
			if len(compact) <= maxOut {
				return compact
			}
		}
		return utf8Prefix(maxHint, maxOut)
	}

	shapeSection := fitShapeSection(skeleton, maxOut, len(maxHint))
	overhead := len(maxHint)
	if shapeSection != "" {
		overhead += len(shapeSection) + 2
	}

	var preview string
	if previewBudget := maxOut - overhead - 2; previewBudget > 0 {
		preview = utf8Prefix(payload, previewBudget)
	}

	hint := buildOverflowHint(total, maxOut, isJSON, resultID, cached, len(preview))
	var parts []string
	if preview != "" {
		parts = append(parts, preview)
	}
	if shapeSection != "" {
		parts = append(parts, shapeSection)
	}
	parts = append(parts, hint)
	return strings.Join(parts, "\n\n")
}

func buildOverflowHint(total, maxOut int, isJSON bool, resultID string, cached bool, nextOffset int) string {
	if !cached {
		return fmt.Sprintf("[output truncated: %d bytes exceeded limit of %d bytes; not cached]", total, maxOut)
	}
	if isJSON {
		return fmt.Sprintf(
			"[output truncated: %d bytes exceeded limit of %d bytes; cached as result_id=%q]\nUse call_read(result_id=%q, select=\"<jq>\") or call_read(result_id=%q, offset=%d, max_bytes=%d) to inspect.",
			total, maxOut, resultID, resultID, resultID, nextOffset, maxOut,
		)
	}
	return fmt.Sprintf(
		"[output truncated: %d bytes exceeded limit of %d bytes; cached as result_id=%q]\nUse call_read(result_id=%q, offset=%d, max_bytes=%d) to inspect.",
		total, maxOut, resultID, resultID, nextOffset, maxOut,
	)
}

func fitShapeSection(skeleton string, maxOut, maxHintLen int) string {
	if skeleton == "" {
		return ""
	}
	candidate := "Shape: " + skeleton
	remaining := maxOut - maxHintLen - 2
	const minUsefulShape = len("Shape: ...") + 16
	if len(candidate) <= remaining {
		// Reserve space for a preview when maxOut has ample headroom; otherwise share budget.
		if maxOut >= 256 && len(candidate) > remaining/2 && remaining/2 >= minUsefulShape {
			return utf8Prefix(candidate, remaining/2-3) + "..."
		}
		return candidate
	}
	if shapeCap := remaining / 2; shapeCap >= minUsefulShape {
		return utf8Prefix(candidate, shapeCap-3) + "..."
	}
	return ""
}

func truncateHeadTail(text string, maxBytes int) string {
	if len(text) <= maxBytes {
		return text
	}
	worstMarker := "\n... [truncated " + strconv.Itoa(len(text)) + " bytes] ...\n"
	avail := maxBytes - len(worstMarker)
	if avail <= 0 {
		return utf8Prefix(text, maxBytes)
	}

	headBudget := (avail * 60) / 100
	tailBudget := avail - headBudget
	head := utf8Prefix(text, headBudget)
	tail := utf8Suffix(text, tailBudget)
	omitted := len(text) - len(head) - len(tail)
	if omitted <= 0 {
		return utf8Prefix(text, maxBytes)
	}
	marker := "\n... [truncated " + strconv.Itoa(omitted) + " bytes] ...\n"
	return head + marker + tail
}

func utf8Suffix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

func isValidJSONString(s string) bool {
	trimmed := bytes.TrimSpace([]byte(s))
	return len(trimmed) > 0 && json.Valid(trimmed)
}

// ShapeSkeleton returns a deterministic, compact structural outline for valid JSON input.
// The outline caps nesting depth at 4, object keys at 24, and total output at 2 KiB.
func ShapeSkeleton(raw []byte) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", false
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return "", false
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return "", false
	}

	var b strings.Builder
	writeSkeleton(&b, root, 0)
	out := b.String()
	if len(out) > skeletonMaxBytes {
		const suffix = "... [truncated]"
		out = utf8Prefix(out, skeletonMaxBytes-len(suffix)) + suffix
	}
	return out, true
}

func writeSkeleton(b *strings.Builder, v any, depth int) {
	if b.Len() >= skeletonMaxBytes {
		return
	}
	switch val := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString("bool")
	case json.Number:
		s := val.String()
		if strings.ContainsAny(s, ".eE") {
			b.WriteString("number")
		} else {
			b.WriteString("int")
		}
	case string:
		if len(val) > skeletonLargeStrBytes {
			b.WriteString("string(")
			b.WriteString(strconv.Itoa(len(val)))
			b.WriteString(" bytes)")
		} else {
			b.WriteString("string")
		}
	case []any:
		writeArraySkeleton(b, val, depth)
	case map[string]any:
		writeObjectSkeleton(b, val, depth)
	}
}

func writeArraySkeleton(b *strings.Builder, arr []any, depth int) {
	if len(arr) == 0 {
		b.WriteString("[]")
		return
	}
	if depth >= skeletonMaxDepth {
		b.WriteString("[... ")
		b.WriteString(strconv.Itoa(len(arr)))
		b.WriteString(" items]")
		return
	}
	b.WriteByte('[')
	b.WriteString(strconv.Itoa(len(arr)))
	if len(arr) == 1 {
		b.WriteString(" item: ")
	} else {
		b.WriteString(" items: ")
	}
	writeSkeleton(b, arr[0], depth+1)
	b.WriteByte(']')
}

func writeObjectSkeleton(b *strings.Builder, obj map[string]any, depth int) {
	if len(obj) == 0 {
		b.WriteString("{}")
		return
	}
	if depth >= skeletonMaxDepth {
		b.WriteString("{... ")
		b.WriteString(strconv.Itoa(len(obj)))
		b.WriteString(" keys}")
		return
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	limit := min(len(keys), skeletonMaxKeys)
	b.WriteByte('{')
	for i := range limit {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(keys[i])
		b.WriteString(": ")
		writeSkeleton(b, obj[keys[i]], depth+1)
		if b.Len() >= skeletonMaxBytes {
			return
		}
	}
	if len(keys) > limit {
		b.WriteString(", ... +")
		b.WriteString(strconv.Itoa(len(keys) - limit))
		b.WriteString(" more keys")
	}
	b.WriteByte('}')
}
