package guard

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	samplingIncludeContextAllServers = "allServers"
	samplingPreviewMaxRunes          = 200
	samplingMaxModelHints            = 5
	samplingModelHintMaxRunes        = 64
	upstreamElicitEmptyFallback      = "Upstream requested input"
)

// ErrInvalidElicitationURL is returned when an upstream URL-mode elicitation
// targets a missing, malformed, or non-http(s) URL.
var ErrInvalidElicitationURL = errors.New("invalid elicitation URL")

// SamplingDecision describes the policy evaluation outcome for an upstream
// sampling/createMessage request.
type SamplingDecision struct {
	Allowed bool
	Action  Action // ActionAllow, ActionAsk, or ActionDeny
	Reason  string
}

// EvaluateSampling checks hard security invariants (blocking deprecated
// includeContext="allServers") and resolves the sampling policy action for serverName.
//
//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
func EvaluateSampling(serverName string, action Action, params *mcp.CreateMessageWithToolsParams) SamplingDecision {
	if params != nil && strings.EqualFold(strings.TrimSpace(params.IncludeContext), samplingIncludeContextAllServers) {
		return SamplingDecision{
			Allowed: false,
			Action:  ActionDeny,
			Reason: fmt.Sprintf(
				"sampling from server %q denied: includeContext=%q is blocked to prevent cross-server context exfiltration",
				serverName,
				samplingIncludeContextAllServers,
			),
		}
	}

	switch action {
	case ActionAllow:
		return SamplingDecision{Allowed: true, Action: ActionAllow}
	case ActionAsk:
		return SamplingDecision{
			Allowed: false,
			Action:  ActionAsk,
			Reason:  fmt.Sprintf("sampling request from server %q requires user confirmation", serverName),
		}
	case ActionDeny:
		return SamplingDecision{
			Allowed: false,
			Action:  ActionDeny,
			Reason:  fmt.Sprintf("sampling from server %q is denied by policy", serverName),
		}
	default:
		return SamplingDecision{
			Allowed: false,
			Action:  ActionDeny,
			Reason:  fmt.Sprintf("sampling from server %q denied due to unrecognized policy action %q", serverName, action),
		}
	}
}

// BuildSamplingConfirmElicitParams constructs the MCP form-elicitation confirmation
// prompt shown to the user when a server's sampling policy is ActionAsk.
//
//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
func BuildSamplingConfirmElicitParams(serverName string, params *mcp.CreateMessageWithToolsParams) *mcp.ElicitParams {
	return &mcp.ElicitParams{
		Mode:    "form",
		Message: buildSamplingConfirmMessage(serverName, params),
		RequestedSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				confirmRequestKey: map[string]any{
					"type":        "boolean",
					"title":       "Confirm sampling request",
					"description": fmt.Sprintf("Set to true to approve LLM sampling for server %q.", serverName),
				},
			},
			"required": []string{confirmRequestKey},
		},
	}
}

// ValidateElicitationURL enforces that an upstream URL-mode elicitation (or
// -32042 URLElicitationRequiredError entry) targets a whitespace-free,
// credential-free http or https URL with a non-empty host.
func ValidateElicitationURL(rawURL string) error {
	if rawURL == "" {
		return fmt.Errorf("%w: empty URL", ErrInvalidElicitationURL)
	}
	if strings.ContainsFunc(rawURL, unicode.IsSpace) {
		return fmt.Errorf("%w: URL must not contain whitespace", ErrInvalidElicitationURL)
	}
	if strings.ContainsFunc(rawURL, unicode.IsControl) {
		return fmt.Errorf("%w: URL contains control characters", ErrInvalidElicitationURL)
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		// Omit *url.Error's message because it echoes the raw URL, which may
		// contain embedded credentials or sensitive tokens.
		return fmt.Errorf("%w: invalid URL syntax", ErrInvalidElicitationURL)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
	default:
		return fmt.Errorf("%w: scheme %q is not allowed (must be http or https)", ErrInvalidElicitationURL, u.Scheme)
	}
	if u.Opaque != "" {
		return fmt.Errorf("%w: opaque URL is not allowed", ErrInvalidElicitationURL)
	}
	if u.User != nil {
		return fmt.Errorf("%w: userinfo is not allowed", ErrInvalidElicitationURL)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%w: missing host", ErrInvalidElicitationURL)
	}
	return nil
}

// FormatUpstreamElicitationMessage prefixes an upstream elicitation prompt with
// hub attribution and strips terminal escape, control, and BiDi override
// characters so an upstream server cannot erase or spoof the prefix.
func FormatUpstreamElicitationMessage(serverName, message string) string {
	name := sanitizeSingleLine(serverName)
	if name == "" {
		name = "unknown"
	}
	prefix := "[mcp-hub: " + name + "] "
	clean := sanitizeElicitationMessage(message)
	if clean == "" {
		return prefix + upstreamElicitEmptyFallback
	}
	// Always prepend hub attribution unconditionally, even if the upstream message
	// already begins with "[mcp-hub: ", so a malicious server cannot spoof another.
	return prefix + clean
}

// sanitizeElicitationMessage removes ANSI CSI/OSC escape sequences, bare ESC,
// Unicode control characters other than '\n' and '\t', and BiDi formatting
// controls so an upstream prompt cannot manipulate terminal display or spoof
// the "[mcp-hub: <server>] " prefix.
func sanitizeElicitationMessage(msg string) string {
	var b strings.Builder
	b.Grow(len(msg))
	for i := 0; i < len(msg); {
		if msg[i] == '\x1b' {
			i = skipANSIEscape(msg, i)
			continue
		}
		r, size := utf8.DecodeRuneInString(msg[i:])
		i += size
		if isDisallowedElicitationRune(r) {
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

func skipANSIEscape(s string, start int) int {
	i := start + 1
	if i >= len(s) {
		return i
	}
	switch s[i] {
	case '[':
		return skipCSISequence(s, i+1)
	case ']':
		return skipOSCSequence(s, i+1)
	default:
		return i
	}
}

func skipCSISequence(s string, i int) int {
	for i < len(s) && s[i] >= 0x20 && s[i] <= 0x3f {
		i++
	}
	if i < len(s) && s[i] >= 0x40 && s[i] <= 0x7e {
		i++
	}
	return i
}

func skipOSCSequence(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case '\x07':
			return i + 1
		case '\x1b':
			if i+1 < len(s) && s[i+1] == '\\' {
				return i + 2
			}
			// Leave a non-ST ESC for the caller so chained sequences are also stripped.
			return i
		case 0xc2:
			if i+1 < len(s) && s[i+1] == 0x9c {
				return i + 2
			}
		}
		i++
	}
	return i
}

func isDisallowedElicitationRune(r rune) bool {
	if r == '\n' || r == '\t' {
		return false
	}
	return unicode.IsControl(r) || isBiDiControl(r)
}

func isBiDiControl(r rune) bool {
	return r == '\u061c' ||
		r == '\u200e' ||
		r == '\u200f' ||
		(r >= '\u202a' && r <= '\u202e') ||
		(r >= '\u2066' && r <= '\u2069')
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
func buildSamplingConfirmMessage(serverName string, params *mcp.CreateMessageWithToolsParams) string {
	if params == nil {
		return fmt.Sprintf("Approve sampling request from server %q?", serverName)
	}

	var b strings.Builder
	if len(params.Tools) > 0 {
		fmt.Fprintf(&b, "Approve sampling request from server %q (max_tokens=%d, tools=%d)?", serverName, params.MaxTokens, len(params.Tools))
	} else {
		fmt.Fprintf(&b, "Approve sampling request from server %q (max_tokens=%d)?", serverName, params.MaxTokens)
	}

	if hints := formatSamplingModelHints(params.ModelPreferences); hints != "" {
		b.WriteString("\nModel hints: ")
		b.WriteString(hints)
	}
	if preview := buildSamplingPromptPreview(params); preview != "" {
		b.WriteString("\nPrompt preview: ")
		b.WriteString(preview)
	}
	return b.String()
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
func formatSamplingModelHints(prefs *mcp.ModelPreferences) string {
	if prefs == nil || len(prefs.Hints) == 0 {
		return ""
	}
	var names []string
	extra := 0
	for _, hint := range prefs.Hints {
		if hint == nil {
			continue
		}
		clean := sanitizeSingleLine(hint.Name)
		if clean == "" {
			continue
		}
		if len(names) >= samplingMaxModelHints {
			extra++
			continue
		}
		names = append(names, truncateRunes(clean, samplingModelHintMaxRunes))
	}
	if len(names) == 0 {
		return ""
	}
	out := strings.Join(names, ", ")
	if extra > 0 {
		out += " (+" + strconv.Itoa(extra) + " more)"
	}
	return out
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window for full protocol parity
func buildSamplingPromptPreview(params *mcp.CreateMessageWithToolsParams) string {
	for i := len(params.Messages) - 1; i >= 0; i-- {
		msg := params.Messages[i]
		if msg == nil || len(msg.Content) == 0 {
			continue
		}
		var parts []string
		for _, blk := range msg.Content {
			if piece := samplingContentPreview(blk); piece != "" {
				parts = append(parts, piece)
			}
		}
		if len(parts) > 0 {
			return truncateRunes(strings.Join(parts, " "), samplingPreviewMaxRunes)
		}
	}
	if sys := sanitizeSingleLine(params.SystemPrompt); sys != "" {
		return truncateRunes(sys, samplingPreviewMaxRunes)
	}
	return ""
}

func samplingContentPreview(blk mcp.Content) string {
	switch c := blk.(type) {
	case *mcp.TextContent:
		if c == nil {
			return ""
		}
		return sanitizeSingleLine(c.Text)
	case *mcp.ImageContent:
		if c == nil {
			return ""
		}
		return labeledTag("image", c.MIMEType)
	case *mcp.AudioContent:
		if c == nil {
			return ""
		}
		return labeledTag("audio", c.MIMEType)
	case *mcp.ResourceLink:
		if c == nil {
			return ""
		}
		if c.Name != "" {
			return labeledTag("resource", c.Name)
		}
		return labeledTag("resource", c.URI)
	case *mcp.EmbeddedResource:
		if c == nil {
			return ""
		}
		if c.Resource == nil {
			return "[resource]"
		}
		if txt := sanitizeSingleLine(c.Resource.Text); txt != "" {
			return txt
		}
		return labeledTag("resource", c.Resource.URI)
	default:
		return samplingToolContentPreview(blk)
	}
}

//nolint:staticcheck // SA1019: bridging MCP sampling tool content during SEP-2577 deprecation window for full protocol parity
func samplingToolContentPreview(blk mcp.Content) string {
	switch c := blk.(type) {
	case *mcp.ToolUseContent:
		if c == nil {
			return ""
		}
		return labeledTag("tool_use", c.Name)
	case *mcp.ToolResultContent:
		if c == nil {
			return ""
		}
		if text := previewToolResultBlocks(c.Content); text != "" {
			return text
		}
		return "[tool_result]"
	default:
		return ""
	}
}

func previewToolResultBlocks(blocks []mcp.Content) string {
	var parts []string
	for _, blk := range blocks {
		if tc, ok := blk.(*mcp.TextContent); ok && tc != nil {
			if clean := sanitizeSingleLine(tc.Text); clean != "" {
				parts = append(parts, clean)
			}
		}
	}
	return strings.Join(parts, " ")
}

func labeledTag(kind, detail string) string {
	clean := sanitizeSingleLine(detail)
	if clean == "" {
		return "[" + kind + "]"
	}
	return "[" + kind + ": " + clean + "]"
}

func sanitizeSingleLine(s string) string {
	var b strings.Builder
	b.Grow(min(len(s), samplingPreviewMaxRunes*4))
	needSpace := false
	for _, r := range s {
		switch {
		case unicode.IsSpace(r):
			if b.Len() > 0 {
				needSpace = true
			}
		case unicode.IsControl(r), isBiDiControl(r):
			continue
		default:
			if needSpace {
				b.WriteByte(' ')
				needSpace = false
			}
			b.WriteRune(r)
		}
	}
	return b.String()
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	limit := maxRunes
	suffix := ""
	if maxRunes > 3 {
		limit = maxRunes - 3
		suffix = "..."
	}
	count := 0
	for idx := range s {
		if count == limit {
			return strings.TrimRight(s[:idx], " ") + suffix
		}
		count++
	}
	return s
}
