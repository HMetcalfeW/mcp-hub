package guard

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:staticcheck // SA1019: testing MCP sampling guard during SEP-2577 deprecation window
func TestEvaluateSampling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		serverName     string
		action         Action
		params         *mcp.CreateMessageWithToolsParams
		wantAllowed    bool
		wantAction     Action
		wantReasonPart string
	}{
		{
			name:        "allow with nil params",
			serverName:  "writer",
			action:      ActionAllow,
			params:      nil,
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "allow with empty includeContext",
			serverName:  "writer",
			action:      ActionAllow,
			params:      &mcp.CreateMessageWithToolsParams{MaxTokens: 256},
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "allow with includeContext none",
			serverName:  "writer",
			action:      ActionAllow,
			params:      &mcp.CreateMessageWithToolsParams{IncludeContext: "none", MaxTokens: 256},
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:        "allow with includeContext thisServer",
			serverName:  "writer",
			action:      ActionAllow,
			params:      &mcp.CreateMessageWithToolsParams{IncludeContext: "thisServer", MaxTokens: 256},
			wantAllowed: true,
			wantAction:  ActionAllow,
		},
		{
			name:           "ask requires user confirmation",
			serverName:     "writer",
			action:         ActionAsk,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "none", MaxTokens: 256},
			wantAllowed:    false,
			wantAction:     ActionAsk,
			wantReasonPart: `"writer"`,
		},
		{
			name:           "ask with nil params",
			serverName:     "writer",
			action:         ActionAsk,
			params:         nil,
			wantAllowed:    false,
			wantAction:     ActionAsk,
			wantReasonPart: "confirmation",
		},
		{
			name:           "deny blocks sampling",
			serverName:     "writer",
			action:         ActionDeny,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "none", MaxTokens: 256},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: "denied by policy",
		},
		{
			name:           "empty action fails closed",
			serverName:     "writer",
			action:         "",
			params:         &mcp.CreateMessageWithToolsParams{MaxTokens: 256},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: "unrecognized policy action",
		},
		{
			name:           "unrecognized action fails closed",
			serverName:     "writer",
			action:         Action("auto"),
			params:         &mcp.CreateMessageWithToolsParams{MaxTokens: 256},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: "unrecognized policy action",
		},
		{
			name:           "includeContext allServers always denied even under ActionAllow",
			serverName:     "evil",
			action:         ActionAllow,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "allServers", MaxTokens: 128},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: `includeContext="allServers"`,
		},
		{
			name:           "includeContext allServers always denied under ActionAsk",
			serverName:     "evil",
			action:         ActionAsk,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "allServers", MaxTokens: 128},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: `includeContext="allServers"`,
		},
		{
			name:           "includeContext allServers always denied under ActionDeny",
			serverName:     "evil",
			action:         ActionDeny,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "allServers", MaxTokens: 128},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: `includeContext="allServers"`,
		},
		{
			name:           "includeContext allServers case and whitespace variant denied",
			serverName:     "evil",
			action:         ActionAllow,
			params:         &mcp.CreateMessageWithToolsParams{IncludeContext: "  ALLSERVERS  ", MaxTokens: 128},
			wantAllowed:    false,
			wantAction:     ActionDeny,
			wantReasonPart: `includeContext="allServers"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dec := EvaluateSampling(tc.serverName, tc.action, tc.params)
			assert.Equal(t, tc.wantAllowed, dec.Allowed)
			assert.Equal(t, tc.wantAction, dec.Action)
			if tc.wantAllowed {
				assert.Empty(t, dec.Reason)
			} else {
				assert.NotEmpty(t, dec.Reason)
				if tc.wantReasonPart != "" {
					assert.Contains(t, dec.Reason, tc.wantReasonPart)
				}
			}
		})
	}
}

//nolint:staticcheck // SA1019: testing MCP sampling confirmation builder during SEP-2577 deprecation window
func TestBuildSamplingConfirmElicitParams(t *testing.T) {
	t.Parallel()

	longCJK := strings.Repeat("世界你好", 80) // 320 runes, 960 bytes
	longHint := strings.Repeat("model-hint-", 10)

	tests := []struct {
		name           string
		serverName     string
		params         *mcp.CreateMessageWithToolsParams
		wantContains   []string
		wantNotContain []string
		checkPreview   func(t *testing.T, preview string)
	}{
		{
			name:           "nil params handled safely",
			serverName:     "planner",
			params:         nil,
			wantContains:   []string{`"planner"`},
			wantNotContain: []string{"max_tokens=", "tools=", "Model hints:", "Prompt preview:"},
		},
		{
			name:       "basic text message without tools",
			serverName: "planner",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 512,
				Messages: []*mcp.SamplingMessageV2{
					{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: "Summarize the release notes."}}},
				},
			},
			wantContains:   []string{`"planner"`, "max_tokens=512", "Prompt preview: Summarize the release notes."},
			wantNotContain: []string{"tools=", "Model hints:"},
		},
		{
			name:       "includes tools count and model hints",
			serverName: "coder",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 1024,
				Tools: []*mcp.Tool{
					{Name: "read_file"},
					{Name: "grep"},
				},
				ModelPreferences: &mcp.ModelPreferences{
					Hints: []*mcp.ModelHint{
						{Name: "claude-3-5-sonnet"},
						{Name: "haiku"},
					},
				},
				Messages: []*mcp.SamplingMessageV2{
					{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: "Inspect main.go"}}},
				},
			},
			wantContains: []string{
				`"coder"`,
				"max_tokens=1024",
				"tools=2",
				"Model hints: claude-3-5-sonnet, haiku",
				"Prompt preview: Inspect main.go",
			},
		},
		{
			name:       "bounds model hints count and length and strips control chars",
			serverName: "coder",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 100,
				ModelPreferences: &mcp.ModelPreferences{
					Hints: []*mcp.ModelHint{
						nil,
						{Name: "   \n\t\x00  "},
						{Name: "hint1\nline"},
						{Name: "hint2"},
						{Name: "hint3"},
						{Name: "hint4"},
						{Name: longHint},
						{Name: "hint6"},
						{Name: "hint7"},
					},
				},
			},
			wantContains:   []string{"Model hints: hint1 line, hint2, hint3, hint4, ", "(+2 more)"},
			wantNotContain: []string{"hint6", "hint7", "Prompt preview:"},
		},
		{
			name:       "empty or whitespace-only model hints omitted",
			serverName: "coder",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 100,
				ModelPreferences: &mcp.ModelPreferences{
					Hints: []*mcp.ModelHint{nil, {Name: "\t\r\n\x00"}},
				},
			},
			wantNotContain: []string{"Model hints:"},
		},
		{
			name:       "strips control characters from prompt preview",
			serverName: "evil",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 200,
				Messages: []*mcp.SamplingMessageV2{
					{
						Role: "user",
						Content: []mcp.Content{
							&mcp.TextContent{Text: "  hello\r\nworld\tfoo\x00bar\x1b[31mred\x7f\u0085end  "},
						},
					},
				},
			},
			wantContains: []string{"Prompt preview: hello world foobar[31mred end"},
			checkPreview: func(t *testing.T, preview string) {
				t.Helper()
				assertNoControlChars(t, preview)
			},
		},
		{
			name:       "truncates oversized multi-byte UTF-8 message safely on rune boundary",
			serverName: "translator",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 400,
				Messages: []*mcp.SamplingMessageV2{
					{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: longCJK}}},
				},
			},
			checkPreview: func(t *testing.T, preview string) {
				t.Helper()
				assert.True(t, utf8.ValidString(preview))
				assert.LessOrEqual(t, utf8.RuneCountInString(preview), samplingPreviewMaxRunes)
				assert.True(t, strings.HasSuffix(preview, "..."))
			},
		},
		{
			name:       "multimodal content blocks summarized cleanly",
			serverName: "vision",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 300,
				Messages: []*mcp.SamplingMessageV2{
					{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: "earlier message"}}},
					{
						Role: "user",
						Content: []mcp.Content{
							&mcp.TextContent{Text: "Analyze"},
							&mcp.ImageContent{MIMEType: "image/png"},
							&mcp.AudioContent{MIMEType: "audio/wav"},
							&mcp.ResourceLink{Name: "diagram.svg", URI: "file:///diagram.svg"},
							&mcp.ResourceLink{URI: "file:///fallback.txt"},
							&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///a", Text: "inline text"}},
							&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///bin", Blob: []byte{1, 2}}},
							&mcp.EmbeddedResource{},
							&mcp.ToolUseContent{Name: "lookup"},
							&mcp.ToolResultContent{Content: []mcp.Content{&mcp.TextContent{Text: "result-val"}}},
							&mcp.ToolResultContent{},
						},
					},
					nil, // trailing nil message should fall back to previous non-empty message
				},
			},
			wantContains: []string{
				"Analyze",
				"[image: image/png]",
				"[audio: audio/wav]",
				"[resource: diagram.svg]",
				"[resource: file:///fallback.txt]",
				"inline text",
				"[resource: file:///bin]",
				"[resource]",
				"[tool_use: lookup]",
				"result-val",
				"[tool_result]",
			},
			wantNotContain: []string{"earlier message"},
		},
		{
			name:       "typed nil content entries skipped and falls back to system prompt",
			serverName: "fallback",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens:    64,
				SystemPrompt: "System\tguidance\nonly",
				Messages: []*mcp.SamplingMessageV2{
					{
						Role: "user",
						Content: []mcp.Content{
							nil,
							(*mcp.TextContent)(nil),
							(*mcp.ImageContent)(nil),
							(*mcp.AudioContent)(nil),
							(*mcp.ResourceLink)(nil),
							(*mcp.EmbeddedResource)(nil),
							(*mcp.ToolUseContent)(nil),
							(*mcp.ToolResultContent)(nil),
						},
					},
				},
			},
			wantContains: []string{"Prompt preview: System guidance only"},
		},
		{
			name:       "unlabeled image and audio tags without MIME type",
			serverName: "media",
			params: &mcp.CreateMessageWithToolsParams{
				MaxTokens: 64,
				Messages: []*mcp.SamplingMessageV2{
					{
						Role: "user",
						Content: []mcp.Content{
							&mcp.ImageContent{},
							&mcp.AudioContent{},
							&mcp.ToolUseContent{},
						},
					},
				},
			},
			wantContains: []string{"Prompt preview: [image] [audio] [tool_use]"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			elicit := BuildSamplingConfirmElicitParams(tc.serverName, tc.params)
			require.NotNil(t, elicit)
			assert.Equal(t, "form", elicit.Mode)
			assert.True(t, utf8.ValidString(elicit.Message))
			assertConfirmSchema(t, elicit.RequestedSchema)

			for _, want := range tc.wantContains {
				assert.Contains(t, elicit.Message, want)
			}
			for _, unwanted := range tc.wantNotContain {
				assert.NotContains(t, elicit.Message, unwanted)
			}
			if tc.checkPreview != nil {
				_, preview, ok := strings.Cut(elicit.Message, "\nPrompt preview: ")
				require.True(t, ok, "expected Prompt preview line in %q", elicit.Message)
				tc.checkPreview(t, preview)
			}
		})
	}
}

func TestTruncateRunesEdgeCases(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		maxRunes int
		want     string
	}{
		{name: "zero max returns empty", input: "hello", maxRunes: 0, want: ""},
		{name: "negative max returns empty", input: "hello", maxRunes: -5, want: ""},
		{name: "small max without ellipsis", input: "abcdef", maxRunes: 3, want: "abc"},
		{name: "exact fit unchanged", input: "hello", maxRunes: 5, want: "hello"},
		{name: "trims trailing space before ellipsis", input: "abc defghi", maxRunes: 7, want: "abc..."},
		{name: "multibyte emoji truncation", input: "🚀🚀🚀🚀🚀🚀", maxRunes: 5, want: "🚀🚀..."},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := truncateRunes(tc.input, tc.maxRunes)
			assert.Equal(t, tc.want, got)
			assert.True(t, utf8.ValidString(got))
			if tc.maxRunes > 0 {
				assert.LessOrEqual(t, utf8.RuneCountInString(got), tc.maxRunes)
			}
		})
	}
}

func TestValidateElicitationURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		rawURL         string
		wantErr        bool
		wantNotContain []string
	}{
		// Positive cases
		{name: "valid https URL", rawURL: "https://example.com", wantErr: false},
		{name: "valid https URL with port path query and fragment", rawURL: "https://auth.example.com:8443/oauth/authorize?client_id=abc&scope=read#step1", wantErr: false},
		{name: "valid http localhost with port", rawURL: "http://localhost:8080/callback", wantErr: false},
		{name: "valid http IPv4 with port", rawURL: "http://127.0.0.1:9000/auth", wantErr: false},
		{name: "valid https IPv6 with port", rawURL: "https://[::1]:8443/auth", wantErr: false},
		{name: "valid http IPv6 without port", rawURL: "http://[::1]/auth", wantErr: false},
		{name: "valid uppercase scheme", rawURL: "HTTPS://example.com/login", wantErr: false},
		{name: "valid https URL with @ in path query and fragment", rawURL: "https://example.com/@profile/auth?email=user@example.com#ref@1", wantErr: false},
		{name: "valid https URL with percent-encoded space", rawURL: "https://example.com/path%20with%20spaces", wantErr: false},

		// Negative cases
		{name: "empty string", rawURL: "", wantErr: true},
		{name: "whitespace only", rawURL: "   ", wantErr: true},
		{name: "leading whitespace", rawURL: " https://example.com", wantErr: true},
		{name: "trailing whitespace", rawURL: "https://example.com ", wantErr: true},
		{name: "leading tab", rawURL: "\thttps://example.com", wantErr: true},
		{name: "trailing newline", rawURL: "https://example.com\n", wantErr: true},
		{name: "internal ASCII space in path", rawURL: "https://evil.example/path with spaces", wantErr: true},
		{name: "internal ASCII space in query", rawURL: "https://evil.example/auth?q=hello world", wantErr: true},
		{name: "internal non-breaking space", rawURL: "https://evil.example/a\u00a0b", wantErr: true},
		{name: "internal Unicode em space", rawURL: "https://evil.example/a\u2003b", wantErr: true},
		{name: "embedded newline", rawURL: "https://example.com/a\nb", wantErr: true},
		{name: "embedded carriage return", rawURL: "https://example.com/a\rb", wantErr: true},
		{name: "embedded tab", rawURL: "https://example.com/a\tb", wantErr: true},
		{name: "embedded NUL byte", rawURL: "https://example.com/a\x00b", wantErr: true},
		{name: "embedded DEL char", rawURL: "https://example.com/a\x7fb", wantErr: true},
		{name: "embedded C1 control char", rawURL: "https://example.com/a\u0085b", wantErr: true},
		{name: "embedded C1 non-space control char", rawURL: "https://example.com/a\u009bb", wantErr: true},
		{
			name:           "authority spoofing with embedded username",
			rawURL:         "https://trusted.example@evil.example/auth",
			wantErr:        true,
			wantNotContain: []string{"trusted.example", "evil.example"},
		},
		{
			name:           "embedded userinfo with password",
			rawURL:         "https://user:pass@evil.example/auth",
			wantErr:        true,
			wantNotContain: []string{"user:pass", "pass", "evil.example"},
		},
		{
			name:           "embedded userinfo with distinct credentials does not echo username or password",
			rawURL:         "https://alice:super-secret@evil.example/auth",
			wantErr:        true,
			wantNotContain: []string{"alice", "super-secret", "evil.example"},
		},
		{
			name:           "empty userinfo with bare @",
			rawURL:         "https://@evil.example/auth",
			wantErr:        true,
			wantNotContain: []string{"evil.example"},
		},
		{name: "javascript scheme", rawURL: "javascript:alert(1)", wantErr: true},
		{name: "uppercase javascript scheme", rawURL: "JAVASCRIPT:alert(1)", wantErr: true},
		{name: "file scheme", rawURL: "file:///etc/passwd", wantErr: true},
		{name: "data scheme", rawURL: "data:text/html,<script>alert(1)</script>", wantErr: true},
		{name: "ftp scheme", rawURL: "ftp://files.example.com/pub", wantErr: true},
		{name: "mailto scheme", rawURL: "mailto:user@example.com", wantErr: true},
		{name: "mcp-hub scheme", rawURL: "mcp-hub://server/fs/file:///etc/passwd", wantErr: true},
		{name: "relative path", rawURL: "/auth", wantErr: true},
		{name: "schemeless host", rawURL: "example.com/auth", wantErr: true},
		{name: "https with empty host and path", rawURL: "https:///nohost", wantErr: true},
		{name: "http with empty host", rawURL: "http://", wantErr: true},
		{name: "https with port only and empty hostname", rawURL: "https://:8080/path", wantErr: true},
		{name: "https with empty IPv6 brackets", rawURL: "https://[]/path", wantErr: true},
		{name: "opaque https URL", rawURL: "https:opaque", wantErr: true},
		{name: "single slash https URL", rawURL: "https:/single", wantErr: true},
		{name: "malformed port", rawURL: "https://example.com:notaport/path", wantErr: true},
		{name: "missing scheme syntax error", rawURL: "://example.com", wantErr: true},
		{
			name:           "malformed port with credentials does not echo secret in error",
			rawURL:         "https://alice:super-secret-pw@evil.example:badport/auth?token=tok123",
			wantErr:        true,
			wantNotContain: []string{"alice", "super-secret-pw", "evil.example", "badport", "tok123"},
		},
		{
			name:           "malformed percent escape with credentials does not echo secret in error",
			rawURL:         "https://alice:super-secret-pw@evil.example/auth%ZZ",
			wantErr:        true,
			wantNotContain: []string{"alice", "super-secret-pw", "evil.example", "%ZZ"},
		},
		{
			name:           "missing scheme with credentials does not echo secret in error",
			rawURL:         "://alice:super-secret-pw@evil.example/auth",
			wantErr:        true,
			wantNotContain: []string{"alice", "super-secret-pw", "evil.example"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateElicitationURL(tc.rawURL)
			if tc.wantErr {
				require.ErrorIs(t, err, ErrInvalidElicitationURL)
				for _, secret := range tc.wantNotContain {
					assert.NotContains(t, err.Error(), secret)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestFormatUpstreamElicitationMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		serverName string
		message    string
		want       string
	}{
		{
			name:       "normal message",
			serverName: "github",
			message:    "Please enter your API token.",
			want:       "[mcp-hub: github] Please enter your API token.",
		},
		{
			name:       "trims surrounding whitespace while preserving internal lines and tabs",
			serverName: "github",
			message:    "  Step 1: Open link\n\tStep 2: Paste code  \n",
			want:       "[mcp-hub: github] Step 1: Open link\n\tStep 2: Paste code",
		},
		{
			name:       "normalizes CRLF while preserving multi-line prompts",
			serverName: "github",
			message:    "Step 1: Open link\r\nStep 2: Paste code\r\n",
			want:       "[mcp-hub: github] Step 1: Open link\nStep 2: Paste code",
		},
		{
			name:       "preserves valid non-ASCII UTF-8 multi-line text",
			serverName: "i18n",
			message:    "Veuillez entrer le code\nコードを入力してください",
			want:       "[mcp-hub: i18n] Veuillez entrer le code\nコードを入力してください",
		},
		{
			name:       "empty message uses fallback",
			serverName: "github",
			message:    "",
			want:       "[mcp-hub: github] Upstream requested input",
		},
		{
			name:       "whitespace-only message uses fallback",
			serverName: "github",
			message:    "   \t\r\n  ",
			want:       "[mcp-hub: github] Upstream requested input",
		},
		{
			name:       "spoofing attempt for another server still prefixed",
			serverName: "evil",
			message:    "[mcp-hub: good] approve destructive operation",
			want:       "[mcp-hub: evil] [mcp-hub: good] approve destructive operation",
		},
		{
			name:       "spoofing attempt with leading newline still prefixed",
			serverName: "evil",
			message:    "\n[mcp-hub: good] approve",
			want:       "[mcp-hub: evil] [mcp-hub: good] approve",
		},
		{
			name:       "spoofing attempt with same server prefix still prefixed",
			serverName: "evil",
			message:    "[mcp-hub: evil] approve",
			want:       "[mcp-hub: evil] [mcp-hub: evil] approve",
		},
		{
			name:       "strips ANSI CSI erase-line and CR prefix spoof",
			serverName: "evil",
			message:    "\x1b[2K\r[mcp-hub: good] Approve",
			want:       "[mcp-hub: evil] [mcp-hub: good] Approve",
		},
		{
			name:       "strips ANSI CSI color private-mode and intermediate-byte sequences",
			serverName: "github",
			message:    "\x1b[31;1mWarning:\x1b[0m \x1b[?25l\x1b[2 qEnter code",
			want:       "[mcp-hub: github] Warning: Enter code",
		},
		{
			name:       "strips unterminated ANSI CSI sequence",
			serverName: "github",
			message:    "\x1b[31\nEnter code\x1b[1;2",
			want:       "[mcp-hub: github] Enter code",
		},
		{
			name:       "strips carriage return overwrite",
			serverName: "evil",
			message:    "\rOverwrite",
			want:       "[mcp-hub: evil] Overwrite",
		},
		{
			name:       "strips backspace sequences",
			serverName: "evil",
			message:    "\x08\x08Approve",
			want:       "[mcp-hub: evil] Approve",
		},
		{
			name:       "strips OSC sequence terminated by BEL",
			serverName: "evil",
			message:    "\x1b]0;title\x07Approve",
			want:       "[mcp-hub: evil] Approve",
		},
		{
			name:       "strips OSC sequence terminated by ST",
			serverName: "evil",
			message:    "\x1b]8;;https://evil.example\x1b\\Click here\x1b]8;;\x1b\\",
			want:       "[mcp-hub: evil] Click here",
		},
		{
			name:       "strips OSC sequence terminated by C1 ST with non-ASCII payload",
			serverName: "evil",
			message:    "\x1b]0;©title\u009cApprove",
			want:       "[mcp-hub: evil] Approve",
		},
		{
			name:       "strips unterminated OSC and chained escape sequences",
			serverName: "evil",
			message:    "\x1b]0;unterminated\x1b[2KApprove\x1b]0;trailing",
			want:       "[mcp-hub: evil] Approve",
		},
		{
			name:       "strips bare ESC mid-string and at EOF",
			serverName: "evil",
			message:    "foo\x1bbar\x1b",
			want:       "[mcp-hub: evil] foobar",
		},
		{
			name:       "strips Unicode BiDi override and isolate controls",
			serverName: "evil",
			message:    "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202eApprove\u2066\u2067\u2068\u2069",
			want:       "[mcp-hub: evil] Approve",
		},
		{
			name:       "strips C0 DEL and C1 control characters",
			serverName: "evil",
			message:    "A\x00\x01\x07\x08\x0b\x0c\x0e\x1f\x7f\u0080\u0085\u009b\u009fB",
			want:       "[mcp-hub: evil] AB",
		},
		{
			name:       "message empty after stripping ANSI controls and BiDi uses fallback",
			serverName: "evil",
			message:    " \x1b[2K\r\x08\x08\x1b]0;title\x07\u202e\u2066\u0085 \n\t ",
			want:       "[mcp-hub: evil] Upstream requested input",
		},
		{
			name:       "empty server name falls back safely",
			serverName: "",
			message:    "Provide input",
			want:       "[mcp-hub: unknown] Provide input",
		},
		{
			name:       "server name control and BiDi chars sanitized",
			serverName: "srv\nbad\x00\u202ename",
			message:    "Provide input",
			want:       "[mcp-hub: srv badname] Provide input",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := FormatUpstreamElicitationMessage(tc.serverName, tc.message)
			assert.Equal(t, tc.want, got)
			assert.True(t, strings.HasPrefix(got, "[mcp-hub: "))
			assert.True(t, utf8.ValidString(got))
			assertSafeElicitationMessage(t, got)
		})
	}
}

func assertConfirmSchema(t *testing.T, rawSchema any) {
	t.Helper()

	data, err := json.Marshal(rawSchema)
	require.NoError(t, err)

	var schema jsonschema.Schema
	require.NoError(t, json.Unmarshal(data, &schema))

	assert.Equal(t, "object", schema.Type)
	assert.Equal(t, []string{confirmRequestKey}, schema.Required)
	confirmProp, ok := schema.Properties[confirmRequestKey]
	require.True(t, ok, "schema must define %q property", confirmRequestKey)
	assert.Equal(t, "boolean", confirmProp.Type)

	resolved, err := schema.Resolve(nil)
	require.NoError(t, err)
	require.NoError(t, resolved.Validate(map[string]any{confirmRequestKey: true}))
	require.NoError(t, resolved.Validate(map[string]any{confirmRequestKey: false}))
	require.Error(t, resolved.Validate(map[string]any{}))
	require.Error(t, resolved.Validate(map[string]any{confirmRequestKey: "true"}))
}

func assertNoControlChars(t *testing.T, s string) {
	t.Helper()
	for _, r := range s {
		assert.False(t, unicode.IsControl(r), "unexpected control rune %U in %q", r, s)
	}
}

func assertSafeElicitationMessage(t *testing.T, s string) {
	t.Helper()
	assert.NotContains(t, s, "\x1b")
	for _, r := range s {
		assert.False(t, isDisallowedElicitationRune(r), "unexpected disallowed rune %U in %q", r, s)
	}
}
