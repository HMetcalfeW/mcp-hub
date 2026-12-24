package catalog

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

func int64Ptr(v int64) *int64 {
	return &v
}

func TestEncodeAndDecodeResourceURI(t *testing.T) {
	t.Run("positive round trips", func(t *testing.T) {
		tests := []struct {
			name        string
			serverName  string
			rawURI      string
			wantEncoded string
		}{
			{
				name:        "file URI",
				serverName:  "fs",
				rawURI:      "file:///README.md",
				wantEncoded: "mcp-hub://server/fs/file:///README.md",
			},
			{
				name:        "https URI with query and fragment",
				serverName:  "web",
				rawURI:      "https://host/p?a=1&b=2#frag",
				wantEncoded: "mcp-hub://server/web/https://host/p?a=1&b=2#frag",
			},
			{
				name:        "opaque URN",
				serverName:  "books",
				rawURI:      "urn:isbn:123",
				wantEncoded: "mcp-hub://server/books/urn:isbn:123",
			},
			{
				name:        "uppercase server name preserved",
				serverName:  "GitHub",
				rawURI:      "file:///README.md",
				wantEncoded: "mcp-hub://server/GitHub/file:///README.md",
			},
			{
				name:        "server name with punctuation",
				serverName:  "my-srv_1.v2",
				rawURI:      "postgres://db/public/users",
				wantEncoded: "mcp-hub://server/my-srv_1.v2/postgres://db/public/users",
			},
			{
				name:        "printable unicode path",
				serverName:  "docs",
				rawURI:      "file:///docs/café/日本語.md",
				wantEncoded: "mcp-hub://server/docs/file:///docs/café/日本語.md",
			},
			{
				name:        "RFC 6570 simple expression",
				serverName:  "fs",
				rawURI:      "file:///items/{id}",
				wantEncoded: "mcp-hub://server/fs/file:///items/{id}",
			},
			{
				name:        "RFC 6570 reserved expansion",
				serverName:  "fs",
				rawURI:      "file:///repo/{+path}",
				wantEncoded: "mcp-hub://server/fs/file:///repo/{+path}",
			},
			{
				name:        "RFC 6570 query expansion",
				serverName:  "api",
				rawURI:      "https://api.example.com/search{?q,page}",
				wantEncoded: "mcp-hub://server/api/https://api.example.com/search{?q,page}",
			},
			{
				name:        "RFC 6570 fragment expansion",
				serverName:  "docs",
				rawURI:      "docs://manual/{#frag}",
				wantEncoded: "mcp-hub://server/docs/docs://manual/{#frag}",
			},
			{
				name:        "spoofed upstream hub URI stays scoped to evil",
				serverName:  "evil",
				rawURI:      "mcp-hub://server/good/secret",
				wantEncoded: "mcp-hub://server/evil/mcp-hub://server/good/secret",
			},
			{
				name:        "dots inside path segment name allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/a..b/file.txt",
				wantEncoded: "mcp-hub://server/fs/file:///repo/a..b/file.txt",
			},
			{
				name:        "dot-dot in query string allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/README.md?diff=a..b&rel=../other",
				wantEncoded: "mcp-hub://server/fs/file:///repo/README.md?diff=a..b&rel=../other",
			},
			{
				name:        "parent dot-segment in query path value allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/README.md?path=/../other",
				wantEncoded: "mcp-hub://server/fs/file:///repo/README.md?path=/../other",
			},
			{
				name:        "dot-dot in fragment allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/README.md#..",
				wantEncoded: "mcp-hub://server/fs/file:///repo/README.md#..",
			},
			{
				name:        "parent dot-segment in fragment path allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/README.md#a/../b",
				wantEncoded: "mcp-hub://server/fs/file:///repo/README.md#a/../b",
			},
			{
				name:        "RFC 6570 path template allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/{path}",
				wantEncoded: "mcp-hub://server/fs/file:///repo/{path}",
			},
			{
				name:        "RFC 6570 template followed by query dot-dot allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/{id}?diff=a..b&rel=/../other",
				wantEncoded: "mcp-hub://server/fs/file:///repo/{id}?diff=a..b&rel=/../other",
			},
			{
				name:        "single dot segment allowed",
				serverName:  "fs",
				rawURI:      "file:///./README.md",
				wantEncoded: "mcp-hub://server/fs/file:///./README.md",
			},
			{
				name:        "encoded single dot segment allowed",
				serverName:  "fs",
				rawURI:      "file:///%2e/README.md",
				wantEncoded: "mcp-hub://server/fs/file:///%2e/README.md",
			},
			{
				name:        "triple dot segment allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/.../file.txt",
				wantEncoded: "mcp-hub://server/fs/file:///repo/.../file.txt",
			},
			{
				name:        "double-encoded dot-dot not normalized and allowed",
				serverName:  "fs",
				rawURI:      "file:///repo/%252e%252e/file.txt",
				wantEncoded: "mcp-hub://server/fs/file:///repo/%252e%252e/file.txt",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				encoded, err := EncodeResourceURI(tc.serverName, tc.rawURI)
				require.NoError(t, err)
				assert.Equal(t, tc.wantEncoded, encoded)

				// Non-template URIs must parse cleanly under net/url with non-empty host.
				if !strings.Contains(tc.rawURI, "{") {
					parsed, parseErr := url.Parse(encoded)
					require.NoError(t, parseErr)
					assert.Equal(t, "mcp-hub", parsed.Scheme)
					assert.Equal(t, "server", parsed.Host)
				}

				gotServer, gotRaw, err := DecodeResourceURI(encoded)
				require.NoError(t, err)
				assert.Equal(t, tc.serverName, gotServer)
				assert.Equal(t, tc.rawURI, gotRaw)
			})
		}
	})

	t.Run("negative encode cases", func(t *testing.T) {
		tests := []struct {
			name       string
			serverName string
			rawURI     string
		}{
			{name: "empty server name", serverName: "", rawURI: "file:///a"},
			{name: "dot server name", serverName: ".", rawURI: "file:///a"},
			{name: "dot-dot server name", serverName: "..", rawURI: "file:///a"},
			{name: "server name with double underscore", serverName: "a__b", rawURI: "file:///a"},
			{name: "server name with slash", serverName: "a/b", rawURI: "file:///a"},
			{name: "server name with percent", serverName: "a%2Fb", rawURI: "file:///a"},
			{name: "server name exceeds max length", serverName: strings.Repeat("a", servercfg.MaxServerNameLen+1), rawURI: "file:///a"},
			{name: "empty raw URI", serverName: "fs", rawURI: ""},
			{name: "whitespace-only raw URI", serverName: "fs", rawURI: "   "},
			{name: "CR in raw URI", serverName: "fs", rawURI: "file:///a\rb"},
			{name: "LF in raw URI", serverName: "fs", rawURI: "file:///a\nb"},
			{name: "NUL in raw URI", serverName: "fs", rawURI: "file:///a\x00b"},
			{name: "tab in raw URI", serverName: "fs", rawURI: "file:///a\tb"},
			{name: "DEL in raw URI", serverName: "fs", rawURI: "file:///a\x7fb"},
			{name: "C1 control in raw URI", serverName: "fs", rawURI: "file:///a\u0085b"},
			{name: "leading dot-dot traversal", serverName: "evil", rawURI: "../good/file:///secret"},
			{name: "multi-level dot-dot traversal after authority", serverName: "evil", rawURI: "https://x/../../../../good/file:///secret"},
			{name: "lowercase percent-encoded dot-dot", serverName: "evil", rawURI: "%2e%2e/good/file:///secret"},
			{name: "dot plus uppercase percent-encoded dot", serverName: "evil", rawURI: ".%2E/good/file:///secret"},
			{name: "uppercase percent-encoded dot plus dot", serverName: "evil", rawURI: "%2E./good/file:///secret"},
			{name: "mixed-case percent-encoded dot-dot", serverName: "evil", rawURI: "%2e%2E/good/file:///secret"},
			{name: "backslash dot-dot traversal", serverName: "evil", rawURI: `..\good\file:///secret`},
			{name: "nested path dot-dot traversal", serverName: "evil", rawURI: "file:///a/b/../../good/secret"},
			{name: "bare parent dot-segment", serverName: "evil", rawURI: ".."},
			{name: "parent dot-segment with trailing space", serverName: "evil", rawURI: ".. "},
			{name: "encoded parent dot-segment with trailing space", serverName: "evil", rawURI: "%2e%2e "},
			{name: "parent dot-segment before query", serverName: "evil", rawURI: "..?a=1"},
			{name: "parent dot-segment before fragment", serverName: "evil", rawURI: "..#frag"},
			{name: "dot-dot after RFC 6570 query expression", serverName: "evil", rawURI: "file:///repo/{?a}/../../good/secret"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				encoded, err := EncodeResourceURI(tc.serverName, tc.rawURI)
				require.ErrorIs(t, err, ErrInvalidResourceURI)
				assert.Empty(t, encoded)
			})
		}
	})

	t.Run("negative decode cases", func(t *testing.T) {
		tests := []struct {
			name   string
			hubURI string
		}{
			{name: "empty URI", hubURI: ""},
			{name: "wrong scheme hub", hubURI: "hub://server/fs/file:///a"},
			{name: "uppercase scheme", hubURI: "MCP-HUB://server/fs/file:///a"},
			{name: "uppercase host", hubURI: "mcp-hub://SERVER/fs/file:///a"},
			{name: "plain file URI", hubURI: "file:///etc/passwd"},
			{name: "prefix only", hubURI: ResourceURIPrefix},
			{name: "missing separator after server", hubURI: "mcp-hub://server/fs"},
			{name: "empty server segment", hubURI: "mcp-hub://server//file:///a"},
			{name: "missing raw URI", hubURI: "mcp-hub://server/fs/"},
			{name: "whitespace-only raw URI", hubURI: "mcp-hub://server/fs/   "},
			{name: "traversal server dot-dot", hubURI: "mcp-hub://server/../global/x"},
			{name: "traversal server dot", hubURI: "mcp-hub://server/./global/x"},
			{name: "percent in server name", hubURI: "mcp-hub://server/a%2Fb/x"},
			{name: "double underscore in server name", hubURI: "mcp-hub://server/a__b/x"},
			{name: "CR in raw URI", hubURI: "mcp-hub://server/fs/file:///a\rb"},
			{name: "LF in raw URI", hubURI: "mcp-hub://server/fs/file:///a\nb"},
			{name: "NUL in raw URI", hubURI: "mcp-hub://server/fs/file:///a\x00b"},
			{name: "DEL in raw URI", hubURI: "mcp-hub://server/fs/file:///a\x7fb"},
			{name: "dot-dot traversal in raw URI", hubURI: "mcp-hub://server/evil/../good/file:///secret"},
			{name: "multi-level dot-dot in raw URI", hubURI: "mcp-hub://server/evil/https://x/../../../../good/file:///secret"},
			{name: "lowercase percent-encoded dot-dot in raw URI", hubURI: "mcp-hub://server/evil/%2e%2e/good/file:///secret"},
			{name: "dot plus uppercase percent-encoded dot in raw URI", hubURI: "mcp-hub://server/evil/.%2E/good/file:///secret"},
			{name: "uppercase percent-encoded dot plus dot in raw URI", hubURI: "mcp-hub://server/evil/%2E./good/file:///secret"},
			{name: "backslash dot-dot in raw URI", hubURI: `mcp-hub://server/evil/..\good\file:///secret`},
			{name: "nested dot-dot in raw URI", hubURI: "mcp-hub://server/evil/file:///a/b/../../good/secret"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				srv, raw, err := DecodeResourceURI(tc.hubURI)
				require.ErrorIs(t, err, ErrInvalidResourceURI)
				assert.Empty(t, srv)
				assert.Empty(t, raw)
			})
		}
	})
}

func TestResourceURITemplateRFC6570Compatibility(t *testing.T) {
	// Exercise go-sdk's AddResourceTemplate (which parses templates with uritemplate/v3)
	// and ReadResource template matching end-to-end without promoting uritemplate/v3 in go.mod.
	tests := []struct {
		name           string
		serverName     string
		rawTemplate    string
		expandedRawURI string
	}{
		{
			name:           "simple variable",
			serverName:     "fs",
			rawTemplate:    "file:///items/{id}",
			expandedRawURI: "file:///items/42",
		},
		{
			name:           "reserved path expansion",
			serverName:     "GitHub",
			rawTemplate:    "file:///repo/{+path}",
			expandedRawURI: "file:///repo/internal/catalog/uri.go",
		},
		{
			name:           "query expansion",
			serverName:     "api",
			rawTemplate:    "https://api.example.com/search{?q,page}",
			expandedRawURI: "https://api.example.com/search?q=mcp&page=2",
		},
		{
			name:           "fragment expansion",
			serverName:     "docs",
			rawTemplate:    "docs://manual/{#frag}",
			expandedRawURI: "docs://manual/#overview",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encodedTmpl, err := EncodeResourceURI(tc.serverName, tc.rawTemplate)
			require.NoError(t, err)
			expandedHubURI, err := EncodeResourceURI(tc.serverName, tc.expandedRawURI)
			require.NoError(t, err)

			srv := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
			var matchedURI string
			require.NotPanics(t, func() {
				srv.AddResourceTemplate(&mcp.ResourceTemplate{
					Name:        tc.name,
					URITemplate: encodedTmpl,
				}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
					matchedURI = req.Params.URI
					return &mcp.ReadResourceResult{
						Contents: []*mcp.ResourceContents{{URI: req.Params.URI, Text: "ok"}},
					}, nil
				})
			})

			ct, st := mcp.NewInMemoryTransports()
			ctx := t.Context()
			ss, err := srv.Connect(ctx, st, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = ss.Close() })

			client := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1.0.0"}, nil)
			cs, err := client.Connect(ctx, ct, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = cs.Close() })

			res, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: expandedHubURI})
			require.NoError(t, err)
			require.Len(t, res.Contents, 1)
			assert.Equal(t, expandedHubURI, matchedURI)

			gotServer, gotRaw, err := DecodeResourceURI(matchedURI)
			require.NoError(t, err)
			assert.Equal(t, tc.serverName, gotServer)
			assert.Equal(t, tc.expandedRawURI, gotRaw)
		})
	}
}

func TestCanonicalAndResolvePromptID(t *testing.T) {
	t.Run("positive round trips", func(t *testing.T) {
		tests := []struct {
			name       string
			serverName string
			promptName string
			wantID     string
		}{
			{
				name:       "standard prompt",
				serverName: "github",
				promptName: "review_pr",
				wantID:     "github__review_pr",
			},
			{
				name:       "uppercase preserved",
				serverName: "GitHub",
				promptName: "ReviewPR",
				wantID:     "GitHub__ReviewPR",
			},
			{
				name:       "prompt name containing double underscore",
				serverName: "my-srv_1.v2",
				promptName: "nested__prompt__name",
				wantID:     "my-srv_1.v2__nested__prompt__name",
			},
			{
				name:       "prompt name with internal space",
				serverName: "docs",
				promptName: "summarize doc",
				wantID:     "docs__summarize doc",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				id := CanonicalPromptID(tc.serverName, tc.promptName)
				assert.Equal(t, tc.wantID, id)

				gotServer, gotPrompt, err := ResolvePromptID(id)
				require.NoError(t, err)
				assert.Equal(t, tc.serverName, gotServer)
				assert.Equal(t, tc.promptName, gotPrompt)
			})
		}
	})

	t.Run("negative resolve cases", func(t *testing.T) {
		tests := []struct {
			name string
			id   string
		}{
			{name: "empty id", id: ""},
			{name: "missing delimiter", id: "github_review"},
			{name: "empty server", id: "__review"},
			{name: "empty prompt", id: "github__"},
			{name: "whitespace-only prompt", id: "github__   "},
			{name: "leading whitespace server", id: " github__review"},
			{name: "trailing whitespace server", id: "github __review"},
			{name: "leading whitespace prompt", id: "github__ review"},
			{name: "trailing whitespace prompt", id: "github__review "},
			{name: "invalid server dot-dot", id: "..__review"},
			{name: "invalid server slash", id: "a/b__review"},
			{name: "LF in prompt", id: "github__a\nb"},
			{name: "CR in prompt", id: "github__a\rb"},
			{name: "tab in prompt", id: "github__a\tb"},
			{name: "NUL in prompt", id: "github__a\x00b"},
			{name: "DEL in prompt", id: "github__a\x7fb"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				srv, prompt, err := ResolvePromptID(tc.id)
				require.ErrorIs(t, err, ErrInvalidPromptID)
				assert.Empty(t, srv)
				assert.Empty(t, prompt)
			})
		}
	})
}

func TestRewriteContentResourceURIs(t *testing.T) {
	t.Run("nil and empty inputs", func(t *testing.T) {
		assert.Nil(t, RewriteContentResourceURIs("fs", nil, nil))
		empty := []mcp.Content{}
		got := RewriteContentResourceURIs("fs", empty, nil)
		assert.Empty(t, got)
	})

	t.Run("non-resource content left untouched", func(t *testing.T) {
		text := &mcp.TextContent{Text: "hello"}
		img := &mcp.ImageContent{Data: []byte{1, 2, 3}, MIMEType: "image/png"}
		audio := &mcp.AudioContent{Data: []byte{4, 5}, MIMEType: "audio/wav"}
		in := []mcp.Content{text, img, audio}

		out := RewriteContentResourceURIs("fs", in, nil)
		require.Len(t, out, 3)
		assert.Same(t, text, out[0])
		assert.Same(t, img, out[1])
		assert.Same(t, audio, out[2])
	})

	t.Run("rewrites resource link and embedded resource with deep clone isolation", func(t *testing.T) {
		text := &mcp.TextContent{Text: "summary"}
		linkAnn := &mcp.Annotations{
			Audience:     []mcp.Role{"user"},
			LastModified: "2026-07-01T00:00:00Z",
		}
		linkAnn.SetPriority(0)
		link := &mcp.ResourceLink{
			URI:         "file:///README.md",
			Name:        "readme",
			Title:       "README",
			Description: "Project readme",
			MIMEType:    "text/markdown",
			Size:        int64Ptr(128),
			Meta:        mcp.Meta{"nested": map[string]any{"k": "v"}},
			Annotations: linkAnn,
			Icons:       []mcp.Icon{{Source: "https://example.com/i.png", Sizes: []string{"32x32"}}},
		}
		embAnn := &mcp.Annotations{Audience: []mcp.Role{"assistant"}, Priority: 0.8}
		emb := &mcp.EmbeddedResource{
			Resource: &mcp.ResourceContents{
				URI:      "https://host/p?a=1#frag",
				MIMEType: "application/octet-stream",
				Blob:     []byte("raw-bytes"),
				Meta:     mcp.Meta{"res_k": "res_v"},
			},
			Meta:        mcp.Meta{"emb_k": "emb_v"},
			Annotations: embAnn,
		}
		in := []mcp.Content{text, link, emb}

		out := RewriteContentResourceURIs("GitHub", in, nil)
		require.Len(t, out, 3)
		assert.Same(t, text, out[0])

		gotLink, ok := out[1].(*mcp.ResourceLink)
		require.True(t, ok)
		assert.NotSame(t, link, gotLink)
		assert.Equal(t, "mcp-hub://server/GitHub/file:///README.md", gotLink.URI)
		assert.Equal(t, "file:///README.md", link.URI)
		assert.True(t, gotLink.Annotations.HasPriority())
		assert.InDelta(t, 0.0, gotLink.Annotations.Priority, 0)

		gotEmb, ok := out[2].(*mcp.EmbeddedResource)
		require.True(t, ok)
		assert.NotSame(t, emb, gotEmb)
		assert.NotSame(t, emb.Resource, gotEmb.Resource)
		assert.Equal(t, "mcp-hub://server/GitHub/https://host/p?a=1#frag", gotEmb.Resource.URI)
		assert.Equal(t, "https://host/p?a=1#frag", emb.Resource.URI)

		// Mutate every nested field on cloned output and assert original input is unchanged.
		*gotLink.Size = 999
		gotLink.Meta["nested"].(map[string]any)["k"] = "mutated"
		gotLink.Annotations.Audience[0] = "assistant"
		gotLink.Icons[0].Sizes[0] = "64x64"
		gotEmb.Resource.Blob[0] = 'X'
		gotEmb.Resource.Meta["res_k"] = "mutated"
		gotEmb.Meta["emb_k"] = "mutated"
		gotEmb.Annotations.Audience[0] = "user"

		assert.Equal(t, int64(128), *link.Size)
		assert.Equal(t, "v", link.Meta["nested"].(map[string]any)["k"])
		assert.Equal(t, mcp.Role("user"), link.Annotations.Audience[0])
		assert.Equal(t, "32x32", link.Icons[0].Sizes[0])
		assert.Equal(t, []byte("raw-bytes"), emb.Resource.Blob)
		assert.Equal(t, "res_v", emb.Resource.Meta["res_k"])
		assert.Equal(t, "emb_v", emb.Meta["emb_k"])
		assert.Equal(t, mcp.Role("assistant"), emb.Annotations.Audience[0])
	})

	t.Run("spoofed resource URIs stay scoped to evil server", func(t *testing.T) {
		in := []mcp.Content{
			&mcp.ResourceLink{URI: "mcp-hub://server/good/secret"},
			&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "mcp-hub://server/good/secret", Text: "x"}},
		}

		out := RewriteContentResourceURIs("evil", in, nil)
		require.Len(t, out, 2)

		linkURI := out[0].(*mcp.ResourceLink).URI
		srv, raw, err := DecodeResourceURI(linkURI)
		require.NoError(t, err)
		assert.Equal(t, "evil", srv)
		assert.Equal(t, "mcp-hub://server/good/secret", raw)

		embURI := out[1].(*mcp.EmbeddedResource).Resource.URI
		srv, raw, err = DecodeResourceURI(embURI)
		require.NoError(t, err)
		assert.Equal(t, "evil", srv)
		assert.Equal(t, "mcp-hub://server/good/secret", raw)
	})

	t.Run("negative malformed or nil entries sanitized fail-closed", func(t *testing.T) {
		var nilLink *mcp.ResourceLink
		var nilEmb *mcp.EmbeddedResource
		emptyResEmb := &mcp.EmbeddedResource{Resource: nil}
		emptyLink := &mcp.ResourceLink{URI: ""}
		badLink := &mcp.ResourceLink{URI: "file:///bad\nuri", Name: "bad"}
		emptyEmb := &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: ""}}
		badEmb := &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///bad\nemb", Text: "x"}}

		in := []mcp.Content{nil, nilLink, nilEmb, emptyResEmb, emptyLink, badLink, emptyEmb, badEmb}
		out := RewriteContentResourceURIs("fs", in, nil)
		require.Len(t, out, len(in))
		assert.Nil(t, out[0])
		assert.Same(t, emptyLink, out[4])
		assert.Empty(t, out[4].(*mcp.ResourceLink).URI)

		gotBadLink, ok := out[5].(*mcp.ResourceLink)
		require.True(t, ok)
		assert.NotSame(t, badLink, gotBadLink)
		assert.Empty(t, gotBadLink.URI)
		assert.Equal(t, "bad", gotBadLink.Name)
		assert.Equal(t, "file:///bad\nuri", badLink.URI)

		assert.Same(t, emptyEmb, out[6])
		assert.Empty(t, out[6].(*mcp.EmbeddedResource).Resource.URI)

		gotBadEmb, ok := out[7].(*mcp.EmbeddedResource)
		require.True(t, ok)
		assert.NotSame(t, badEmb, gotBadEmb)
		assert.NotSame(t, badEmb.Resource, gotBadEmb.Resource)
		assert.Empty(t, gotBadEmb.Resource.URI)
		assert.Equal(t, "x", gotBadEmb.Resource.Text)
		assert.Equal(t, "file:///bad\nemb", badEmb.Resource.URI)

		// Invalid server name fails closed by clearing URIs without mutating input.
		validLink := &mcp.ResourceLink{URI: "file:///ok.txt"}
		validEmb := &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///ok.md"}}
		outInvalidSrv := RewriteContentResourceURIs("../bad", []mcp.Content{validLink, validEmb}, nil)
		require.Len(t, outInvalidSrv, 2)
		assert.NotSame(t, validLink, outInvalidSrv[0])
		assert.Empty(t, outInvalidSrv[0].(*mcp.ResourceLink).URI)
		assert.Equal(t, "file:///ok.txt", validLink.URI)
		assert.NotSame(t, validEmb, outInvalidSrv[1])
		assert.NotSame(t, validEmb.Resource, outInvalidSrv[1].(*mcp.EmbeddedResource).Resource)
		assert.Empty(t, outInvalidSrv[1].(*mcp.EmbeddedResource).Resource.URI)
		assert.Equal(t, "file:///ok.md", validEmb.Resource.URI)
	})
}

func TestRewriteContentResourceURIsControlCharSpoofing(t *testing.T) {
	tests := []struct {
		name   string
		rawURI string
	}{
		{name: "trailing LF spoofed hub URI", rawURI: "mcp-hub://server/good/file:///secret\n"},
		{name: "leading tab spoofed hub URI", rawURI: "\tmcp-hub://server/good/file:///secret"},
		{name: "CRLF in file URI", rawURI: "file:///a\r\nb"},
		{name: "NUL byte spoofed hub URI", rawURI: "mcp-hub://server/good/file:///secret\x00"},
		{name: "whitespace only URI", rawURI: "   "},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertContentSpoofingFailClosed(t, tc.rawURI)
		})
	}
}

func assertContentSpoofingFailClosed(t *testing.T, rawURI string) {
	t.Helper()
	link := &mcp.ResourceLink{URI: rawURI, Name: "spoof", Size: int64Ptr(42), Meta: mcp.Meta{"k": "v"}}
	emb := &mcp.EmbeddedResource{
		Resource: &mcp.ResourceContents{
			URI: rawURI, MIMEType: "application/octet-stream", Blob: []byte{}, Meta: mcp.Meta{"rk": "rv"},
		},
		Meta: mcp.Meta{"ek": "ev"},
	}

	out := RewriteContentResourceURIs("evil", []mcp.Content{link, emb}, nil)
	require.Len(t, out, 2)

	gotLink, ok := out[0].(*mcp.ResourceLink)
	require.True(t, ok)
	assert.NotSame(t, link, gotLink)
	assert.Empty(t, gotLink.URI)
	assert.Equal(t, "spoof", gotLink.Name)
	assert.Equal(t, rawURI, link.URI)

	gotEmb, ok := out[1].(*mcp.EmbeddedResource)
	require.True(t, ok)
	assert.NotSame(t, emb, gotEmb)
	assert.NotSame(t, emb.Resource, gotEmb.Resource)
	assert.Empty(t, gotEmb.Resource.URI)
	assert.NotNil(t, gotEmb.Resource.Blob)
	assert.Empty(t, gotEmb.Resource.Blob)
	assert.Equal(t, rawURI, emb.Resource.URI)

	// Verify deep-clone isolation on fail-closed copies.
	*gotLink.Size = 99
	gotLink.Meta["k"] = "mutated"
	gotEmb.Meta["ek"] = "mutated"
	gotEmb.Resource.Meta["rk"] = "mutated"
	assert.Equal(t, int64(42), *link.Size)
	assert.Equal(t, "v", link.Meta["k"])
	assert.Equal(t, "ev", emb.Meta["ek"])
	assert.Equal(t, "rv", emb.Resource.Meta["rk"])
}

func TestRewritePromptMessageResourceURIs(t *testing.T) {
	t.Run("nil and empty inputs", func(t *testing.T) {
		assert.Nil(t, RewritePromptMessageResourceURIs("fs", nil, nil))
		assert.Empty(t, RewritePromptMessageResourceURIs("fs", []*mcp.PromptMessage{}, nil))
	})

	t.Run("text-only messages untouched", func(t *testing.T) {
		msg := &mcp.PromptMessage{Role: "user", Content: &mcp.TextContent{Text: "hi"}}
		out := RewritePromptMessageResourceURIs("fs", []*mcp.PromptMessage{msg}, nil)
		require.Len(t, out, 1)
		assert.Same(t, msg, out[0])
	})

	t.Run("rewrites prompt resource links and embedded resources without mutating input", func(t *testing.T) {
		textMsg := &mcp.PromptMessage{Role: "user", Content: &mcp.TextContent{Text: "context"}}
		linkMsg := &mcp.PromptMessage{
			Role:    "assistant",
			Content: &mcp.ResourceLink{URI: "file:///guide.md", Name: "guide"},
		}
		embMsg := &mcp.PromptMessage{
			Role: "user",
			Content: &mcp.EmbeddedResource{
				Resource: &mcp.ResourceContents{URI: "mcp-hub://server/good/secret", Text: "body"},
			},
		}
		nilContentMsg := &mcp.PromptMessage{Role: "user", Content: nil}
		in := []*mcp.PromptMessage{nil, textMsg, nilContentMsg, linkMsg, embMsg}

		out := RewritePromptMessageResourceURIs("evil", in, nil)
		require.Len(t, out, 5)
		assert.Nil(t, out[0])
		assert.Same(t, textMsg, out[1])
		assert.Same(t, nilContentMsg, out[2])

		assert.NotSame(t, linkMsg, out[3])
		assert.Equal(t, mcp.Role("assistant"), out[3].Role)
		assert.Equal(t, "mcp-hub://server/evil/file:///guide.md", out[3].Content.(*mcp.ResourceLink).URI)
		assert.Equal(t, "file:///guide.md", linkMsg.Content.(*mcp.ResourceLink).URI)

		assert.NotSame(t, embMsg, out[4])
		assert.Equal(t, "mcp-hub://server/evil/mcp-hub://server/good/secret", out[4].Content.(*mcp.EmbeddedResource).Resource.URI)
		assert.Equal(t, "mcp-hub://server/good/secret", embMsg.Content.(*mcp.EmbeddedResource).Resource.URI)
	})

	t.Run("negative invalid server and control chars fail closed without mutating input", func(t *testing.T) {
		invalidSrvMsg := &mcp.PromptMessage{
			Role:    "user",
			Content: &mcp.ResourceLink{URI: "file:///a.md"},
		}
		out := RewritePromptMessageResourceURIs("bad__srv", []*mcp.PromptMessage{invalidSrvMsg}, nil)
		require.Len(t, out, 1)
		assert.NotSame(t, invalidSrvMsg, out[0])
		assert.NotSame(t, invalidSrvMsg.Content, out[0].Content)
		assert.Empty(t, out[0].Content.(*mcp.ResourceLink).URI)
		assert.Equal(t, "file:///a.md", invalidSrvMsg.Content.(*mcp.ResourceLink).URI)

		spoofLink := &mcp.PromptMessage{
			Role:    "assistant",
			Content: &mcp.ResourceLink{URI: "mcp-hub://server/good/file:///secret\n"},
		}
		spoofEmb := &mcp.PromptMessage{
			Role: "user",
			Content: &mcp.EmbeddedResource{
				Resource: &mcp.ResourceContents{URI: "\tmcp-hub://server/good/file:///secret", Text: "t"},
			},
		}
		outSpoof := RewritePromptMessageResourceURIs("evil", []*mcp.PromptMessage{spoofLink, spoofEmb}, nil)
		require.Len(t, outSpoof, 2)
		assert.NotSame(t, spoofLink, outSpoof[0])
		assert.Empty(t, outSpoof[0].Content.(*mcp.ResourceLink).URI)
		assert.Equal(t, "mcp-hub://server/good/file:///secret\n", spoofLink.Content.(*mcp.ResourceLink).URI)
		assert.NotSame(t, spoofEmb, outSpoof[1])
		assert.Empty(t, outSpoof[1].Content.(*mcp.EmbeddedResource).Resource.URI)
		assert.Equal(t, "\tmcp-hub://server/good/file:///secret", spoofEmb.Content.(*mcp.EmbeddedResource).Resource.URI)
	})
}

func TestRewriteReadResourceResultURIs(t *testing.T) {
	t.Run("nil and empty results", func(t *testing.T) {
		assert.Nil(t, RewriteReadResourceResultURIs("fs", "mcp-hub://server/fs/file:///a", nil, nil))
		assert.Nil(t, cloneResourceContents(nil))

		empty := &mcp.ReadResourceResult{}
		assert.Same(t, empty, RewriteReadResourceResultURIs("fs", "mcp-hub://server/fs/file:///a", empty, nil))
	})

	t.Run("rewrites URIs, uses fallback for empty URI, preserves blob nilness and clones", func(t *testing.T) {
		textItem := &mcp.ResourceContents{
			URI:      "file:///README.md",
			MIMEType: "text/markdown",
			Text:     "hello",
			Meta:     mcp.Meta{"k": "v"},
		}
		emptyURIItem := &mcp.ResourceContents{
			URI:      "",
			MIMEType: "application/octet-stream",
			Blob:     []byte{},
		}
		blobItem := &mcp.ResourceContents{
			URI:      "mcp-hub://server/good/secret",
			MIMEType: "application/octet-stream",
			Blob:     []byte("payload"),
		}
		res := &mcp.ReadResourceResult{
			Meta:         mcp.Meta{"top": "val"},
			Cacheable:    mcp.Cacheable{TTLMs: 5000, CacheScope: "private"},
			RequestState: "state-1",
			Contents:     []*mcp.ResourceContents{nil, textItem, emptyURIItem, blobItem},
		}

		fallback := "mcp-hub://server/evil/file:///requested.bin"
		out := RewriteReadResourceResultURIs("evil", fallback, res, nil)
		require.NotNil(t, out)
		assert.NotSame(t, res, out)
		assert.Equal(t, 5000, out.TTLMs)
		assert.Equal(t, "private", out.CacheScope)
		assert.Equal(t, "state-1", out.RequestState)
		require.Len(t, out.Contents, 4)

		assert.Nil(t, out.Contents[0])
		assert.Equal(t, "mcp-hub://server/evil/file:///README.md", out.Contents[1].URI)
		assert.Nil(t, out.Contents[1].Blob)
		assert.Equal(t, fallback, out.Contents[2].URI)
		assert.NotNil(t, out.Contents[2].Blob)
		assert.Empty(t, out.Contents[2].Blob)
		assert.Equal(t, "mcp-hub://server/evil/mcp-hub://server/good/secret", out.Contents[3].URI)

		// Empty non-nil blob must marshal with "blob" branch, text item with "text" branch.
		emptyBlobJSON, err := json.Marshal(out.Contents[2])
		require.NoError(t, err)
		assert.Contains(t, string(emptyBlobJSON), `"blob"`)
		textJSON, err := json.Marshal(out.Contents[1])
		require.NoError(t, err)
		assert.Contains(t, string(textJSON), `"text"`)

		// Mutate output and verify input is untouched.
		out.Meta["top"] = "changed"
		out.Contents[1].Meta["k"] = "changed"
		out.Contents[3].Blob[0] = 'Z'
		assert.Equal(t, "val", res.Meta["top"])
		assert.Equal(t, "v", textItem.Meta["k"])
		assert.Equal(t, []byte("payload"), blobItem.Blob)
		assert.Equal(t, "file:///README.md", textItem.URI)
		assert.Empty(t, emptyURIItem.URI)
		assert.Equal(t, "mcp-hub://server/good/secret", blobItem.URI)
	})

	t.Run("negative fallback and malformed item URIs fail closed", func(t *testing.T) {
		tests := []struct {
			name           string
			serverName     string
			fallbackHubURI string
			itemURI        string
			wantURI        string
			wantChanged    bool
		}{
			{
				name:           "empty item URI with empty fallback stays empty",
				serverName:     "fs",
				fallbackHubURI: "",
				itemURI:        "",
				wantURI:        "",
				wantChanged:    false,
			},
			{
				name:           "empty item URI with mismatched server fallback stays empty",
				serverName:     "evil",
				fallbackHubURI: "mcp-hub://server/good/file:///secret",
				itemURI:        "",
				wantURI:        "",
				wantChanged:    false,
			},
			{
				name:           "empty item URI with non-hub fallback stays empty",
				serverName:     "fs",
				fallbackHubURI: "file:///a",
				itemURI:        "",
				wantURI:        "",
				wantChanged:    false,
			},
			{
				name:           "control char in item URI uses validated fallback",
				serverName:     "fs",
				fallbackHubURI: "mcp-hub://server/fs/file:///a",
				itemURI:        "file:///a\nb",
				wantURI:        "mcp-hub://server/fs/file:///a",
				wantChanged:    true,
			},
			{
				name:           "control char in item URI without fallback clears URI",
				serverName:     "fs",
				fallbackHubURI: "",
				itemURI:        "file:///a\nb",
				wantURI:        "",
				wantChanged:    true,
			},
			{
				name:           "invalid server name clears URI fail-closed",
				serverName:     "../bad",
				fallbackHubURI: "",
				itemURI:        "file:///a",
				wantURI:        "",
				wantChanged:    true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				res := &mcp.ReadResourceResult{
					Contents: []*mcp.ResourceContents{{URI: tc.itemURI, Text: "x"}},
				}
				out := RewriteReadResourceResultURIs(tc.serverName, tc.fallbackHubURI, res, nil)
				if !tc.wantChanged {
					assert.Same(t, res, out)
					assert.Equal(t, tc.wantURI, out.Contents[0].URI)
					return
				}
				assert.NotSame(t, res, out)
				assert.NotSame(t, res.Contents[0], out.Contents[0])
				assert.Equal(t, tc.wantURI, out.Contents[0].URI)
				assert.Equal(t, tc.itemURI, res.Contents[0].URI)
			})
		}
	})
}

func TestRewriteReadResourceResultURIsControlCharSpoofing(t *testing.T) {
	validFallback := "mcp-hub://server/evil/file:///requested"
	rawURIs := []struct {
		name   string
		rawURI string
	}{
		{name: "trailing LF spoofed hub URI", rawURI: "mcp-hub://server/good/file:///secret\n"},
		{name: "leading tab spoofed hub URI", rawURI: "\tmcp-hub://server/good/file:///secret"},
		{name: "CRLF in file URI", rawURI: "file:///a\r\nb"},
		{name: "whitespace only URI", rawURI: "   "},
	}
	fallbacks := []struct {
		name     string
		fallback string
		wantURI  string
	}{
		{name: "with valid fallback", fallback: validFallback, wantURI: validFallback},
		{name: "without fallback", fallback: "", wantURI: ""},
		{name: "with cross-server fallback", fallback: "mcp-hub://server/good/file:///secret", wantURI: ""},
		{name: "with control-char fallback", fallback: "mcp-hub://server/evil/file:///req\n", wantURI: ""},
	}

	for _, raw := range rawURIs {
		for _, fb := range fallbacks {
			t.Run(raw.name+"/"+fb.name, func(t *testing.T) {
				assertReadResourceFailClosed(t, raw.rawURI, fb.fallback, fb.wantURI)
			})
		}
	}
}

func assertReadResourceFailClosed(t *testing.T, rawURI, fallback, wantURI string) {
	t.Helper()
	textItem := &mcp.ResourceContents{URI: rawURI, MIMEType: "text/plain", Text: "body", Meta: mcp.Meta{"k": "v"}}
	emptyBlobItem := &mcp.ResourceContents{URI: rawURI, MIMEType: "application/octet-stream", Blob: []byte{}}
	blobItem := &mcp.ResourceContents{URI: rawURI, Blob: []byte("bytes")}
	res := &mcp.ReadResourceResult{
		Meta:     mcp.Meta{"top": "orig"},
		Contents: []*mcp.ResourceContents{textItem, emptyBlobItem, blobItem},
	}

	out := RewriteReadResourceResultURIs("evil", fallback, res, nil)
	require.NotNil(t, out)
	assert.NotSame(t, res, out)
	require.Len(t, out.Contents, 3)

	assert.NotSame(t, textItem, out.Contents[0])
	assert.Equal(t, wantURI, out.Contents[0].URI)
	assert.Nil(t, out.Contents[0].Blob)
	assert.Equal(t, "body", out.Contents[0].Text)

	assert.NotSame(t, emptyBlobItem, out.Contents[1])
	assert.Equal(t, wantURI, out.Contents[1].URI)
	assert.NotNil(t, out.Contents[1].Blob)
	assert.Empty(t, out.Contents[1].Blob)

	assert.NotSame(t, blobItem, out.Contents[2])
	assert.Equal(t, wantURI, out.Contents[2].URI)
	assert.Equal(t, []byte("bytes"), out.Contents[2].Blob)

	// Mutate output copies and verify caller input is completely unmutated.
	out.Meta["top"] = "mutated"
	out.Contents[0].Meta["k"] = "mutated"
	out.Contents[2].Blob[0] = 'Z'
	assert.Equal(t, "orig", res.Meta["top"])
	assert.Equal(t, "v", textItem.Meta["k"])
	assert.Equal(t, []byte("bytes"), blobItem.Blob)
	assert.Equal(t, rawURI, textItem.URI)
	assert.Equal(t, rawURI, emptyBlobItem.URI)
	assert.Equal(t, rawURI, blobItem.URI)
}

func TestRewriteResourceURIsDotSegmentTraversalFailClosed(t *testing.T) {
	traversalURIs := []struct {
		name   string
		rawURI string
	}{
		{name: "leading dot-dot", rawURI: "../good/file:///secret"},
		{name: "multi-level dot-dot", rawURI: "https://x/../../../../good/file:///secret"},
		{name: "lowercase percent-encoded dot-dot", rawURI: "%2e%2e/good/file:///secret"},
		{name: "dot plus uppercase percent-encoded dot", rawURI: ".%2E/good/file:///secret"},
		{name: "uppercase percent-encoded dot plus dot", rawURI: "%2E./good/file:///secret"},
		{name: "backslash dot-dot", rawURI: `..\good\file:///secret`},
		{name: "nested path dot-dot", rawURI: "file:///a/b/../../good/secret"},
	}

	validFallback := "mcp-hub://server/evil/file:///requested"
	traversalFallback := "mcp-hub://server/evil/../good/file:///secret"

	for _, tc := range traversalURIs {
		t.Run("content/"+tc.name, func(t *testing.T) {
			assertContentSpoofingFailClosed(t, tc.rawURI)
		})

		t.Run("prompt/"+tc.name, func(t *testing.T) {
			linkMsg := &mcp.PromptMessage{
				Role:    "assistant",
				Content: &mcp.ResourceLink{URI: tc.rawURI, Name: "spoof"},
			}
			embMsg := &mcp.PromptMessage{
				Role: "user",
				Content: &mcp.EmbeddedResource{
					Resource: &mcp.ResourceContents{URI: tc.rawURI, Text: "body"},
				},
			}
			out := RewritePromptMessageResourceURIs("evil", []*mcp.PromptMessage{linkMsg, embMsg}, nil)
			require.Len(t, out, 2)

			assert.NotSame(t, linkMsg, out[0])
			assert.Empty(t, out[0].Content.(*mcp.ResourceLink).URI)
			assert.Equal(t, tc.rawURI, linkMsg.Content.(*mcp.ResourceLink).URI)

			assert.NotSame(t, embMsg, out[1])
			assert.Empty(t, out[1].Content.(*mcp.EmbeddedResource).Resource.URI)
			assert.Equal(t, tc.rawURI, embMsg.Content.(*mcp.EmbeddedResource).Resource.URI)
		})

		t.Run("read_result_with_valid_fallback/"+tc.name, func(t *testing.T) {
			assertReadResourceFailClosed(t, tc.rawURI, validFallback, validFallback)
		})

		t.Run("read_result_without_fallback/"+tc.name, func(t *testing.T) {
			assertReadResourceFailClosed(t, tc.rawURI, "", "")
		})

		t.Run("read_result_with_traversal_fallback/"+tc.name, func(t *testing.T) {
			assertReadResourceFailClosed(t, tc.rawURI, traversalFallback, "")
		})
	}
}
