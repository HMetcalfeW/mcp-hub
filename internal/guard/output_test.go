package guard

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

func TestGuardResultMetaAndMultimodal(t *testing.T) {
	t.Parallel()

	t.Run("nil result returns nil", func(t *testing.T) {
		t.Parallel()
		got, id := GuardResult(nil, OutputOptions{Mode: "meta"})
		assert.Nil(t, got)
		assert.Empty(t, id)
	})

	t.Run("small meta result returned untouched without caching", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		orig := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: `{"ok":true}`}},
			StructuredContent: map[string]any{"ok": true},
		}
		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__small",
			MaxOutputBytes: 1024,
			Cache:          cache,
		})
		require.NotNil(t, got)
		assert.Empty(t, id)
		assert.Equal(t, 0, cache.Len())
		assert.Equal(t, orig.StructuredContent, got.StructuredContent)
		require.Len(t, got.Content, 1)
		assert.Equal(t, `{"ok":true}`, got.Content[0].(*mcp.TextContent).Text)
	})

	t.Run("meta JSON overflow caches payload, clears StructuredContent, emits ShapeSkeleton and result_id", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		items := make([]map[string]any, 40)
		for i := range items {
			items[i] = map[string]any{"id": i, "body": strings.Repeat("a", 80)}
		}
		payloadBytes, err := json.Marshal(map[string]any{"items": items, "total": 40})
		require.NoError(t, err)

		orig := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(payloadBytes)}},
			StructuredContent: map[string]any{"items": items, "total": 40},
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "gh__list_issues",
			MaxOutputBytes: 1024,
			Cache:          cache,
		})
		require.NotNil(t, got)
		require.NotEmpty(t, id)
		assert.False(t, got.IsError)
		assert.Nil(t, got.StructuredContent)
		assert.NotNil(t, orig.StructuredContent, "must not mutate caller result")

		require.Len(t, got.Content, 1)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 1024)
		assert.True(t, utf8.ValidString(txt))
		assert.Contains(t, txt, "Shape:")
		assert.Contains(t, txt, id)
		assert.Contains(t, txt, "select=")

		// Follow-up gojq slice retrieves full cached JSON without touching upstream.
		sliced, err := cache.Slice(context.Background(), id, `.items | length`, 0, 256)
		require.NoError(t, err)
		assert.Equal(t, "40", sliced.Content)
	})

	t.Run("meta plain text overflow caches non-JSON without ShapeSkeleton", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		bigText := strings.Repeat("log line with utf8 日本語\n", 100)
		orig := &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: bigText}},
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__logs",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotNil(t, got)
		require.NotEmpty(t, id)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 512)
		assert.True(t, utf8.ValidString(txt))
		assert.NotContains(t, txt, "Shape:")
		assert.Contains(t, txt, id)

		_, err := cache.Slice(context.Background(), id, `.`, 0, 256)
		assert.ErrorIs(t, err, resultcache.ErrNotJSON)
	})

	t.Run("meta StructuredContent-only overflow prepends guarded TextContent", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		orig := &mcp.CallToolResult{
			StructuredContent: map[string]any{"data": strings.Repeat("z", 1000)},
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__struct",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotNil(t, got)
		require.NotEmpty(t, id)
		assert.Nil(t, got.StructuredContent)
		require.Len(t, got.Content, 1)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 512)
		assert.Contains(t, txt, "Shape:")
		assert.Contains(t, txt, id)
	})

	t.Run("meta oversized non-JSON text paired with small StructuredContent caches full text", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		bigText := strings.Repeat("build output line\n", 100)
		smallStruct := map[string]any{"ok": true}
		orig := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: bigText}},
			StructuredContent: smallStruct,
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__build",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotNil(t, got)
		require.NotEmpty(t, id)
		assert.Equal(t, smallStruct, got.StructuredContent)
		require.Len(t, got.Content, 1)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 512)
		assert.Contains(t, txt, strconv.Itoa(len(bigText))+" bytes")
		assert.NotContains(t, txt, "Shape:")
		assert.Contains(t, txt, id)

		entry, ok := cache.Get(id)
		require.True(t, ok)
		assert.Equal(t, bigText, entry.RawText)
		assert.False(t, entry.IsJSON)

		sliced, err := cache.Slice(context.Background(), id, "", 0, len(bigText))
		require.NoError(t, err)
		assert.Equal(t, bigText, sliced.Content)

		_, err = cache.Slice(context.Background(), id, ".", 0, 256)
		assert.ErrorIs(t, err, resultcache.ErrNotJSON)
	})

	t.Run("meta oversized JSON text paired with small StructuredContent caches JSON text", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		items := make([]map[string]any, 30)
		for i := range items {
			items[i] = map[string]any{"id": i, "label": strings.Repeat("v", 40)}
		}
		bigJSONBytes, err := json.Marshal(map[string]any{"items": items, "count": 30})
		require.NoError(t, err)
		bigJSON := string(bigJSONBytes)
		smallStruct := map[string]any{"ok": true}

		orig := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: bigJSON}},
			StructuredContent: smallStruct,
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__items",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotNil(t, got)
		require.NotEmpty(t, id)
		assert.Equal(t, smallStruct, got.StructuredContent)
		require.Len(t, got.Content, 1)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 512)
		assert.Contains(t, txt, strconv.Itoa(len(bigJSON))+" bytes")
		assert.Contains(t, txt, "Shape:")
		assert.Contains(t, txt, "items")
		assert.Contains(t, txt, id)

		sliced, err := cache.Slice(context.Background(), id, ".count", 0, 64)
		require.NoError(t, err)
		assert.Equal(t, "30", sliced.Content)
	})

	t.Run("meta both oversized text and StructuredContent clears StructuredContent and caches larger payload", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})

		// Case 1: oversized non-JSON text is larger than oversized StructuredContent.
		bigLog := strings.Repeat("trace line\n", 200) // 2200 bytes
		orig1 := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: bigLog}},
			StructuredContent: map[string]any{"summary": strings.Repeat("s", 700)},
		}
		got1, id1 := GuardResult(orig1, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__both_text_larger",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotEmpty(t, id1)
		assert.Nil(t, got1.StructuredContent)
		assert.Contains(t, got1.Content[0].(*mcp.TextContent).Text, strconv.Itoa(len(bigLog))+" bytes")
		entry1, ok := cache.Get(id1)
		require.True(t, ok)
		assert.Equal(t, bigLog, entry1.RawText)
		assert.False(t, entry1.IsJSON)

		// Case 2: oversized StructuredContent is larger than oversized text.
		orig2 := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: strings.Repeat("short ", 100)}}, // 600 bytes
			StructuredContent: map[string]any{"records": strings.Repeat("r", 1500)},
		}
		got2, id2 := GuardResult(orig2, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__both_struct_larger",
			MaxOutputBytes: 512,
			Cache:          cache,
		})
		require.NotEmpty(t, id2)
		assert.Nil(t, got2.StructuredContent)
		assert.Contains(t, got2.Content[0].(*mcp.TextContent).Text, "Shape:")
		entry2, ok := cache.Get(id2)
		require.True(t, ok)
		assert.True(t, entry2.IsJSON)
		assert.Contains(t, entry2.RawText, `"records"`)
	})

	t.Run("meta overflow without cache or tiny budget fits strictly within MaxOutputBytes", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		bigJSON := `{"msg":"` + strings.Repeat("x", 1000) + `"}`

		// Cache == nil
		gotNoCache, id := GuardResult(&mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: bigJSON}},
		}, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__nocache",
			MaxOutputBytes: 300,
		})
		assert.Empty(t, id)
		txt := gotNoCache.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 300)
		assert.Contains(t, txt, "not cached")

		// Tiny budget where full hint does not fit, compact hint fits.
		gotCompact, idCompact := GuardResult(&mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: bigJSON}},
		}, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__tiny",
			MaxOutputBytes: 60,
			Cache:          cache,
		})
		require.NotEmpty(t, idCompact)
		txtCompact := gotCompact.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txtCompact), 60)
		assert.Contains(t, txtCompact, idCompact)

		// Ultra-tiny budget even smaller than compact hint.
		gotUltra, _ := GuardResult(&mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: bigJSON}},
		}, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__ultra",
			MaxOutputBytes: 15,
			Cache:          cache,
		})
		assert.LessOrEqual(t, len(gotUltra.Content[0].(*mcp.TextContent).Text), 15)
	})

	t.Run("multimodal content blocks preserved untouched in meta overflow", func(t *testing.T) {
		t.Parallel()
		cache := resultcache.NewResultCache(resultcache.ResultCacheOptions{})
		img := &mcp.ImageContent{Data: []byte("png-bytes"), MIMEType: "image/png"}
		aud := &mcp.AudioContent{Data: []byte("wav-bytes"), MIMEType: "audio/wav"}
		link := &mcp.ResourceLink{URI: "file:///tmp/a.txt", Name: "a.txt"}
		emb := &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///tmp/b.txt", Text: "hello"}}

		orig := &mcp.CallToolResult{
			Content: []mcp.Content{
				img,
				&mcp.TextContent{Text: strings.Repeat("alpha ", 100)},
				aud,
				&mcp.TextContent{Text: strings.Repeat("beta ", 100)},
				link,
				emb,
			},
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:           "meta",
			ToolID:         "srv__multi",
			MaxOutputBytes: 400,
			Cache:          cache,
		})
		require.NotEmpty(t, id)
		// 2 text blocks collapsed into 1 guarded block at first text position + 4 untouched multimodal blocks = 5.
		require.Len(t, got.Content, 5)
		assert.Same(t, img, got.Content[0])
		txt, ok := got.Content[1].(*mcp.TextContent)
		require.True(t, ok)
		assert.LessOrEqual(t, len(txt.Text), 400)
		assert.Same(t, aud, got.Content[2])
		assert.Same(t, link, got.Content[3])
		assert.Same(t, emb, got.Content[4])
	})
}

func TestGuardResultErrorsAndPassthrough(t *testing.T) {
	t.Parallel()

	t.Run("IsError head+tail truncation preserves UTF-8 and multimodal blocks", func(t *testing.T) {
		t.Parallel()
		img := &mcp.ImageContent{Data: []byte("err-img"), MIMEType: "image/png"}
		errText := "HEAD-START-" + strings.Repeat("🔥", 200) + "-TAIL-END"
		orig := &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{
				&mcp.TextContent{Text: errText},
				img,
			},
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:          "meta",
			MaxErrorBytes: 200,
		})
		assert.Empty(t, id)
		assert.True(t, got.IsError)
		require.Len(t, got.Content, 2)
		txt := got.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 200)
		assert.True(t, utf8.ValidString(txt))
		assert.True(t, strings.HasPrefix(txt, "HEAD-START-"))
		assert.True(t, strings.HasSuffix(txt, "-TAIL-END"))
		assert.Contains(t, txt, "... [truncated ")
		assert.Same(t, img, got.Content[1])
	})

	t.Run("IsError small text untouched and tiny maxErrorBytes falls back safely", func(t *testing.T) {
		t.Parallel()
		small := &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: "boom"}},
		}
		gotSmall, _ := GuardResult(small, OutputOptions{Mode: "meta", MaxErrorBytes: 100})
		assert.Equal(t, "boom", gotSmall.Content[0].(*mcp.TextContent).Text)

		big := &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("é", 50)}},
		}
		gotTiny, _ := GuardResult(big, OutputOptions{Mode: "meta", MaxErrorBytes: 10})
		txt := gotTiny.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 10)
		assert.True(t, utf8.ValidString(txt))
	})

	t.Run("passthrough with HasOutputSchema never mutates StructuredContent", func(t *testing.T) {
		t.Parallel()
		structured := map[string]any{"records": strings.Repeat("x", 1000)}
		orig := &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: `{"records":"` + strings.Repeat("x", 1000) + `"}`}},
			StructuredContent: structured,
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:            "passthrough",
			MaxOutputBytes:  100,
			HasOutputSchema: true,
		})
		assert.Empty(t, id)
		assert.Equal(t, structured, got.StructuredContent)
		assert.Equal(t, orig.Content[0].(*mcp.TextContent).Text, got.Content[0].(*mcp.TextContent).Text)
	})

	t.Run("passthrough IsError with HasOutputSchema caps error text while keeping StructuredContent", func(t *testing.T) {
		t.Parallel()
		structured := map[string]any{"code": "E_FAIL"}
		orig := &mcp.CallToolResult{
			IsError:           true,
			Content:           []mcp.Content{&mcp.TextContent{Text: strings.Repeat("err ", 200)}},
			StructuredContent: structured,
		}

		got, id := GuardResult(orig, OutputOptions{
			Mode:            "passthrough",
			MaxErrorBytes:   120,
			HasOutputSchema: true,
		})
		assert.Empty(t, id)
		assert.True(t, got.IsError)
		assert.Equal(t, structured, got.StructuredContent)
		assert.LessOrEqual(t, len(got.Content[0].(*mcp.TextContent).Text), 120)
	})

	t.Run("passthrough without outputSchema caps large text and preserves small text", func(t *testing.T) {
		t.Parallel()
		small := &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "ok"}},
		}
		gotSmall, _ := GuardResult(small, OutputOptions{Mode: "passthrough", MaxOutputBytes: 100})
		assert.Equal(t, "ok", gotSmall.Content[0].(*mcp.TextContent).Text)

		img := &mcp.ImageContent{Data: []byte("img"), MIMEType: "image/png"}
		large := &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.TextContent{Text: "START-" + strings.Repeat("m", 500) + "-END"},
				img,
			},
		}
		gotLarge, id := GuardResult(large, OutputOptions{Mode: "passthrough", MaxOutputBytes: 150})
		assert.Empty(t, id)
		require.Len(t, gotLarge.Content, 2)
		txt := gotLarge.Content[0].(*mcp.TextContent).Text
		assert.LessOrEqual(t, len(txt), 150)
		assert.True(t, strings.HasPrefix(txt, "START-"))
		assert.True(t, strings.HasSuffix(txt, "-END"))
		assert.Same(t, img, gotLarge.Content[1])
	})
}

func TestShapeSkeleton(t *testing.T) {
	t.Parallel()

	t.Run("deterministic sorted keys and scalar/container representations", func(t *testing.T) {
		t.Parallel()
		in1 := []byte(`{"z":1.5,"a":null,"b":true,"c":42,"s":"short","big":"` + strings.Repeat("x", 100) + `","emptyArr":[],"one":[1],"many":[{"k":"v"},{"k":"v2"}],"emptyObj":{}}`)
		in2 := []byte(`{"emptyObj":{},"many":[{"k":"v"},{"k":"v2"}],"one":[1],"emptyArr":[],"big":"` + strings.Repeat("x", 100) + `","s":"short","c":42,"b":true,"a":null,"z":1.5}`)

		s1, ok1 := ShapeSkeleton(in1)
		s2, ok2 := ShapeSkeleton(in2)
		require.True(t, ok1)
		require.True(t, ok2)
		assert.Equal(t, s1, s2)
		assert.Equal(t, `{a: null, b: bool, big: string(100 bytes), c: int, emptyArr: [], emptyObj: {}, many: [2 items: {k: string}], one: [1 item: int], s: string, z: number}`, s1)
	})

	t.Run("enforces max depth 4, max 24 keys, and max 2 KiB", func(t *testing.T) {
		t.Parallel()
		// Depth > 4 for objects and arrays.
		deepObj := []byte(`{"l1":{"l2":{"l3":{"l4":{"l5":1,"l6":2}}}}}`)
		gotDeep, ok := ShapeSkeleton(deepObj)
		require.True(t, ok)
		assert.Contains(t, gotDeep, `{... 2 keys}`)

		deepArr := []byte(`[[[[[1,2,3]]]]]`)
		gotArr, ok := ShapeSkeleton(deepArr)
		require.True(t, ok)
		assert.Contains(t, gotArr, `[... 3 items]`)

		// > 24 keys.
		manyKeys := make(map[string]any, 30)
		for i := range 30 {
			manyKeys["k"+strconv.Itoa(i)] = i
		}
		manyBytes, err := json.Marshal(manyKeys)
		require.NoError(t, err)
		gotKeys, ok := ShapeSkeleton(manyBytes)
		require.True(t, ok)
		assert.Contains(t, gotKeys, "+6 more keys")

		// > 2 KiB cap.
		huge := make(map[string]any, 24)
		for i := range 24 {
			inner := make(map[string]any, 24)
			for j := range 24 {
				inner["long_property_name_"+strconv.Itoa(j)] = "v"
			}
			huge["section_"+strconv.Itoa(i)] = inner
		}
		hugeBytes, err := json.Marshal(huge)
		require.NoError(t, err)
		gotHuge, ok := ShapeSkeleton(hugeBytes)
		require.True(t, ok)
		assert.LessOrEqual(t, len(gotHuge), 2048)
		assert.True(t, utf8.ValidString(gotHuge))
	})

	t.Run("rejects empty, invalid, and trailing JSON", func(t *testing.T) {
		t.Parallel()
		for _, bad := range [][]byte{nil, []byte("   "), []byte("{bad"), []byte(`{"a":1} extra`)} {
			s, ok := ShapeSkeleton(bad)
			assert.False(t, ok)
			assert.Empty(t, s)
		}
	})
}
