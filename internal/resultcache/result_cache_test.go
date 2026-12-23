package resultcache

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResultCachePutGetEvictAndTTL(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	t.Run("defaults and basic Put/Get/Len/TotalBytes", func(t *testing.T) {
		t.Parallel()
		cache := NewResultCache(ResultCacheOptions{})
		id, ok := cache.Put("srv__list", `{"ok":true}`, true)
		require.True(t, ok)
		assert.True(t, strings.HasPrefix(id, "res_"))
		assert.Equal(t, 1, cache.Len())
		assert.Equal(t, int64(len(`{"ok":true}`)), cache.TotalBytes())

		got, ok := cache.Get(id)
		require.True(t, ok)
		assert.Equal(t, id, got.ID)
		assert.Equal(t, "srv__list", got.ToolID)
		assert.Equal(t, `{"ok":true}`, got.RawText)
		assert.True(t, got.IsJSON)
		assert.Equal(t, len(`{"ok":true}`), got.ByteLen)

		// Mutating returned copy does not mutate cached entry.
		got.RawText = "mutated"
		again, ok := cache.Get(id)
		require.True(t, ok)
		assert.Equal(t, `{"ok":true}`, again.RawText)
	})

	t.Run("LRU eviction on MaxEntries respects Get promotion", func(t *testing.T) {
		t.Parallel()
		now := baseTime
		cache := NewResultCache(ResultCacheOptions{
			MaxEntries: 2,
			MaxBytes:   1024,
			Now:        func() time.Time { return now },
		})

		id1, ok := cache.Put("s__1", "aaaa", false)
		require.True(t, ok)
		id2, ok := cache.Put("s__2", "bbbb", false)
		require.True(t, ok)

		// Promote id1 so id2 becomes LRU.
		_, ok = cache.Get(id1)
		require.True(t, ok)

		id3, ok := cache.Put("s__3", "cccc", false)
		require.True(t, ok)

		assert.Equal(t, 2, cache.Len())
		_, ok1 := cache.Get(id1)
		_, ok2 := cache.Get(id2)
		_, ok3 := cache.Get(id3)
		assert.True(t, ok1)
		assert.False(t, ok2)
		assert.True(t, ok3)
	})

	t.Run("LRU eviction on MaxBytes and oversized payload rejection", func(t *testing.T) {
		t.Parallel()
		cache := NewResultCache(ResultCacheOptions{
			MaxEntries: 10,
			MaxBytes:   10,
		})

		id1, ok := cache.Put("s__1", "12345", false)
		require.True(t, ok)
		id2, ok := cache.Put("s__2", "67890", false)
		require.True(t, ok)
		assert.Equal(t, int64(10), cache.TotalBytes())

		// Oversized single payload (> MaxBytes) returns false and preserves existing entries.
		idBig, ok := cache.Put("s__big", "0123456789A", false)
		assert.False(t, ok)
		assert.Empty(t, idBig)
		assert.Equal(t, 2, cache.Len())
		assert.Equal(t, int64(10), cache.TotalBytes())

		// Inserting 6 bytes evicts id1 (5 bytes) so total becomes 5+6=11 -> must evict both id1 and id2.
		id3, ok := cache.Put("s__3", "abcdef", false)
		require.True(t, ok)
		assert.Equal(t, 1, cache.Len())
		assert.Equal(t, int64(6), cache.TotalBytes())
		_, ok1 := cache.Get(id1)
		_, ok2 := cache.Get(id2)
		_, ok3 := cache.Get(id3)
		assert.False(t, ok1)
		assert.False(t, ok2)
		assert.True(t, ok3)
	})

	t.Run("TTL expiration and SetTTL", func(t *testing.T) {
		t.Parallel()
		now := baseTime
		cache := NewResultCache(ResultCacheOptions{
			TTL: 5 * time.Minute,
			Now: func() time.Time { return now },
		})

		id1, ok := cache.Put("s__1", "hello", false)
		require.True(t, ok)

		// Advance to exact expiry boundary.
		now = baseTime.Add(5 * time.Minute)
		_, ok = cache.Get(id1)
		assert.False(t, ok)
		assert.Equal(t, 0, cache.Len())
		assert.Equal(t, int64(0), cache.TotalBytes())

		// Update TTL to 1 minute for new entries.
		cache.SetTTL(1 * time.Minute)
		id2, ok := cache.Put("s__2", "world", false)
		require.True(t, ok)

		now = now.Add(30 * time.Second)
		_, ok = cache.Get(id2)
		assert.True(t, ok)

		now = now.Add(30 * time.Second)
		assert.Equal(t, 0, cache.Len())
		assert.Equal(t, int64(0), cache.TotalBytes())

		// Zero TTL resets safely to DefaultCacheTTL.
		cache.SetTTL(0)
		id3, ok := cache.Put("s__3", "reset", false)
		require.True(t, ok)
		entry, ok := cache.Get(id3)
		require.True(t, ok)
		assert.Equal(t, now.Add(DefaultCacheTTL), entry.ExpiresAt)
	})
}

func TestResultCacheSliceRawUTF8(t *testing.T) {
	t.Parallel()

	cache := NewResultCache(ResultCacheOptions{})
	payload := "alpha-😀-日本語-é-omega"
	id, ok := cache.Put("srv__text", payload, false)
	require.True(t, ok)

	t.Run("multi-page UTF-8 slicing reconstructs exact payload", func(t *testing.T) {
		t.Parallel()
		var rebuilt strings.Builder
		offset := 0
		pages := 0
		for {
			res, err := cache.Slice(context.Background(), id, "", offset, 5)
			require.NoError(t, err)
			assert.Equal(t, id, res.ResultID)
			assert.Equal(t, "srv__text", res.ToolID)
			assert.Equal(t, len(payload), res.TotalBytes)
			assert.Equal(t, len(res.Content), res.Returned)
			assert.True(t, utf8.ValidString(res.Content), "page %d produced invalid UTF-8", pages)
			rebuilt.WriteString(res.Content)
			pages++
			if !res.Truncated {
				assert.Equal(t, 0, res.NextOffset)
				break
			}
			assert.Greater(t, res.NextOffset, offset)
			offset = res.NextOffset
			require.Less(t, pages, 50, "pagination failed to terminate")
		}
		assert.Equal(t, payload, rebuilt.String())
		assert.Greater(t, pages, 1)
	})

	t.Run("mid-rune offset snaps safely and tiny maxBytes makes forward progress", func(t *testing.T) {
		t.Parallel()
		emojiPayload := "😀x"
		eid, ok := cache.Put("srv__emoji", emojiPayload, false)
		require.True(t, ok)

		// maxBytes=1 on 4-byte emoji still emits full emoji and advances offset to 4.
		p1, err := cache.Slice(context.Background(), eid, "", 0, 1)
		require.NoError(t, err)
		assert.Equal(t, "😀", p1.Content)
		assert.Equal(t, 4, p1.Returned)
		assert.True(t, p1.Truncated)
		assert.Equal(t, 4, p1.NextOffset)

		// Mid-rune offset=1 snaps to byte 4 ('x') without emitting broken UTF-8.
		pMid, err := cache.Slice(context.Background(), eid, "", 1, 10)
		require.NoError(t, err)
		assert.True(t, utf8.ValidString(pMid.Content))
		assert.Equal(t, "x", pMid.Content)
		assert.Equal(t, 4, pMid.Offset)
		assert.False(t, pMid.Truncated)

		// Exact EOF offset returns empty slice cleanly.
		pEOF, err := cache.Slice(context.Background(), eid, "", len(emojiPayload), 10)
		require.NoError(t, err)
		assert.Empty(t, pEOF.Content)
		assert.Equal(t, 0, pEOF.Returned)
		assert.False(t, pEOF.Truncated)

		// maxBytes=0 uses DefaultMaxOutputBytes.
		pDef, err := cache.Slice(context.Background(), eid, "", 0, 0)
		require.NoError(t, err)
		assert.Equal(t, emojiPayload, pDef.Content)
		assert.False(t, pDef.Truncated)
	})
}

func TestResultCacheSliceGoJQ(t *testing.T) {
	t.Parallel()

	cache := NewResultCache(ResultCacheOptions{})
	doc := `{"items":[{"id":9007199254740993,"name":"first"},{"id":9007199254740994,"name":"second"}],"meta":{"ok":true}}`
	id, ok := cache.Put("srv__query", doc, true)
	require.True(t, ok)

	nullID, ok := cache.Put("srv__null", `null`, true)
	require.True(t, ok)

	tests := []struct {
		name       string
		resultID   string
		selectExpr string
		offset     int
		maxBytes   int
		want       string
	}{
		{
			name:       "single object field preserves 64-bit integer precision",
			resultID:   id,
			selectExpr: `.items[0]`,
			want:       `{"id":9007199254740993,"name":"first"}`,
		},
		{
			name:       "length aggregation",
			resultID:   id,
			selectExpr: `.items | length`,
			want:       `2`,
		},
		{
			name:       "multi-output becomes JSON array with exact int64",
			resultID:   id,
			selectExpr: `.items[].id`,
			want:       `[9007199254740993,9007199254740994]`,
		},
		{
			name:       "empty result produces empty content",
			resultID:   id,
			selectExpr: `empty`,
			want:       ``,
		},
		{
			name:       "null JSON input normalized cleanly",
			resultID:   nullID,
			selectExpr: `. == null`,
			want:       `true`,
		},
		{
			name:       "halt stops iteration cleanly without error",
			resultID:   id,
			selectExpr: `1, halt, 2`,
			want:       `1`,
		},
		{
			name:       "select combined with offset and maxBytes pagination",
			resultID:   id,
			selectExpr: `.items[0].name`,
			offset:     1,
			maxBytes:   3,
			want:       `fir`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res, err := cache.Slice(context.Background(), tc.resultID, tc.selectExpr, tc.offset, tc.maxBytes)
			require.NoError(t, err)
			assert.Equal(t, tc.want, res.Content)
		})
	}
}

func TestResultCacheSliceEnvBlocked(t *testing.T) {
	t.Setenv("MCP_HUB_GUARD_TEST_SECRET", "top-secret-value")

	cache := NewResultCache(ResultCacheOptions{})
	id, ok := cache.Put("srv__env", `{"a":1}`, true)
	require.True(t, ok)

	res, err := cache.Slice(context.Background(), id, `env`, 0, 1024)
	require.NoError(t, err)
	assert.Equal(t, `{}`, res.Content)
	assert.NotContains(t, res.Content, "top-secret-value")
}

func TestResultCacheSliceNegativeCases(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	cache := NewResultCache(ResultCacheOptions{
		TTL:       time.Minute,
		JQTimeout: 120 * time.Millisecond,
		Now:       func() time.Time { return now },
	})

	textID, ok := cache.Put("srv__plain", "not json at all", false)
	require.True(t, ok)
	badJSONID, ok := cache.Put("srv__badjson", "{broken", true)
	require.True(t, ok)
	trailingID, ok := cache.Put("srv__trailing", `{"a":1} trailing`, true)
	require.True(t, ok)
	numID, ok := cache.Put("srv__num", `0`, true)
	require.True(t, ok)

	tests := []struct {
		name       string
		id         string
		selectExpr string
		offset     int
		maxBytes   int
		wantErr    error
	}{
		{name: "unknown result_id", id: "res_missing", wantErr: ErrResultNotFound},
		{name: "negative offset", id: numID, offset: -1, wantErr: ErrInvalidSlice},
		{name: "negative max_bytes", id: numID, maxBytes: -5, wantErr: ErrInvalidSlice},
		{name: "offset exceeds payload length", id: textID, offset: 999, wantErr: ErrInvalidSlice},
		{name: "select on non-JSON payload", id: textID, selectExpr: `.`, wantErr: ErrNotJSON},
		{name: "select on corrupt JSON payload", id: badJSONID, selectExpr: `.`, wantErr: ErrNotJSON},
		{name: "select on trailing-data JSON payload", id: trailingID, selectExpr: `.`, wantErr: ErrNotJSON},
		{name: "invalid jq syntax", id: numID, selectExpr: `.items[[`, wantErr: ErrInvalidSlice},
		{name: "jq compile error (undefined func)", id: numID, selectExpr: `no_such_func`, wantErr: ErrInvalidSlice},
		{name: "jq runtime error", id: numID, selectExpr: `error("boom")`, wantErr: ErrInvalidSlice},
		{name: "halt_error returns error", id: numID, selectExpr: `halt_error(1)`, wantErr: ErrInvalidSlice},
		{name: "non-yielding runaway loop hits timeout", id: numID, selectExpr: `until(false; .+1)`, wantErr: ErrSelectTimeout},
		{name: "while piped to empty hits timeout", id: numID, selectExpr: `while(true; .+1) | empty`, wantErr: ErrSelectTimeout},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := cache.Slice(context.Background(), tc.id, tc.selectExpr, tc.offset, tc.maxBytes)
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}

	t.Run("output ceilings stop range and byte explosion without timeout race", func(t *testing.T) {
		t.Parallel()
		// Generous timeout ensures the item and byte ceilings trigger deterministically even under -race.
		capCache := NewResultCache(ResultCacheOptions{
			JQTimeout: 5 * time.Second,
		})
		id, ok := capCache.Put("srv__cap", `0`, true)
		require.True(t, ok)

		_, err := capCache.Slice(context.Background(), id, `range(10000000)`, 0, 1024)
		require.ErrorIs(t, err, ErrInvalidSlice)

		_, err = capCache.Slice(context.Background(), id, `("x" * 100000) | repeat(.)`, 0, 1024)
		require.ErrorIs(t, err, ErrInvalidSlice)
	})

	t.Run("parent context canceled", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := cache.Slice(ctx, numID, `until(false; .+1)`, 0, 1024)
		require.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("default 500ms timeout enforces ceiling", func(t *testing.T) {
		t.Parallel()
		defCache := NewResultCache(ResultCacheOptions{})
		id, ok := defCache.Put("srv__loop", `0`, true)
		require.True(t, ok)

		start := time.Now()
		_, err := defCache.Slice(context.Background(), id, `while(true; .+1) | empty`, 0, 1024)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, ErrSelectTimeout)
		assert.Less(t, elapsed, 3*time.Second)
	})

	t.Run("expired result_id returns ErrResultNotFound", func(t *testing.T) {
		t.Parallel()
		clock := now
		expCache := NewResultCache(ResultCacheOptions{
			TTL: time.Minute,
			Now: func() time.Time { return clock },
		})
		id, ok := expCache.Put("srv__e", `{"k":1}`, true)
		require.True(t, ok)
		clock = clock.Add(2 * time.Minute)
		_, err := expCache.Slice(context.Background(), id, `.k`, 0, 100)
		assert.ErrorIs(t, err, ErrResultNotFound)
	})
}

func TestResultCacheConcurrentAccess(t *testing.T) {
	t.Parallel()

	cache := NewResultCache(ResultCacheOptions{
		MaxEntries: 32,
		MaxBytes:   4096,
	})

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for range 25 {
				id, ok := cache.Put("srv__race", `{"w":1,"items":[1,2,3]}`, true)
				if !ok {
					continue
				}
				_, _ = cache.Get(id)
				_, _ = cache.Slice(context.Background(), id, `.items | length`, 0, 64)
				_ = cache.Len()
				_ = cache.TotalBytes()
				if worker%2 == 0 {
					cache.SetTTL(5 * time.Minute)
				}
			}
		}(i)
	}
	wg.Wait()
}
