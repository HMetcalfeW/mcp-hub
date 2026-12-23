// Package resultcache keeps tool results too large to return and reads them back
// in pieces, or through a jq expression.
package resultcache

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/itchyny/gojq"
)

const (
	// DefaultCacheMaxEntries bounds the number of cached overflow payloads.
	DefaultCacheMaxEntries = 256
	// DefaultCacheMaxBytes bounds the total payload bytes stored in ResultCache.
	DefaultCacheMaxBytes = 64 << 20 // 64 MiB
	// DefaultCacheTTL is the default time-to-live for cached result payloads.
	DefaultCacheTTL = 10 * time.Minute
	// DefaultJQTimeout bounds execution time of a gojq select expression.
	DefaultJQTimeout = 500 * time.Millisecond
	// DefaultMaxOutputBytes is the default output byte ceiling for a slice.
	DefaultMaxOutputBytes = 16384

	resultIDRandBytes = 12
	maxJQItems        = 16384
	maxJQOutputBytes  = 4 << 20 // 4 MiB
)

var (
	// ErrResultNotFound is returned when a result_id is absent or has expired.
	ErrResultNotFound = errors.New("result_id not found or expired")
	// ErrInvalidSlice is returned for invalid offset, max_bytes, or select parameters.
	ErrInvalidSlice = errors.New("invalid result slice parameters")
	// ErrSelectTimeout is returned when a gojq select expression exceeds its timeout.
	ErrSelectTimeout = errors.New("select expression timed out")
	// ErrNotJSON is returned when a gojq select expression targets a non-JSON payload.
	ErrNotJSON = errors.New("result payload is not valid JSON")
)

// CachedResult stores an overflowed tool output payload in ResultCache.
type CachedResult struct {
	ID        string
	ToolID    string
	RawText   string
	IsJSON    bool
	ByteLen   int
	CreatedAt time.Time
	ExpiresAt time.Time
}

// ResultCacheOptions configures bounds, TTL, and jq timeout for ResultCache.
type ResultCacheOptions struct { //nolint:revive // the move keeps the name
	MaxEntries int           // default 256
	MaxBytes   int64         // default 64 MiB
	TTL        time.Duration // default 10m
	JQTimeout  time.Duration // default 500ms
	Now        func() time.Time
}

// SliceResult is the paginated response returned by ResultCache.Slice.
type SliceResult struct {
	ResultID   string `json:"result_id"`
	ToolID     string `json:"tool_id,omitempty"`
	TotalBytes int    `json:"total_bytes"`
	Offset     int    `json:"offset,omitempty"`
	Returned   int    `json:"returned_bytes"`
	Truncated  bool   `json:"truncated"`
	NextOffset int    `json:"next_offset,omitempty"`
	Content    string `json:"content"`
}

// ResultCache is a bounded thread-safe LRU/TTL cache for oversized tool results.
type ResultCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	ttl        time.Duration
	jqTimeout  time.Duration
	now        func() time.Time
	entries    map[string]*list.Element
	order      *list.List
	totalBytes int64
}

// NewResultCache constructs a ResultCache with defaults applied for zero options.
func NewResultCache(opts ResultCacheOptions) *ResultCache {
	maxEntries := opts.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxEntries
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultCacheMaxBytes
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultCacheTTL
	}
	jqTimeout := opts.JQTimeout
	if jqTimeout <= 0 {
		jqTimeout = DefaultJQTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &ResultCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ttl:        ttl,
		jqTimeout:  jqTimeout,
		now:        now,
		entries:    make(map[string]*list.Element),
		order:      list.New(),
	}
}

// Put stores payload in the cache and returns its result_id.
// Payloads larger than MaxBytes are rejected without evicting existing entries.
func (c *ResultCache) Put(toolID, payload string, isJSON bool) (string, bool) {
	size := int64(len(payload))
	if size > c.maxBytes {
		return "", false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	c.pruneExpiredLocked(now)
	for len(c.entries) >= c.maxEntries || c.totalBytes+size > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}

	id := c.nextIDLocked()
	entry := &CachedResult{
		ID:        id,
		ToolID:    toolID,
		RawText:   payload,
		IsJSON:    isJSON,
		ByteLen:   len(payload),
		CreatedAt: now,
		ExpiresAt: now.Add(c.ttl),
	}
	elem := c.order.PushFront(entry)
	c.entries[id] = elem
	c.totalBytes += size
	return id, true
}

// Get retrieves a non-expired cached result and refreshes its LRU recency.
func (c *ResultCache) Get(id string) (*CachedResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.entries[id]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*CachedResult)
	if !c.now().Before(entry.ExpiresAt) {
		c.removeLocked(elem)
		return nil, false
	}
	c.order.MoveToFront(elem)
	cp := *entry
	return &cp, true
}

// Slice extracts a UTF-8-safe byte window from a cached result, optionally filtering
// JSON payloads first using a bounded gojq select expression.
func (c *ResultCache) Slice(ctx context.Context, id, selectExpr string, offset, maxBytes int) (*SliceResult, error) {
	if offset < 0 {
		return nil, fmt.Errorf("%w: offset must be >= 0", ErrInvalidSlice)
	}
	if maxBytes < 0 {
		return nil, fmt.Errorf("%w: max_bytes must be >= 0", ErrInvalidSlice)
	}
	if maxBytes == 0 {
		maxBytes = DefaultMaxOutputBytes
	}

	entry, ok := c.Get(id)
	if !ok {
		return nil, ErrResultNotFound
	}

	payload := entry.RawText
	if selectExpr != "" {
		if !entry.IsJSON {
			return nil, ErrNotJSON
		}
		selected, err := runJQSelect(ctx, entry.RawText, selectExpr, c.jqTimeout)
		if err != nil {
			return nil, err
		}
		payload = selected
	}

	return slicePayloadUTF8(id, entry.ToolID, payload, offset, maxBytes)
}

// SetTTL updates the TTL applied to newly inserted cache entries.
func (c *ResultCache) SetTTL(ttl time.Duration) {
	if ttl <= 0 {
		ttl = DefaultCacheTTL
	}
	c.mu.Lock()
	c.ttl = ttl
	c.mu.Unlock()
}

// Len returns the number of live (non-expired) entries in the cache.
func (c *ResultCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(c.now())
	return len(c.entries)
}

// TotalBytes returns the total payload bytes of live entries in the cache.
func (c *ResultCache) TotalBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(c.now())
	return c.totalBytes
}

func (c *ResultCache) nextIDLocked() string {
	for {
		id := "res_" + hex.EncodeToString(mustRandomBytes(resultIDRandBytes))
		if _, exists := c.entries[id]; !exists {
			return id
		}
	}
}

func (c *ResultCache) pruneExpiredLocked(now time.Time) {
	for elem := c.order.Back(); elem != nil; {
		prev := elem.Prev()
		entry := elem.Value.(*CachedResult)
		if !now.Before(entry.ExpiresAt) {
			c.removeLocked(elem)
		}
		elem = prev
	}
}

func (c *ResultCache) removeLocked(elem *list.Element) {
	entry := elem.Value.(*CachedResult)
	delete(c.entries, entry.ID)
	c.order.Remove(elem)
	c.totalBytes -= int64(entry.ByteLen)
}

func runJQSelect(ctx context.Context, rawJSON, selectExpr string, timeout time.Duration) (string, error) {
	query, err := gojq.Parse(selectExpr)
	if err != nil {
		return "", fmt.Errorf("%w: invalid jq expression: %w", ErrInvalidSlice, err)
	}
	// Never attach gojq.WithEnvironLoader so OS environment variables stay inaccessible.
	code, err := gojq.Compile(query)
	if err != nil {
		return "", fmt.Errorf("%w: compile jq expression: %w", ErrInvalidSlice, err)
	}

	input, err := decodeJSONForJQ(rawJSON)
	if err != nil {
		return "", err
	}

	if ctx == nil {
		ctx = context.Background()
	}
	jqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return collectJQResults(jqCtx, code.RunWithContext(jqCtx, input), timeout)
}

func decodeJSONForJQ(rawJSON string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(rawJSON))
	dec.UseNumber()
	var input any
	if err := dec.Decode(&input); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotJSON, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing data after JSON value", ErrNotJSON)
	}
	return input, nil
}

func collectJQResults(jqCtx context.Context, iter gojq.Iter, timeout time.Duration) (string, error) {
	var firstBytes []byte
	var arrBuf bytes.Buffer
	count := 0
	totalBytes := 0

	for {
		v, ok := iter.Next()
		if !ok {
			break
		}
		if err, isErr := v.(error); isErr {
			stop, wrapped := classifyJQError(jqCtx, err, timeout)
			if stop {
				break
			}
			return "", wrapped
		}

		count++
		if count > maxJQItems {
			return "", fmt.Errorf("%w: select expression exceeded %d output items", ErrInvalidSlice, maxJQItems)
		}

		encoded, err := gojq.Marshal(v)
		if err != nil {
			return "", fmt.Errorf("%w: marshal jq result: %w", ErrInvalidSlice, err)
		}
		totalBytes += len(encoded)
		if count > 1 {
			totalBytes++ // comma separator
		}
		if totalBytes > maxJQOutputBytes {
			return "", fmt.Errorf("%w: select expression output exceeded %d bytes", ErrInvalidSlice, maxJQOutputBytes)
		}

		if count == 1 {
			firstBytes = encoded
			continue
		}
		if count == 2 {
			arrBuf.WriteByte('[')
			arrBuf.Write(firstBytes)
		}
		arrBuf.WriteByte(',')
		arrBuf.Write(encoded)
	}

	switch count {
	case 0:
		return "", nil
	case 1:
		return string(firstBytes), nil
	default:
		arrBuf.WriteByte(']')
		return arrBuf.String(), nil
	}
}

func classifyJQError(jqCtx context.Context, err error, timeout time.Duration) (stop bool, wrapped error) {
	var haltErr *gojq.HaltError
	if errors.As(err, &haltErr) {
		if haltErr.Value() == nil {
			return true, nil
		}
		return false, fmt.Errorf("%w: %s", ErrInvalidSlice, haltErr.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(jqCtx.Err(), context.DeadlineExceeded) {
		return false, fmt.Errorf("%w: exceeded %s", ErrSelectTimeout, timeout)
	}
	if errors.Is(err, context.Canceled) {
		return false, err
	}
	return false, fmt.Errorf("%w: %w", ErrInvalidSlice, err)
}

func slicePayloadUTF8(id, toolID, payload string, offset, maxBytes int) (*SliceResult, error) {
	total := len(payload)
	if offset > total {
		return nil, fmt.Errorf("%w: offset %d exceeds payload length %d", ErrInvalidSlice, offset, total)
	}

	start := offset
	for start < total && !utf8.RuneStart(payload[start]) {
		start++
	}

	end := min(start+maxBytes, total)
	if end < total {
		for end > start && !utf8.RuneStart(payload[end]) {
			end--
		}
		if end == start {
			// Guarantee forward progress even when maxBytes is smaller than one multi-byte rune.
			_, runeSize := utf8.DecodeRuneInString(payload[start:])
			end = min(start+runeSize, total)
		}
	}

	truncated := end < total
	nextOffset := 0
	if truncated {
		nextOffset = end
	}
	return &SliceResult{
		ResultID:   id,
		ToolID:     toolID,
		TotalBytes: total,
		Offset:     start,
		Returned:   end - start,
		Truncated:  truncated,
		NextOffset: nextOffset,
		Content:    payload[start:end],
	}, nil
}

func mustRandomBytes(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	return b
}
