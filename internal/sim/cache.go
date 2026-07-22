package sim

import "github.com/Hetul3/PredictiveCache/internal/core"

type cache struct {
	maxBytes int64
	bytes    int64
	entries  map[core.CacheKey]cacheEntry
}

type cacheEntry struct {
	bytes      int
	prefetched bool
}

func newCache(maxBytes int64) *cache {
	if maxBytes <= 0 {
		maxBytes = 64 * 1024 * 1024
	}
	return &cache{maxBytes: maxBytes, entries: make(map[core.CacheKey]cacheEntry)}
}

func (c *cache) get(key core.CacheKey) (cacheEntry, bool) {
	entry, ok := c.entries[key]
	return entry, ok
}

func (c *cache) set(key core.CacheKey, bytes int, prefetched bool) bool {
	if bytes <= 0 || int64(bytes) > c.maxBytes {
		return false
	}
	if existing, ok := c.entries[key]; ok {
		c.bytes -= int64(existing.bytes)
	}
	for c.bytes+int64(bytes) > c.maxBytes && len(c.entries) > 0 {
		for key, entry := range c.entries {
			delete(c.entries, key)
			c.bytes -= int64(entry.bytes)
			break
		}
	}
	if c.bytes+int64(bytes) > c.maxBytes {
		return false
	}
	c.entries[key] = cacheEntry{bytes: bytes, prefetched: prefetched}
	c.bytes += int64(bytes)
	return true
}

func (c *cache) clear() {
	c.entries = make(map[core.CacheKey]cacheEntry)
	c.bytes = 0
}

func (c *cache) len() int {
	return len(c.entries)
}
