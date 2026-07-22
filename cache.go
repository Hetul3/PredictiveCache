package predictivecache

import (
	"database/sql/driver"
	"fmt"
	"sync"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

type resultCache struct {
	mu             sync.RWMutex
	ttl            time.Duration
	maxBytes       int64
	maxEntryBytes  int64
	maxRows        int
	bytes          int64
	entries        map[core.CacheKey]cachedResult
	prefetchHits   uint64
	prefetchWasted uint64
	staleMisses    uint64
	generation     uint64
	versions       *tableVersionStore
}

type cachedResult struct {
	columns       []string
	rows          [][]driver.Value
	sizeBytes     int64
	expiresAt     time.Time
	prefetched    bool
	prefetchUsed  bool
	tableVersions map[string]uint64
}

func newResultCache(ttl time.Duration, maxBytes int64, maxEntryBytes int64, maxRows int) *resultCache {
	return &resultCache{
		ttl:           ttl,
		maxBytes:      maxBytes,
		maxEntryBytes: maxEntryBytes,
		maxRows:       maxRows,
		entries:       make(map[core.CacheKey]cachedResult),
		versions:      newTableVersionStore(),
	}
}

func (c *resultCache) get(key core.CacheKey, now time.Time) (cachedResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return cachedResult{}, false
	}
	if now.After(entry.expiresAt) {
		c.removeLocked(key, entry)
		return cachedResult{}, false
	}
	if !c.versions.matches(entry.tableVersions) {
		c.staleMisses++
		c.removeLocked(key, entry)
		return cachedResult{}, false
	}
	if entry.prefetched && !entry.prefetchUsed {
		entry.prefetchUsed = true
		c.entries[key] = entry
		c.prefetchHits++
	}
	return cloneCachedResult(entry), true
}

func (c *resultCache) set(key core.CacheKey, columns []string, rows [][]driver.Value, now time.Time) bool {
	return c.setForTables(key, columns, rows, nil, now)
}

func (c *resultCache) setForTables(key core.CacheKey, columns []string, rows [][]driver.Value, tables []string, now time.Time) bool {
	generation, versions := c.captureVersions(tables)
	return c.setAtVersions(key, columns, rows, now, generation, versions)
}

func (c *resultCache) setAtVersions(key core.CacheKey, columns []string, rows [][]driver.Value, now time.Time, generation uint64, versions map[string]uint64) bool {
	return c.setEntryAtVersions(key, columns, rows, now, false, generation, versions)
}

func (c *resultCache) setPrefetched(key core.CacheKey, columns []string, rows [][]driver.Value, now time.Time, generation uint64, tableVersions map[string]uint64) bool {
	c.mu.RLock()
	currentGeneration := c.generation
	c.mu.RUnlock()
	if currentGeneration != generation || !c.versions.matches(tableVersions) {
		return false
	}
	return c.setEntryAtVersions(key, columns, rows, now, true, generation, tableVersions)
}

func (c *resultCache) setEntryAtVersions(key core.CacheKey, columns []string, rows [][]driver.Value, now time.Time, prefetched bool, generation uint64, tableVersions map[string]uint64) bool {
	if len(rows) > c.maxRows {
		return false
	}
	entry := cachedResult{
		columns:       append([]string(nil), columns...),
		rows:          cloneRows(rows),
		sizeBytes:     estimateRowsSize(columns, rows),
		expiresAt:     now.Add(c.ttl),
		prefetched:    prefetched,
		tableVersions: cloneTableVersions(tableVersions),
	}
	if entry.sizeBytes <= 0 || entry.sizeBytes > c.maxEntryBytes || entry.sizeBytes > c.maxBytes {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation || !c.versions.matches(tableVersions) {
		return false
	}
	if existing, ok := c.entries[key]; ok {
		c.removeLocked(key, existing)
	}
	for c.bytes+entry.sizeBytes > c.maxBytes && len(c.entries) > 0 {
		for key, existing := range c.entries {
			c.removeLocked(key, existing)
			break
		}
	}
	if c.bytes+entry.sizeBytes > c.maxBytes {
		return false
	}
	c.entries[key] = entry
	c.bytes += entry.sizeBytes
	return true
}

func (c *resultCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, entry := range c.entries {
		c.removeLocked(key, entry)
	}
	c.entries = make(map[core.CacheKey]cachedResult)
	c.bytes = 0
	c.generation++
}

func (c *resultCache) delete(key core.CacheKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.entries[key]; ok {
		c.removeLocked(key, existing)
	}
}

func (c *resultCache) stats() (int64, int64, uint64, uint64, uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return int64(len(c.entries)), c.bytes, c.prefetchHits, c.prefetchWasted, c.staleMisses
}

func (c *resultCache) contains(key core.CacheKey, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return false
	}
	if now.After(entry.expiresAt) {
		c.removeLocked(key, entry)
		return false
	}
	if !c.versions.matches(entry.tableVersions) {
		c.staleMisses++
		c.removeLocked(key, entry)
		return false
	}
	return true
}

func (c *resultCache) removeLocked(key core.CacheKey, entry cachedResult) {
	delete(c.entries, key)
	c.bytes -= entry.sizeBytes
	if entry.prefetched && !entry.prefetchUsed {
		c.prefetchWasted++
	}
}

func (c *resultCache) currentGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.generation
}

func (c *resultCache) captureVersions(tables []string) (uint64, map[string]uint64) {
	return c.currentGeneration(), c.versions.snapshot(tables)
}

func cloneCachedResult(result cachedResult) cachedResult {
	result.columns = append([]string(nil), result.columns...)
	result.rows = cloneRows(result.rows)
	result.tableVersions = cloneTableVersions(result.tableVersions)
	return result
}

func cloneTableVersions(versions map[string]uint64) map[string]uint64 {
	cloned := make(map[string]uint64, len(versions))
	for table, version := range versions {
		cloned[table] = version
	}
	return cloned
}

func cloneRows(rows [][]driver.Value) [][]driver.Value {
	out := make([][]driver.Value, len(rows))
	for i := range rows {
		out[i] = make([]driver.Value, len(rows[i]))
		for j, value := range rows[i] {
			out[i][j] = cloneDriverValue(value)
		}
	}
	return out
}

func cloneDriverValue(value driver.Value) driver.Value {
	if bytes, ok := value.([]byte); ok {
		return append([]byte(nil), bytes...)
	}
	return value
}

func estimateRowsSize(columns []string, rows [][]driver.Value) int64 {
	var size int64
	for _, column := range columns {
		size += int64(len(column))
	}
	for _, row := range rows {
		for _, value := range row {
			size += int64(len(fmt.Sprint(value)))
		}
	}
	return size
}
