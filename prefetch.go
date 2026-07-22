package predictivecache

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

type prefetchJob struct {
	key           core.CacheKey
	sql           string
	args          []any
	created       time.Time
	generation    uint64
	tableVersions map[string]uint64
}

type prefetchScheduler struct {
	db      *sql.DB
	cache   *resultCache
	stats   *statsCollector
	timeout time.Duration
	jobs    chan prefetchJob

	inFlightMu sync.Mutex
	inFlight   map[core.CacheKey]struct{}
	pending    atomic.Int64

	limiter *prefetchRateLimiter
	wg      sync.WaitGroup
}

func newPrefetchScheduler(db *sql.DB, cache *resultCache, stats *statsCollector, cfg options) *prefetchScheduler {
	s := &prefetchScheduler{
		db:       db,
		cache:    cache,
		stats:    stats,
		timeout:  cfg.prefetchTimeout,
		jobs:     make(chan prefetchJob, cfg.prefetchQueueSize),
		inFlight: make(map[core.CacheKey]struct{}),
		limiter:  newPrefetchRateLimiter(cfg.prefetchMaxQPS),
	}
	for i := 0; i < cfg.prefetchConcurrency; i++ {
		s.wg.Add(1)
		go s.worker()
	}
	return s
}

func (s *prefetchScheduler) enqueue(job prefetchJob) bool {
	if s.cache.contains(job.key, time.Now()) {
		s.stats.recordPrefetch(prefetchRejectDuplicate)
		return false
	}

	s.inFlightMu.Lock()
	if _, exists := s.inFlight[job.key]; exists {
		s.inFlightMu.Unlock()
		s.stats.recordPrefetch(prefetchRejectDuplicate)
		return false
	}
	s.inFlight[job.key] = struct{}{}
	s.pending.Add(1)
	s.inFlightMu.Unlock()

	select {
	case s.jobs <- job:
		s.stats.recordPrefetch(prefetchAccepted)
		return true
	default:
		s.finish(job.key)
		s.stats.recordPrefetch(prefetchRejectQueueFull)
		return false
	}
}

func (s *prefetchScheduler) close() {
	close(s.jobs)
	s.wg.Wait()
}

func (s *prefetchScheduler) idle() bool {
	return s.pending.Load() == 0
}

func (s *prefetchScheduler) worker() {
	defer s.wg.Done()
	for job := range s.jobs {
		s.execute(job)
		s.finish(job.key)
	}
}

func (s *prefetchScheduler) execute(job prefetchJob) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.limiter.wait(ctx); err != nil {
		s.recordExecutionError(err)
		return
	}

	s.stats.recordPrefetch(prefetchAttempt)
	rows, err := s.db.QueryContext(ctx, job.sql, job.args...)
	if err != nil {
		s.recordExecutionError(err)
		return
	}
	defer rows.Close()

	columns, values, err := materializeSQLRows(rows, s.cache.maxRows, s.cache.maxEntryBytes)
	if err != nil {
		s.recordExecutionError(err)
		return
	}
	if s.cache.currentGeneration() != job.generation || !s.cache.versions.matches(job.tableVersions) {
		s.stats.recordPrefetch(prefetchRejectStale)
		return
	}
	if !s.cache.setPrefetched(job.key, columns, values, time.Now(), job.generation, job.tableVersions) {
		if s.cache.currentGeneration() != job.generation || !s.cache.versions.matches(job.tableVersions) {
			s.stats.recordPrefetch(prefetchRejectStale)
			return
		}
		s.stats.recordPrefetch(prefetchError)
		return
	}
	s.stats.recordPrefetch(prefetchComplete)
}

func (s *prefetchScheduler) recordExecutionError(err error) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		s.stats.recordPrefetch(prefetchTimeout)
		return
	}
	s.stats.recordPrefetch(prefetchError)
}

func (s *prefetchScheduler) finish(key core.CacheKey) {
	s.inFlightMu.Lock()
	delete(s.inFlight, key)
	s.pending.Add(-1)
	s.inFlightMu.Unlock()
}

func materializeSQLRows(rows *sql.Rows, maxRows int, maxBytes int64) ([]string, [][]driver.Value, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	materialized := make([][]driver.Value, 0)
	var size int64
	for _, column := range columns {
		size += int64(len(column))
	}
	for rows.Next() {
		if len(materialized) >= maxRows {
			return nil, nil, fmt.Errorf("prefetch result exceeds row limit")
		}
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, nil, err
		}
		row := make([]driver.Value, len(values))
		for i, value := range values {
			normalized, ok := normalizeDriverValue(value)
			if !ok {
				return nil, nil, fmt.Errorf("unsupported prefetched value type %T", value)
			}
			row[i] = normalized
			size += int64(len(fmt.Sprint(normalized)))
			if size > maxBytes {
				return nil, nil, fmt.Errorf("prefetch result exceeds byte limit")
			}
		}
		materialized = append(materialized, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return columns, materialized, nil
}

func normalizeDriverValue(value any) (driver.Value, bool) {
	switch v := value.(type) {
	case nil:
		return nil, true
	case int64:
		return v, true
	case float64:
		return v, true
	case bool:
		return v, true
	case string:
		return v, true
	case []byte:
		return append([]byte(nil), v...), true
	case time.Time:
		return v, true
	default:
		return nil, false
	}
}

type prefetchRateLimiter struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
}

func newPrefetchRateLimiter(qps int) *prefetchRateLimiter {
	if qps <= 0 {
		qps = 1
	}
	return &prefetchRateLimiter{interval: time.Second / time.Duration(qps)}
}

func (l *prefetchRateLimiter) wait(ctx context.Context) error {
	l.mu.Lock()
	now := time.Now()
	wait := time.Duration(0)
	if now.Before(l.next) {
		wait = l.next.Sub(now)
		l.next = l.next.Add(l.interval)
	} else {
		l.next = now.Add(l.interval)
	}
	l.mu.Unlock()

	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
