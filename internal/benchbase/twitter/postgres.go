package twitter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/Hetul3/PredictiveCache"
)

type Mode string

const (
	ModeRawDB          Mode = "raw_db"
	ModeWrapperNoCache Mode = "wrapper_no_cache"
	ModeLibraryLRU     Mode = "library_lru_cache"
	ModeExactCache     Mode = "exact_cache"
	ModePredictive     Mode = "predictive_cache"
)

type RunConfig struct {
	CacheBytes        int64
	ThinkTime         time.Duration
	PrefetchTimeout   time.Duration
	PrefetchWorkers   int
	PrefetchMaxQPS    int
	EventChannelSize  int
	MaxCacheEntrySize int64
	LibraryCacheItems int
}

type Result struct {
	Workload                 WorkloadKind
	Seed                     int64
	Mode                     Mode
	Transactions             int
	ApplicationCalls         uint64
	PostgresQueries          uint64
	Duration                 time.Duration
	TransactionsPerSecond    float64
	CallLatencyP50           time.Duration
	CallLatencyP95           time.Duration
	CacheHits                uint64
	CacheMisses              uint64
	CacheHitRate             float64
	PrefetchAttempts         uint64
	PrefetchAccepted         uint64
	PrefetchHits             uint64
	PrefetchWasted           uint64
	PrefetchHitRate          float64
	PrefetchWasteRate        float64
	PrefetchErrors           uint64
	PrefetchTimeouts         uint64
	PrefetchRejectedUnbound  uint64
	PrefetchRejectedLowConf  uint64
	PrefetchRejectedQueue    uint64
	PrefetchRejectedStale    uint64
	PredictionAccuracyAt1    float64
	PredictionAccuracyAt3    float64
	CacheEntriesBeforeFlush  int64
	CacheBytesBeforeFlush    int64
	TransitionContexts       int64
	BindingRules             int64
	DatabaseQueryReduction   float64
	CacheHitRateLiftVsExact  float64
	PostgresQueryLiftVsExact float64
}

func DefaultRunConfig() RunConfig {
	return RunConfig{
		CacheBytes:        64 * 1024 * 1024,
		ThinkTime:         2 * time.Millisecond,
		PrefetchTimeout:   500 * time.Millisecond,
		PrefetchWorkers:   2,
		PrefetchMaxQPS:    1000,
		EventChannelSize:  65536,
		MaxCacheEntrySize: 1024 * 1024,
		LibraryCacheItems: 100000,
	}
}

func ResetFixture(ctx context.Context, db *sql.DB, cfg Config) error {
	cfg = normalizeConfig(cfg)
	statements := []string{
		"drop table if exists bb_added_tweets",
		"drop table if exists bb_followers",
		"drop table if exists bb_follows",
		"drop table if exists bb_tweets",
		"drop table if exists bb_user_profiles",
		"create table bb_user_profiles (uid bigint primary key, name text not null)",
		"create table bb_tweets (id bigint primary key, uid bigint not null, text text not null, createdate timestamptz not null)",
		"create table bb_follows (f1 bigint not null, f2 bigint not null, primary key (f1, f2))",
		"create table bb_followers (f1 bigint not null, f2 bigint not null, primary key (f1, f2))",
		"create table bb_added_tweets (id bigint generated always as identity primary key, uid bigint not null, text text not null, createdate timestamptz not null)",
		fmt.Sprintf("insert into bb_user_profiles select id, 'user-' || id from generate_series(1, %d) id", cfg.UserCount),
		fmt.Sprintf(
			"insert into bb_tweets select (uid - 1) * %d + n, uid, 'tweet-' || uid || '-' || n, timestamp '2024-01-01' + ((uid * %d + n) * interval '1 second') from generate_series(1, %d) uid cross join generate_series(1, %d) n",
			cfg.TweetsPerUser,
			cfg.TweetsPerUser,
			cfg.UserCount,
			cfg.TweetsPerUser,
		),
		fmt.Sprintf(
			"insert into bb_follows select uid, ((uid + link_index - 1) %% %d) + 1 from generate_series(1, %d) uid cross join generate_series(1, 20) link_index",
			cfg.UserCount,
			cfg.UserCount,
		),
		"insert into bb_followers select f2, f1 from bb_follows",
		"create index bb_tweets_uid_idx on bb_tweets (uid, createdate desc)",
		"create index bb_follows_f1_idx on bb_follows (f1)",
		"create index bb_followers_f1_idx on bb_followers (f1)",
		"analyze",
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("fixture statement %q: %w", statement, err)
		}
	}
	return nil
}

func RunPostgres(ctx context.Context, db *sql.DB, workload Workload, mode Mode, cfg RunConfig) (Result, error) {
	cfg = normalizeRunConfig(cfg)
	executor := &postgresExecutor{
		db:        db,
		mode:      mode,
		thinkTime: cfg.ThinkTime,
	}
	if mode == ModeLibraryLRU {
		cache, err := lru.New[string, cachedQueryResult](cfg.LibraryCacheItems)
		if err != nil {
			return Result{}, err
		}
		executor.libraryCache = cache
	}
	if mode != ModeRawDB {
		options := []predictivecache.Option{
			predictivecache.WithEventChannelSize(cfg.EventChannelSize),
			predictivecache.WithCacheTTL(5 * time.Minute),
			predictivecache.WithMaxCacheBytes(cfg.CacheBytes),
			predictivecache.WithMaxCacheEntryBytes(cfg.MaxCacheEntrySize),
			predictivecache.WithMaxCacheRows(1000),
			predictivecache.WithBindingMinTrials(3),
			predictivecache.WithBindingConfidenceThreshold(0.80),
			predictivecache.WithPredictionConfidenceThreshold(0.60),
			predictivecache.WithMaxPredictionCandidates(1),
			predictivecache.WithMinEventsBeforePrefetch(50),
		}
		switch mode {
		case ModeWrapperNoCache:
			options = append(options, predictivecache.WithMaxCacheEntryBytes(1))
		case ModeLibraryLRU:
			// This mode intentionally bypasses PredictiveCache and measures a normal
			// application-level exact cache implemented with an imported Go library.
			goto configured
		case ModeExactCache:
		case ModePredictive:
			options = append(options,
				predictivecache.WithPrefetchEnabled(true),
				predictivecache.WithPrefetchQueueSize(1024),
				predictivecache.WithPrefetchConcurrency(cfg.PrefetchWorkers),
				predictivecache.WithPrefetchTimeout(cfg.PrefetchTimeout),
				predictivecache.WithPrefetchMaxQPS(cfg.PrefetchMaxQPS),
			)
		default:
			return Result{}, fmt.Errorf("unsupported benchmark mode %q", mode)
		}
		client, err := predictivecache.Wrap(db, predictivecache.DialectPostgres, options...)
		if err != nil {
			return Result{}, err
		}
		executor.client = client
		defer client.Close()
	}
configured:

	if err := runPhase(ctx, executor, workload.Workers, false); err != nil {
		return Result{}, fmt.Errorf("warmup: %w", err)
	}
	if err := executor.waitForEvents(ctx); err != nil {
		return Result{}, err
	}
	baseline := executor.stats()
	executor.resetMeasurement()

	start := time.Now()
	if err := runPhase(ctx, executor, workload.Workers, true); err != nil {
		return Result{}, fmt.Errorf("measurement: %w", err)
	}
	duration := time.Since(start)
	if err := executor.waitForEvents(ctx); err != nil {
		return Result{}, err
	}
	if mode == ModePredictive {
		time.Sleep(cfg.PrefetchTimeout + 25*time.Millisecond)
	}
	beforeFlush := executor.stats()
	entriesBeforeFlush := beforeFlush.CacheEntries
	bytesBeforeFlush := beforeFlush.CacheBytes
	if mode == ModeLibraryLRU && executor.libraryCache != nil {
		entriesBeforeFlush = int64(executor.libraryCache.Len())
	}

	finalStats := beforeFlush
	if mode == ModePredictive {
		if err := executor.client.InvalidateAll(); err != nil {
			return Result{}, fmt.Errorf("prefetch waste flush: %w", err)
		}
		finalStats = executor.stats()
	}
	delta := subtractStats(finalStats, baseline)

	latencies, appCalls := executor.measurementSnapshot()
	transactions := 0
	for _, worker := range workload.Workers {
		transactions += len(worker.Measure)
	}
	result := Result{
		Workload:                workload.Kind,
		Seed:                    workload.Seed,
		Mode:                    mode,
		Transactions:            transactions,
		ApplicationCalls:        appCalls,
		Duration:                duration,
		CallLatencyP50:          percentile(latencies, 0.50),
		CallLatencyP95:          percentile(latencies, 0.95),
		CacheHits:               delta.CacheHits,
		CacheMisses:             delta.CacheMisses,
		PrefetchAttempts:        finalStats.PrefetchAttempts,
		PrefetchAccepted:        finalStats.PrefetchAccepted,
		PrefetchHits:            finalStats.PrefetchHits,
		PrefetchWasted:          finalStats.PrefetchWasted,
		PrefetchErrors:          finalStats.PrefetchErrors,
		PrefetchTimeouts:        finalStats.PrefetchTimeouts,
		PrefetchRejectedUnbound: finalStats.PrefetchRejectedUnbound,
		PrefetchRejectedLowConf: finalStats.PrefetchRejectedLowConfidence,
		PrefetchRejectedQueue:   finalStats.PrefetchRejectedQueueFull,
		PrefetchRejectedStale:   finalStats.PrefetchRejectedStale,
		PredictionAccuracyAt1:   finalStats.PredictionAccuracyAt1,
		PredictionAccuracyAt3:   finalStats.PredictionAccuracyAt3,
		CacheEntriesBeforeFlush: entriesBeforeFlush,
		CacheBytesBeforeFlush:   bytesBeforeFlush,
		TransitionContexts:      finalStats.TransitionContextsTotal,
		BindingRules:            finalStats.BindingRulesTotal,
	}
	if duration > 0 {
		result.TransactionsPerSecond = float64(transactions) / duration.Seconds()
	}
	switch mode {
	case ModeRawDB:
		result.PostgresQueries = appCalls
	case ModeLibraryLRU:
		result.CacheHits = executor.libraryCacheHits.Load()
		result.CacheMisses = executor.libraryCacheMisses.Load()
		result.PostgresQueries = appCalls - result.CacheHits
	default:
		result.PostgresQueries = appCalls - delta.CacheHits + delta.PrefetchAttempts
	}
	selects := result.CacheHits + result.CacheMisses
	if selects > 0 {
		result.CacheHitRate = float64(result.CacheHits) / float64(selects)
	}
	if finalStats.PrefetchAttempts > 0 {
		result.PrefetchHitRate = float64(finalStats.PrefetchHits) / float64(finalStats.PrefetchAttempts)
		result.PrefetchWasteRate = float64(finalStats.PrefetchWasted) / float64(finalStats.PrefetchAttempts)
	}
	if appCalls > 0 {
		result.DatabaseQueryReduction = 1 - float64(result.PostgresQueries)/float64(appCalls)
	}
	return result, nil
}

func CompareResults(results []Result) {
	exactByTrial := make(map[string]Result)
	for _, result := range results {
		if result.Mode == ModeExactCache {
			exactByTrial[resultKey(result)] = result
		}
	}
	for i := range results {
		exact, ok := exactByTrial[resultKey(results[i])]
		if !ok || results[i].Mode != ModePredictive {
			continue
		}
		results[i].CacheHitRateLiftVsExact = results[i].CacheHitRate - exact.CacheHitRate
		if exact.PostgresQueries > 0 {
			results[i].PostgresQueryLiftVsExact = 1 - float64(results[i].PostgresQueries)/float64(exact.PostgresQueries)
		}
	}
}

func resultKey(result Result) string {
	return fmt.Sprintf("%s/%d", result.Workload, result.Seed)
}

func normalizeRunConfig(cfg RunConfig) RunConfig {
	defaults := DefaultRunConfig()
	if cfg.CacheBytes <= 0 {
		cfg.CacheBytes = defaults.CacheBytes
	}
	if cfg.ThinkTime < 0 {
		cfg.ThinkTime = 0
	}
	if cfg.PrefetchTimeout <= 0 {
		cfg.PrefetchTimeout = defaults.PrefetchTimeout
	}
	if cfg.PrefetchWorkers <= 0 {
		cfg.PrefetchWorkers = defaults.PrefetchWorkers
	}
	if cfg.PrefetchMaxQPS <= 0 {
		cfg.PrefetchMaxQPS = defaults.PrefetchMaxQPS
	}
	if cfg.EventChannelSize <= 0 {
		cfg.EventChannelSize = defaults.EventChannelSize
	}
	if cfg.MaxCacheEntrySize <= 0 {
		cfg.MaxCacheEntrySize = defaults.MaxCacheEntrySize
	}
	if cfg.LibraryCacheItems <= 0 {
		cfg.LibraryCacheItems = defaults.LibraryCacheItems
	}
	return cfg
}

func runPhase(ctx context.Context, executor *postgresExecutor, workers []WorkerWorkload, measurement bool) error {
	errs := make(chan error, len(workers))
	var wg sync.WaitGroup
	for _, worker := range workers {
		worker := worker
		transactions := worker.Warmup
		if measurement {
			transactions = worker.Measure
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i, transaction := range transactions {
				sessionID := requestSessionID(worker.SessionID, measurement, i)
				if err := executor.runTransaction(ctx, sessionID, transaction); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func requestSessionID(workerSessionID string, measurement bool, transactionIndex int) string {
	phase := "warmup"
	if measurement {
		phase = "measure"
	}
	return fmt.Sprintf("%s/%s/%06d", workerSessionID, phase, transactionIndex)
}

type postgresExecutor struct {
	db           *sql.DB
	client       *predictivecache.Client
	libraryCache *lru.Cache[string, cachedQueryResult]
	mode         Mode
	thinkTime    time.Duration

	mu                 sync.Mutex
	latencies          []time.Duration
	measuring          bool
	measurementOps     atomic.Uint64
	totalAppOps        atomic.Uint64
	libraryCacheHits   atomic.Uint64
	libraryCacheMisses atomic.Uint64
}

type cachedQueryResult struct {
	firstValues []int64
}

func (e *postgresExecutor) runTransaction(ctx context.Context, sessionID string, transaction Transaction) error {
	queryCtx := predictivecache.WithSessionID(ctx, sessionID)
	queryCtx = predictivecache.WithRoute(queryCtx, transaction.Route)
	for _, step := range transaction.Steps {
		if err := e.runStep(queryCtx, step); err != nil {
			return fmt.Errorf("%s: %w", step.Operation, err)
		}
	}
	return nil
}

func (e *postgresExecutor) runStep(ctx context.Context, step Step) error {
	switch step.Operation {
	case OpGetTweet:
		return e.queryDiscard(ctx, "select id, uid, text, createdate from bb_tweets where id = $1", step.TweetID)
	case OpGetUserTweets:
		return e.queryDiscard(ctx, "select id, uid, text, createdate from bb_tweets where uid = $1 order by createdate desc limit 10", step.UserID)
	case OpGetFollowerIDs:
		_, err := e.queryInt64s(ctx, "select f2 from bb_followers where f1 = $1 order by f2 limit 20", step.UserID)
		return err
	case OpGetFollowingIDs:
		_, err := e.queryInt64s(ctx, "select f2 from bb_follows where f1 = $1 order by f2 limit 20", step.UserID)
		return err
	case OpGetTweetsFromFollowing:
		ids, err := e.queryInt64s(ctx, "select f2 from bb_follows where f1 = $1 order by f2 limit 20", step.UserID)
		if err != nil {
			return err
		}
		args := padIDs(ids, 20)
		return e.queryDiscard(ctx, "select id, uid, text, createdate from bb_tweets where uid in ("+postgresPlaceholders(20)+") limit 100", args...)
	case OpGetFollowers:
		ids, err := e.queryInt64s(ctx, "select f2 from bb_followers where f1 = $1 order by f2 limit 20", step.UserID)
		if err != nil {
			return err
		}
		args := padIDs(ids, 20)
		return e.queryDiscard(ctx, "select uid, name from bb_user_profiles where uid in ("+postgresPlaceholders(20)+")", args...)
	case OpInsertTweet:
		return e.exec(ctx, "insert into bb_added_tweets (uid, text, createdate) values ($1, $2, now())", step.UserID, step.Text)
	default:
		return fmt.Errorf("unsupported operation %q", step.Operation)
	}
}

func (e *postgresExecutor) queryDiscard(ctx context.Context, query string, args ...any) error {
	_, err := e.query(ctx, query, false, args...)
	return err
}

func (e *postgresExecutor) queryInt64s(ctx context.Context, query string, args ...any) ([]int64, error) {
	return e.query(ctx, query, true, args...)
}

func (e *postgresExecutor) query(ctx context.Context, query string, collectFirst bool, args ...any) ([]int64, error) {
	start := time.Now()
	var firstValues []int64
	if e.mode == ModeLibraryLRU {
		key := libraryCacheKey(query, args)
		if cached, ok := e.libraryCache.Get(key); ok {
			e.libraryCacheHits.Add(1)
			e.recordCall(time.Since(start))
			e.pause(ctx)
			return append([]int64(nil), cached.firstValues...), nil
		}
		e.libraryCacheMisses.Add(1)
		firstValues, err := e.queryDatabase(ctx, query, collectFirst, args...)
		if err != nil {
			return nil, err
		}
		e.libraryCache.Add(key, cachedQueryResult{firstValues: append([]int64(nil), firstValues...)})
		e.recordCall(time.Since(start))
		e.pause(ctx)
		return firstValues, nil
	}
	if e.client != nil {
		rows, err := e.client.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		columns, err := rows.Columns()
		if err != nil {
			rows.Close()
			return nil, err
		}
		for rows.Next() {
			values := make([]any, len(columns))
			dest := make([]any, len(columns))
			for i := range values {
				dest[i] = &values[i]
			}
			if err := rows.Scan(dest...); err != nil {
				rows.Close()
				return nil, err
			}
			if collectFirst {
				value, err := asInt64(values[0])
				if err != nil {
					rows.Close()
					return nil, err
				}
				firstValues = append(firstValues, value)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	} else {
		values, err := e.queryDatabase(ctx, query, collectFirst, args...)
		if err != nil {
			return nil, err
		}
		firstValues = values
	}
	e.recordCall(time.Since(start))
	e.pause(ctx)
	return firstValues, nil
}

func (e *postgresExecutor) queryDatabase(ctx context.Context, query string, collectFirst bool, args ...any) ([]int64, error) {
	rows, err := e.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var firstValues []int64
	for rows.Next() {
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		if collectFirst {
			value, err := asInt64(values[0])
			if err != nil {
				return nil, err
			}
			firstValues = append(firstValues, value)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return firstValues, nil
}

func (e *postgresExecutor) exec(ctx context.Context, query string, args ...any) error {
	start := time.Now()
	var err error
	if e.mode == ModeLibraryLRU {
		_, err = e.db.ExecContext(ctx, query, args...)
		if err == nil && e.libraryCache != nil {
			e.libraryCache.Purge()
		}
	} else if e.client != nil {
		_, err = e.client.ExecContext(ctx, query, args...)
	} else {
		_, err = e.db.ExecContext(ctx, query, args...)
	}
	if err != nil {
		return err
	}
	e.recordCall(time.Since(start))
	e.pause(ctx)
	return nil
}

func libraryCacheKey(query string, args []any) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(query))
	for _, arg := range args {
		_, _ = h.Write([]byte{0})
		_, _ = fmt.Fprintf(h, "%T=%#v", arg, arg)
	}
	return fmt.Sprintf("%x", h.Sum64())
}

func (e *postgresExecutor) recordCall(latency time.Duration) {
	e.totalAppOps.Add(1)
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.measuring {
		return
	}
	e.latencies = append(e.latencies, latency)
	e.measurementOps.Add(1)
}

func (e *postgresExecutor) pause(ctx context.Context) {
	if e.thinkTime <= 0 {
		return
	}
	timer := time.NewTimer(e.thinkTime)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (e *postgresExecutor) resetMeasurement() {
	e.mu.Lock()
	e.latencies = nil
	e.measuring = true
	e.measurementOps.Store(0)
	e.libraryCacheHits.Store(0)
	e.libraryCacheMisses.Store(0)
	e.mu.Unlock()
}

func (e *postgresExecutor) measurementSnapshot() ([]time.Duration, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]time.Duration(nil), e.latencies...), e.measurementOps.Load()
}

func (e *postgresExecutor) stats() predictivecache.StatsSnapshot {
	if e.client == nil {
		return predictivecache.StatsSnapshot{}
	}
	return e.client.Stats()
}

func (e *postgresExecutor) waitForEvents(ctx context.Context) error {
	if e.client == nil {
		return nil
	}
	want := e.totalAppOps.Load()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if e.client.Stats().QueriesTotal >= want {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func subtractStats(after, before predictivecache.StatsSnapshot) predictivecache.StatsSnapshot {
	return predictivecache.StatsSnapshot{
		QueriesTotal:                  after.QueriesTotal - before.QueriesTotal,
		SelectsTotal:                  after.SelectsTotal - before.SelectsTotal,
		WritesTotal:                   after.WritesTotal - before.WritesTotal,
		CacheHits:                     after.CacheHits - before.CacheHits,
		CacheMisses:                   after.CacheMisses - before.CacheMisses,
		PrefetchAttempts:              after.PrefetchAttempts - before.PrefetchAttempts,
		PrefetchAccepted:              after.PrefetchAccepted - before.PrefetchAccepted,
		PrefetchHits:                  after.PrefetchHits - before.PrefetchHits,
		PrefetchWasted:                after.PrefetchWasted - before.PrefetchWasted,
		PrefetchErrors:                after.PrefetchErrors - before.PrefetchErrors,
		PrefetchTimeouts:              after.PrefetchTimeouts - before.PrefetchTimeouts,
		PrefetchRejectedLowConfidence: after.PrefetchRejectedLowConfidence - before.PrefetchRejectedLowConfidence,
		PrefetchRejectedUnbound:       after.PrefetchRejectedUnbound - before.PrefetchRejectedUnbound,
		PrefetchRejectedQueueFull:     after.PrefetchRejectedQueueFull - before.PrefetchRejectedQueueFull,
		PrefetchRejectedStale:         after.PrefetchRejectedStale - before.PrefetchRejectedStale,
	}
}

func percentile(values []time.Duration, quantile float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(float64(len(sorted)-1) * quantile)
	return sorted[index]
}

func padIDs(ids []int64, count int) []any {
	if len(ids) == 0 {
		ids = []int64{-1}
	}
	args := make([]any, count)
	for i := range args {
		index := i
		if index >= len(ids) {
			index = len(ids) - 1
		}
		args[i] = ids[index]
	}
	return args
}

func postgresPlaceholders(count int) string {
	placeholders := make([]string, count)
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	return strings.Join(placeholders, ", ")
}

func asInt64(value any) (int64, error) {
	switch typed := value.(type) {
	case int64:
		return typed, nil
	case int32:
		return int64(typed), nil
	case int:
		return int64(typed), nil
	default:
		return 0, errors.New("first column is not an integer")
	}
}
