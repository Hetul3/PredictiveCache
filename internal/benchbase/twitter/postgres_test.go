package twitter

import (
	"math"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/Hetul3/PredictiveCache"
)

func TestPercentileUsesNearestLowerObservedValue(t *testing.T) {
	values := []time.Duration{50, 10, 40, 20, 30}
	if got := percentile(values, 0.50); got != 30 {
		t.Fatalf("p50 = %s, want 30ns", got)
	}
	if got := percentile(values, 0.95); got != 40 {
		t.Fatalf("p95 = %s, want 40ns", got)
	}
}

func TestSubtractStatsReturnsIntervalCounters(t *testing.T) {
	before := predictivecache.StatsSnapshot{
		QueriesTotal:     10,
		CacheHits:        4,
		PrefetchAttempts: 3,
		PrefetchHits:     1,
	}
	after := predictivecache.StatsSnapshot{
		QueriesTotal:     25,
		CacheHits:        11,
		PrefetchAttempts: 8,
		PrefetchHits:     4,
	}
	got := subtractStats(after, before)
	if got.QueriesTotal != 15 || got.CacheHits != 7 || got.PrefetchAttempts != 5 || got.PrefetchHits != 3 {
		t.Fatalf("unexpected delta: %+v", got)
	}
}

func TestCompareResultsComputesPredictiveLiftAgainstMatchingExactTrial(t *testing.T) {
	results := []Result{
		{Workload: WorkloadSessionFlow, Seed: 7, Mode: ModeExactCache, CacheHitRate: 0.20, PostgresQueries: 100},
		{Workload: WorkloadSessionFlow, Seed: 7, Mode: ModePredictive, CacheHitRate: 0.55, PostgresQueries: 60},
	}
	CompareResults(results)
	if got := results[1].CacheHitRateLiftVsExact; math.Abs(got-0.35) > 1e-9 {
		t.Fatalf("cache hit-rate lift = %f, want 0.35", got)
	}
	if got := results[1].PostgresQueryLiftVsExact; math.Abs(got-0.40) > 1e-9 {
		t.Fatalf("Postgres query lift = %f, want 0.40", got)
	}
}

func TestRequestSessionIDIsScopedToOneTransaction(t *testing.T) {
	first := requestSessionID("twitter-worker-00", false, 7)
	second := requestSessionID("twitter-worker-00", false, 8)
	measured := requestSessionID("twitter-worker-00", true, 7)
	if first == second {
		t.Fatalf("different transactions should not share a request session: %q", first)
	}
	if first == measured {
		t.Fatalf("warmup and measurement transactions should not share a request session: %q", first)
	}
	if first != "twitter-worker-00/warmup/000007" {
		t.Fatalf("request session = %q", first)
	}
	if measured != "twitter-worker-00/measure/000007" {
		t.Fatalf("measurement request session = %q", measured)
	}
}

func TestLibraryCacheKeySeparatesSQLAndArguments(t *testing.T) {
	first := libraryCacheKey("select * from users where id = $1", []any{int64(1)})
	second := libraryCacheKey("select * from users where id = $1", []any{int64(2)})
	otherSQL := libraryCacheKey("select * from orders where id = $1", []any{int64(1)})
	if first == second {
		t.Fatal("different argument values must not share a library cache key")
	}
	if first == otherSQL {
		t.Fatal("different SQL strings must not share a library cache key")
	}
	if first != libraryCacheKey("select * from users where id = $1", []any{int64(1)}) {
		t.Fatal("same SQL and args should produce a stable library cache key")
	}
}

func TestResetMeasurementKeepsLibraryCacheButClearsCounters(t *testing.T) {
	cache, err := lru.New[string, cachedQueryResult](4)
	if err != nil {
		t.Fatalf("lru.New returned error: %v", err)
	}
	cache.Add("key", cachedQueryResult{})
	executor := &postgresExecutor{libraryCache: cache}
	executor.libraryCacheHits.Store(3)
	executor.libraryCacheMisses.Store(5)

	executor.resetMeasurement()

	if _, ok := cache.Get("key"); !ok {
		t.Fatal("resetMeasurement should not clear warm cache contents")
	}
	if got := executor.libraryCacheHits.Load(); got != 0 {
		t.Fatalf("library cache hits after reset = %d, want 0", got)
	}
	if got := executor.libraryCacheMisses.Load(); got != 0 {
		t.Fatalf("library cache misses after reset = %d, want 0", got)
	}
}

func TestPadIDsRepeatsLastValueToFixedBenchBaseArity(t *testing.T) {
	got := padIDs([]int64{4, 8}, 4)
	want := []any{int64(4), int64(8), int64(8), int64(8)}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("arg %d = %v, want %v", i, got[i], want[i])
		}
	}
}
