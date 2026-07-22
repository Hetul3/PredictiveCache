package predictivecache

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestPrefetchExecutesPredictedQueryAndServesApplicationFromCache(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		userQuery   = "select id, name from prefetch_users where id = $1"
		ordersQuery = "select id, name from prefetch_orders where user_id = $1"
		route       = "GET /prefetch/users/:id"
	)

	trainPrefetchSequence(t, client, route, userQuery, ordersQuery, 8)
	resetFakeQueryCount()
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "prefetch-hit")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, userQuery, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchAttempts > baseline.PrefetchAttempts
	})
	waitForPrefetchIdle(t, client)

	rows, err := client.QueryContext(ctx, ordersQuery, 42)
	if err != nil {
		t.Fatalf("predicted QueryContext returned error: %v", err)
	}
	if !rows.FromCache() {
		t.Fatal("predicted query should be served from prefetched cache entry")
	}
	closeRows(t, rows)

	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchHits >= 1
	})
	stats := client.Stats()
	if stats.PrefetchAttempts == 0 {
		t.Fatal("PrefetchAttempts should be greater than zero")
	}
	if stats.PrefetchCompleted == 0 {
		t.Fatal("PrefetchCompleted should be greater than zero")
	}
	if stats.PrefetchHits == 0 {
		t.Fatal("PrefetchHits should be greater than zero")
	}
	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count after trigger = %d, want 2: current query plus background prefetch", got)
	}
}

func TestPrefetchDisabledNeverExecutesBackgroundQuery(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(1024),
		WithMaxCacheEntryBytes(1),
		WithBindingMinTrials(2),
		WithBindingConfidenceThreshold(0.70),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	const (
		first = "select id, name from disabled_first where id = $1"
		next  = "select id, name from disabled_next where first_id = $1"
		route = "GET /disabled/:id"
	)
	trainPrefetchSequence(t, client, route, first, next, 6)
	resetFakeQueryCount()

	ctx := WithSessionID(context.Background(), "disabled-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, first, 99)
	time.Sleep(50 * time.Millisecond)

	if got := fakeQueryCount(); got != 1 {
		t.Fatalf("database query count = %d, want only the foreground query", got)
	}
	if stats := client.Stats(); stats.PrefetchAttempts != 0 {
		t.Fatalf("PrefetchAttempts = %d, want 0", stats.PrefetchAttempts)
	}
}

func TestPrefetchRejectsPredictionWhenArgumentsCannotBeBound(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		source = "select id, name from unbound_source where id = $1"
		target = "select id, name from unbound_target where source_id = $1 and status = $2"
		route  = "GET /unbound/:id"
	)
	for i := 0; i < 8; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("unbound-train-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, source, i+1)
		runQueryArgs(t, client, ctx, target, i+1, fmt.Sprintf("status-%d", i))
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 16 && stats.BindingRulesTotal > 0
	})
	resetFakeQueryCount()

	ctx := WithSessionID(context.Background(), "unbound-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, source, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchRejectedUnbound > 0
	})

	if got := fakeQueryCount(); got != 1 {
		t.Fatalf("database query count = %d, want no background query for unbound prediction", got)
	}
}

func TestPrefetchTimeoutIsRecordedAndDoesNotPopulateCache(t *testing.T) {
	client := newPrefetchTestClientWithOptions(t, WithPrefetchTimeout(20*time.Millisecond))
	const (
		source = "select id, name from timeout_source where id = $1"
		target = "select id, name from timeout_target where source_id = $1"
		route  = "GET /timeout/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryDelay("timeout_target", 100*time.Millisecond)
	resetFakeQueryCount()

	ctx := WithSessionID(context.Background(), "timeout-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, source, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchTimeouts > 0
	})

	rows, err := client.QueryContext(ctx, target, 42)
	if err != nil {
		t.Fatalf("target QueryContext returned error: %v", err)
	}
	if rows.FromCache() {
		t.Fatal("timed-out prefetch must not populate cache")
	}
	closeRows(t, rows)
}

func TestPrefetchDatabaseErrorIsRecorded(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		source = "select id, name from error_source where id = $1"
		target = "select id, name from error_target where source_id = $1"
		route  = "GET /prefetch-error/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryError("error_target", errors.New("prefetch database failure"))
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "error-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, source, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchErrors > baseline.PrefetchErrors
	})
}

func TestRelatedWriteInvalidatesInFlightPrefetchTableVersion(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		source = "select id, name from stale_source where id = $1"
		target = "select id, name from stale_target where source_id = $1"
		route  = "GET /stale/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryDelay("stale_target", 80*time.Millisecond)
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "stale-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, source, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchAttempts > baseline.PrefetchAttempts
	})
	if _, err := client.ExecContext(context.Background(), "update stale_target set name = $1 where source_id = $2", "changed", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	waitForPrefetchIdle(t, client)
	if client.Stats().PrefetchRejectedStale == 0 {
		t.Fatal("write-invalidated in-flight prefetch should be recorded as stale")
	}

	rows, err := client.QueryContext(ctx, target, 42)
	if err != nil {
		t.Fatalf("target QueryContext returned error: %v", err)
	}
	if rows.FromCache() {
		t.Fatal("prefetch started before a write must not repopulate stale cache data")
	}
	closeRows(t, rows)
}

func TestPrefetchWorkerPoolHonorsConfiguredConcurrency(t *testing.T) {
	client := newPrefetchTestClientWithOptions(
		t,
		WithPrefetchConcurrency(2),
		WithPrefetchMaxQPS(1000),
	)
	const (
		source = "select id, name from concurrency_source where id = $1"
		target = "select id, name from concurrency_target where source_id = $1"
		route  = "GET /prefetch-concurrency/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryDelay("concurrency_target", 40*time.Millisecond)
	resetFakeConcurrency()

	for i := 0; i < 8; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("concurrency-trigger-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, source, i+100)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchAttempts >= 4
	})
	waitForPrefetchIdle(t, client)

	if got := fakeMaxConcurrency(); got > 2 {
		t.Fatalf("maximum concurrent database queries = %d, want <= 2", got)
	}
	if got := fakeMaxConcurrency(); got < 2 {
		t.Fatalf("maximum concurrent database queries = %d, want worker pool to exercise concurrency 2", got)
	}
}

func TestPrefetchDeduplicatesSameInFlightCacheKey(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		source = "select id, name from dedupe_source where id = $1"
		target = "select id, name from dedupe_target where source_id = $1"
		route  = "GET /dedupe/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryDelay("dedupe_target", 60*time.Millisecond)
	resetFakeQueryCount()
	baseline := client.Stats()

	for i := 0; i < 5; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("dedupe-trigger-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, source, 42)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchRejectedDuplicate > baseline.PrefetchRejectedDuplicate &&
			stats.PrefetchAttempts > baseline.PrefetchAttempts
	})

	if attempts := client.Stats().PrefetchAttempts - baseline.PrefetchAttempts; attempts != 1 {
		t.Fatalf("new PrefetchAttempts = %d, want exactly 1 for duplicate exact key", attempts)
	}
}

func newPrefetchTestClient(t *testing.T) *Client {
	return newPrefetchTestClientWithOptions(t)
}

func newPrefetchTestClientWithOptions(t *testing.T, extra ...Option) *Client {
	t.Helper()
	db := openFakeDB(t)
	resetFakeDriver()
	options := []Option{
		WithEventChannelSize(4096),
		WithCacheTTL(time.Minute),
		WithMaxCacheBytes(8 * 1024 * 1024),
		WithBindingMinTrials(3),
		WithBindingConfidenceThreshold(0.70),
		WithPredictionConfidenceThreshold(0.60),
		WithMinEventsBeforePrefetch(0),
		WithPrefetchQueueSize(64),
		WithPrefetchConcurrency(2),
		WithPrefetchTimeout(250 * time.Millisecond),
		WithPrefetchMaxQPS(1000),
		WithPrefetchEnabled(true),
	}
	options = append(options, extra...)
	client, err := Wrap(db, DialectPostgres, options...)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("Close returned error: %v", err)
		}
	})
	return client
}

func trainPrefetchSequence(t *testing.T, client *Client, route string, source string, target string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("prefetch-train-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, source, i+1)
		runQuery(t, client, ctx, target, i+1)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= uint64(count*2) && stats.BindingRulesTotal > 0
	})
	waitForPrefetchIdle(t, client)
}

func waitForPrefetchIdle(t *testing.T, client *Client) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if client.prefetchIdle() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for prefetch scheduler to become idle")
}

func TestPrefetchRateLimiterEnforcesMaximumQPS(t *testing.T) {
	limiter := newPrefetchRateLimiter(20)
	start := time.Now()
	for i := 0; i < 3; i++ {
		if err := limiter.wait(context.Background()); err != nil {
			t.Fatalf("wait returned error: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed < 90*time.Millisecond {
		t.Fatalf("three permits at 20 QPS took %s, want at least 90ms", elapsed)
	}
}
