package predictivecache

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestTwitterStyleFlowPrefetchesQueriesWithLiteralLimits(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		first  = "select id, uid, text, createdate from bb_tweets where uid = $1 order by createdate desc limit 10"
		second = "select f2 from bb_followers where f1 = $1 order by f2 limit 20"
		third  = "select f2 from bb_follows where f1 = $1 order by f2 limit 20"
		route  = "GET /twitter/users/:id/activity"
	)
	for i := 0; i < 12; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("twitter-train-%d", i))
		ctx = WithRoute(ctx, route)
		runQueryArgs(t, client, ctx, first, int64(i+1))
		runQueryArgs(t, client, ctx, second, int64(i+1))
		runQueryArgs(t, client, ctx, third, int64(i+1))
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 36 && stats.BindingRulesTotal > 0
	})
	waitForPrefetchIdle(t, client)
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "twitter-trigger")
	ctx = WithRoute(ctx, route)
	runQueryArgs(t, client, ctx, first, int64(99))
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 37 && stats.PrefetchAttempts > baseline.PrefetchAttempts
	})
	waitForPrefetchIdle(t, client)

	rows, err := client.QueryContext(ctx, second, int64(99))
	if err != nil {
		t.Fatalf("second QueryContext returned error: %v", err)
	}
	if !rows.FromCache() {
		t.Fatal("second flow query should be prefetched")
	}
	closeRows(t, rows)
	waitForCachedQuery(t, client, third, int64(99))
	waitForPrefetchIdle(t, client)

	rows, err = client.QueryContext(ctx, third, int64(99))
	if err != nil {
		t.Fatalf("third QueryContext returned error: %v", err)
	}
	if !rows.FromCache() {
		t.Fatal("third flow query should be prefetched")
	}
	closeRows(t, rows)
}

func waitForCachedQuery(t *testing.T, client *Client, query string, args ...any) {
	t.Helper()
	meta, err := client.normalize(query, args)
	if err != nil {
		t.Fatalf("normalize returned error: %v", err)
	}
	key := core.NewCacheKey(meta.ID, normalizeArgs(meta, query, args))
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if client.cache.contains(key, time.Now()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for predicted query cache entry")
}
