package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Hetul3/PredictiveCache"
)

const (
	userQuery   = "select id, name from demo_users where id = $1"
	ordersQuery = "select id, item from demo_orders where user_id = $1 order by id"
	demoRoute   = "GET /users/:id"
)

func main() {
	dsn := os.Getenv("PCACHE_DEMO_DATABASE_URL")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "PCACHE_DEMO_DATABASE_URL is required; use ./scripts/run-demo.sh")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	must(err)
	defer db.Close()
	must(db.PingContext(ctx))
	must(resetFixture(ctx, db))

	client, err := predictivecache.Wrap(
		db,
		predictivecache.DialectPostgres,
		predictivecache.WithCacheTTL(time.Minute),
		predictivecache.WithMaxCacheBytes(8*1024*1024),
		predictivecache.WithBindingMinTrials(3),
		predictivecache.WithBindingConfidenceThreshold(0.80),
		predictivecache.WithPredictionConfidenceThreshold(0.60),
		predictivecache.WithMaxPredictionCandidates(1),
		predictivecache.WithMinEventsBeforePrefetch(0),
		predictivecache.WithPrefetchEnabled(true),
		predictivecache.WithPrefetchConcurrency(2),
		predictivecache.WithPrefetchMaxQPS(100),
		predictivecache.WithPrefetchTimeout(time.Second),
	)
	must(err)
	defer client.Close()

	fmt.Println("1. Training the user -> orders transition with eight request sessions")
	for i := 0; i < 8; i++ {
		userID := (i % 2) + 1
		sessionCtx := predictivecache.WithSessionID(ctx, fmt.Sprintf("train-%d", i))
		sessionCtx = predictivecache.WithRoute(sessionCtx, demoRoute)
		runUserQuery(sessionCtx, client, userID)
		runOrdersQuery(sessionCtx, client, userID)
	}
	must(waitFor(3*time.Second, func() bool {
		stats := client.Stats()
		return stats.BindingRulesTotal > 0 && stats.PredictionsEvaluated > 0
	}))

	triggerCtx := predictivecache.WithSessionID(ctx, "demo-trigger")
	triggerCtx = predictivecache.WithRoute(triggerCtx, demoRoute)
	explain, err := client.Explain(triggerCtx, userQuery, 99)
	must(err)
	if len(explain.PredictionCandidates) == 0 || len(explain.BindingCandidates) == 0 {
		must(fmt.Errorf("model did not produce an explainable prediction and binding"))
	}
	prediction := explain.PredictionCandidates[0]
	binding := explain.BindingCandidates[0]
	if !binding.Executable || len(binding.Args) == 0 {
		must(fmt.Errorf("predicted query was not executable: %s", binding.RejectionReason))
	}
	fmt.Printf("2. Explain predicts template %d with confidence %.3f\n", prediction.TemplateID, prediction.Confidence)
	fmt.Printf("   Binding executable=%t source=%s value=%s\n", binding.Executable, binding.Args[0].Source, binding.Args[0].Value)

	baseline := client.Stats()
	runUserQuery(triggerCtx, client, 99)
	must(waitFor(3*time.Second, func() bool {
		return client.Stats().PrefetchAttempts > baseline.PrefetchAttempts
	}))
	must(waitFor(3*time.Second, func() bool {
		return client.Stats().PrefetchCompleted > baseline.PrefetchCompleted
	}))

	fromCache, orderID, item := runOrdersQuery(triggerCtx, client, 99)
	if !fromCache {
		must(fmt.Errorf("expected predicted orders query to be served from cache"))
	}
	stats := client.Stats()
	fmt.Printf("3. Orders query returned (%d, %q), from_cache=%t\n", orderID, item, fromCache)
	fmt.Printf("4. Metrics: attempts=%d hits=%d wasted=%d cache_entries=%d cache_bytes=%d\n",
		stats.PrefetchAttempts,
		stats.PrefetchHits,
		stats.PrefetchWasted,
		stats.CacheEntries,
		stats.CacheBytes,
	)
	fmt.Println("DEMO PASS: a learned transition executed on PostgreSQL in the background and served the next query from cache")
}

func resetFixture(ctx context.Context, db *sql.DB) error {
	statements := []string{
		"drop table if exists demo_orders",
		"drop table if exists demo_users",
		"create table demo_users (id bigint primary key, name text not null)",
		"create table demo_orders (id bigint primary key, user_id bigint not null references demo_users(id), item text not null)",
		"insert into demo_users values (1, 'Ada'), (2, 'Grace'), (99, 'Demo User')",
		"insert into demo_orders values (10, 1, 'Compiler'), (20, 2, 'COBOL'), (990, 99, 'Predictive Cache')",
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func runUserQuery(ctx context.Context, client *predictivecache.Client, userID int) {
	rows, err := client.QueryContext(ctx, userQuery, userID)
	must(err)
	defer rows.Close()
	if !rows.Next() {
		must(fmt.Errorf("user %d was not found", userID))
	}
	var id int64
	var name string
	must(rows.Scan(&id, &name))
	must(rows.Err())
}

func runOrdersQuery(ctx context.Context, client *predictivecache.Client, userID int) (bool, int64, string) {
	rows, err := client.QueryContext(ctx, ordersQuery, userID)
	must(err)
	defer rows.Close()
	if !rows.Next() {
		must(fmt.Errorf("orders for user %d were not found", userID))
	}
	var id int64
	var item string
	must(rows.Scan(&id, &item))
	if rows.Next() {
		must(fmt.Errorf("demo fixture expected one order for user %d", userID))
	}
	must(rows.Err())
	return rows.FromCache(), id, item
}

func waitFor(timeout time.Duration, condition func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("timed out after %s", timeout)
}

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "demo failed: %v\n", err)
		os.Exit(1)
	}
}
