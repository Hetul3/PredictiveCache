//go:build integration

package predictivecache

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Hetul3/PredictiveCache/internal/parser"
)

func TestPostgresMilestonesOneThroughFour(t *testing.T) {
	dsn := os.Getenv("PCACHE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("PCACHE_TEST_DATABASE_URL is not set")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open pgx returned error: %v", err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("Postgres ping failed: %v", err)
	}
	resetPostgresFixture(t, db)

	t.Run("milestone 1 Open uses the registered pgx database sql driver", func(t *testing.T) {
		opened, err := Open("pgx", dsn, WithMaxCacheEntryBytes(1))
		if err != nil {
			t.Fatalf("Open pgx returned error: %v", err)
		}
		defer opened.Close()
		rows, err := opened.QueryContext(ctx, "select id, name from pc_users where id = $1", 1)
		if err != nil {
			t.Fatalf("opened client QueryContext returned error: %v", err)
		}
		assertPostgresUserRows(t, rows, 1, "Ada", false)
	})

	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(4096),
		WithCacheTTL(time.Minute),
		WithMaxCacheBytes(8*1024*1024),
		WithBindingMinTrials(3),
		WithBindingConfidenceThreshold(0.80),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	t.Run("milestone 1 executes and registers real Postgres queries", func(t *testing.T) {
		rows, err := client.QueryContext(ctx, "select id, name from pc_users where id = $1", 1)
		if err != nil {
			t.Fatalf("QueryContext returned error: %v", err)
		}
		assertPostgresUserRows(t, rows, 1, "Ada", false)
		waitForStats(t, client, func(stats StatsSnapshot) bool {
			return stats.QueriesTotal >= 1 && stats.TemplatesTotal >= 1
		})
	})

	t.Run("milestone 2 caches exact rows and invalidates after write", func(t *testing.T) {
		rows, err := client.QueryContext(ctx, "select id, name from pc_users where id = $1", 2)
		if err != nil {
			t.Fatalf("first QueryContext returned error: %v", err)
		}
		assertPostgresUserRows(t, rows, 2, "Grace", false)

		rows, err = client.QueryContext(ctx, "select id, name from pc_users where id = $1", 2)
		if err != nil {
			t.Fatalf("cached QueryContext returned error: %v", err)
		}
		assertPostgresUserRows(t, rows, 2, "Grace", true)

		if _, err := client.ExecContext(ctx, "update pc_users set name = $1 where id = $2", "Grace Hopper", 2); err != nil {
			t.Fatalf("ExecContext returned error: %v", err)
		}
		rows, err = client.QueryContext(ctx, "select id, name from pc_users where id = $1", 2)
		if err != nil {
			t.Fatalf("post-write QueryContext returned error: %v", err)
		}
		assertPostgresUserRows(t, rows, 2, "Grace Hopper", false)
	})

	t.Run("milestones 3 and 4 learn transitions and bind predicted args", func(t *testing.T) {
		const route = "GET /pc_users/:id"
		for i := 0; i < 8; i++ {
			userID := (i % 2) + 1
			sessionCtx := WithSessionID(ctx, fmt.Sprintf("postgres-train-%d", i))
			sessionCtx = WithRoute(sessionCtx, route)
			runPostgresQuery(t, client, sessionCtx, "select id, name from pc_users where id = $1", userID)
			runPostgresQuery(t, client, sessionCtx, "select id, item from pc_orders where user_id = $1 order by id", userID)
		}
		waitForStats(t, client, func(stats StatsSnapshot) bool {
			return stats.BindingRulesTotal > 0 && stats.PredictionsEvaluated > 0
		})

		explainCtx := WithSessionID(ctx, "postgres-explain")
		explainCtx = WithRoute(explainCtx, route)
		explain, err := client.Explain(explainCtx, "select id, name from pc_users where id = $1", 1)
		if err != nil {
			t.Fatalf("Explain returned error: %v", err)
		}
		if len(explain.PredictionCandidates) == 0 {
			t.Fatal("expected learned prediction candidate")
		}
		if len(explain.BindingCandidates) == 0 {
			t.Fatal("expected learned binding candidate")
		}
		binding := explain.BindingCandidates[0]
		if !binding.Executable {
			t.Fatalf("binding was not executable: %s", binding.RejectionReason)
		}
		if len(binding.Args) != 1 || binding.Args[0].Value != "1" {
			t.Fatalf("binding args = %+v, want user_id=1", binding.Args)
		}

		executableArgs := make([]any, len(binding.Args))
		for i := range binding.Args {
			executableArgs[i] = binding.Args[i].Value
		}
		rows, err := db.QueryContext(ctx, binding.SQL, executableArgs...)
		if err != nil {
			t.Fatalf("executing generated binding SQL through pgx failed: %v", err)
		}
		defer rows.Close()
		orderCount := 0
		for rows.Next() {
			var id int64
			var item string
			if err := rows.Scan(&id, &item); err != nil {
				t.Fatalf("scanning generated binding SQL result failed: %v", err)
			}
			orderCount++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("generated binding SQL rows failed: %v", err)
		}
		if orderCount == 0 {
			t.Fatal("generated binding SQL returned no Postgres rows")
		}
	})

	t.Run("milestone 5 executes predictive prefetch against Postgres", func(t *testing.T) {
		prefetchClient, err := Wrap(
			db,
			DialectPostgres,
			WithEventChannelSize(4096),
			WithCacheTTL(time.Minute),
			WithMaxCacheBytes(8*1024*1024),
			WithBindingMinTrials(3),
			WithBindingConfidenceThreshold(0.80),
			WithPredictionConfidenceThreshold(0.60),
			WithMaxPredictionCandidates(1),
			WithMinEventsBeforePrefetch(0),
			WithPrefetchEnabled(true),
			WithPrefetchConcurrency(2),
			WithPrefetchMaxQPS(1000),
			WithPrefetchTimeout(time.Second),
		)
		if err != nil {
			t.Fatalf("Wrap prefetch client returned error: %v", err)
		}
		defer prefetchClient.Close()

		const route = "GET /pc_prefetch_users/:id"
		for i := 0; i < 8; i++ {
			userID := (i % 2) + 1
			sessionCtx := WithSessionID(ctx, fmt.Sprintf("postgres-prefetch-train-%d", i))
			sessionCtx = WithRoute(sessionCtx, route)
			runPostgresQuery(t, prefetchClient, sessionCtx, "select id, name from pc_users where id = $1", userID)
			runPostgresQuery(t, prefetchClient, sessionCtx, "select id, item from pc_orders where user_id = $1 order by id limit 10", userID)
		}
		waitForStats(t, prefetchClient, func(stats StatsSnapshot) bool {
			return stats.BindingRulesTotal > 0 && stats.PredictionsEvaluated > 0
		})
		waitForPrefetchIdle(t, prefetchClient)
		baseline := prefetchClient.Stats()

		triggerCtx := WithSessionID(ctx, "postgres-prefetch-trigger")
		triggerCtx = WithRoute(triggerCtx, route)
		runPostgresQuery(t, prefetchClient, triggerCtx, "select id, name from pc_users where id = $1", 99)
		waitForStats(t, prefetchClient, func(stats StatsSnapshot) bool {
			return stats.PrefetchAttempts > baseline.PrefetchAttempts
		})
		waitForPrefetchIdle(t, prefetchClient)

		rows, err := prefetchClient.QueryContext(triggerCtx, "select id, item from pc_orders where user_id = $1 order by id limit 10", 99)
		if err != nil {
			t.Fatalf("prefetched QueryContext returned error: %v", err)
		}
		if !rows.FromCache() {
			t.Fatal("predicted Postgres query should be served from prefetched cache")
		}
		if !rows.Next() {
			t.Fatal("expected prefetched Postgres order row")
		}
		var orderID int64
		var item string
		if err := rows.Scan(&orderID, &item); err != nil {
			t.Fatalf("scanning prefetched Postgres row failed: %v", err)
		}
		if orderID != 990 || item != "Predictive Cache" {
			t.Fatalf("prefetched row = (%d, %q), want (990, %q)", orderID, item, "Predictive Cache")
		}
		if rows.Next() {
			t.Fatal("expected exactly one prefetched order row")
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("closing prefetched rows failed: %v", err)
		}
		waitForStats(t, prefetchClient, func(stats StatsSnapshot) bool {
			return stats.PrefetchHits > baseline.PrefetchHits
		})
	})

	t.Run("milestone 6 invalidates only dependent Postgres tables", func(t *testing.T) {
		versionedClient, err := Wrap(
			db,
			DialectPostgres,
			WithCacheTTL(time.Minute),
			WithMaxCacheBytes(8*1024*1024),
		)
		if err != nil {
			t.Fatalf("Wrap versioned client returned error: %v", err)
		}
		defer versionedClient.Close()

		userQuery := "select id, name from pc_users where id = $1"
		ordersQuery := "select id, item from pc_orders where user_id = $1 order by id"
		assertPostgresCacheState(t, versionedClient, ctx, userQuery, false, 1)
		assertPostgresCacheState(t, versionedClient, ctx, ordersQuery, false, 1)
		assertPostgresCacheState(t, versionedClient, ctx, userQuery, true, 1)
		assertPostgresCacheState(t, versionedClient, ctx, ordersQuery, true, 1)

		if _, err := versionedClient.ExecContext(ctx, "update pc_users set name = name where id = $1", 1); err != nil {
			t.Fatalf("users ExecContext returned error: %v", err)
		}
		assertPostgresCacheState(t, versionedClient, ctx, userQuery, false, 1)
		assertPostgresCacheState(t, versionedClient, ctx, ordersQuery, true, 1)

		joinQuery := `select u.id, o.item
			from pc_users u join pc_orders o on o.user_id = u.id
			where u.id = $1 order by o.id`
		assertPostgresCacheState(t, versionedClient, ctx, joinQuery, false, 1)
		assertPostgresCacheState(t, versionedClient, ctx, joinQuery, true, 1)
		if _, err := versionedClient.ExecContext(ctx, "update pc_orders set item = item where id = $1", 10); err != nil {
			t.Fatalf("orders ExecContext returned error: %v", err)
		}
		assertPostgresCacheState(t, versionedClient, ctx, joinQuery, false, 1)

		assertPostgresCacheState(
			t,
			versionedClient,
			ctx,
			"update pc_users set name = name where id = $1 returning id, name",
			false,
			1,
		)
		assertPostgresCacheState(t, versionedClient, ctx, userQuery, false, 1)

		stats := versionedClient.Stats()
		if stats.TableVersionInvalidations != 3 {
			t.Fatalf("TableVersionInvalidations = %d, want 3", stats.TableVersionInvalidations)
		}
		if stats.FullCacheInvalidations != 0 {
			t.Fatalf("FullCacheInvalidations = %d, want 0", stats.FullCacheInvalidations)
		}
	})

	t.Run("milestone 7 structurally borrows and executes a cold transition", func(t *testing.T) {
		structuralClient, err := Wrap(
			db,
			DialectPostgres,
			WithEventChannelSize(4096),
			WithCacheTTL(time.Minute),
			WithMaxCacheBytes(8*1024*1024),
			WithBindingMinTrials(3),
			WithBindingConfidenceThreshold(0.80),
			WithPredictionConfidenceThreshold(0.60),
			WithStructuralFallbackEnabled(true),
			WithStructuralMinSimilarity(0.50),
			WithStructuralColdStartPenalty(0.40),
			WithStructuralPrefetchConfidence(0.20),
			WithMaxPredictionCandidates(1),
			WithMinEventsBeforePrefetch(0),
			WithPrefetchEnabled(true),
			WithPrefetchConcurrency(2),
			WithPrefetchMaxQPS(1000),
			WithPrefetchTimeout(time.Second),
		)
		if err != nil {
			t.Fatalf("Wrap structural client returned error: %v", err)
		}
		defer structuralClient.Close()

		const (
			knownSource = "select id, name from pc_users where id = $1"
			coldSource  = "select id, name from pc_users where id = $1 order by id"
			target      = "select id, item from pc_orders where user_id = $1 order by id limit 10"
			route       = "GET /pc_structural_users/:id"
		)
		for i := 0; i < 8; i++ {
			userID := (i % 2) + 1
			sessionCtx := WithSessionID(ctx, fmt.Sprintf("postgres-structural-train-%d", i))
			sessionCtx = WithRoute(sessionCtx, route)
			runPostgresQuery(t, structuralClient, sessionCtx, knownSource, userID)
			runPostgresQuery(t, structuralClient, sessionCtx, target, userID)
		}
		waitForStats(t, structuralClient, func(stats StatsSnapshot) bool {
			return stats.BindingRulesTotal > 0 && stats.PredictionsEvaluated > 0
		})
		waitForPrefetchIdle(t, structuralClient)
		baseline := structuralClient.Stats()

		triggerCtx := WithSessionID(ctx, "postgres-structural-cold")
		triggerCtx = WithRoute(triggerCtx, route)
		triggerCtx = WithBindValue(triggerCtx, "user_id", 99)
		runPostgresQuery(t, structuralClient, triggerCtx, coldSource, 99)
		waitForStats(t, structuralClient, func(stats StatsSnapshot) bool {
			return stats.StructuralFallbackAccepted > baseline.StructuralFallbackAccepted &&
				stats.PrefetchCompleted > baseline.PrefetchCompleted
		})
		waitForPrefetchIdle(t, structuralClient)

		rows, err := structuralClient.QueryContext(triggerCtx, target, 99)
		if err != nil {
			t.Fatalf("structurally prefetched QueryContext returned error: %v", err)
		}
		if !rows.FromCache() {
			t.Fatal("structurally predicted PostgreSQL query should be served from cache")
		}
		if !rows.Next() {
			t.Fatal("expected structurally prefetched PostgreSQL row")
		}
		var orderID int64
		var item string
		if err := rows.Scan(&orderID, &item); err != nil {
			t.Fatalf("scanning structurally prefetched row failed: %v", err)
		}
		if orderID != 990 || item != "Predictive Cache" {
			t.Fatalf("structurally prefetched row = (%d, %q)", orderID, item)
		}
		if rows.Next() {
			t.Fatal("expected exactly one structurally prefetched row")
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("closing structurally prefetched rows failed: %v", err)
		}
		waitForStats(t, structuralClient, func(stats StatsSnapshot) bool {
			return stats.PrefetchHits > baseline.PrefetchHits &&
				stats.StructuralFallbackEvaluated > baseline.StructuralFallbackEvaluated
		})
	})

	t.Run("milestone 8 restores learned prefetch behavior after restart", func(t *testing.T) {
		logDir := t.TempDir()
		options := []Option{
			WithEventChannelSize(4096),
			WithCacheTTL(time.Minute),
			WithMaxCacheBytes(8 * 1024 * 1024),
			WithBindingMinTrials(3),
			WithBindingConfidenceThreshold(0.80),
			WithPredictionConfidenceThreshold(0.60),
			WithMaxPredictionCandidates(1),
			WithMinEventsBeforePrefetch(0),
			WithPrefetchEnabled(true),
			WithPrefetchConcurrency(2),
			WithPrefetchMaxQPS(1000),
			WithPrefetchTimeout(time.Second),
			WithLogDir(logDir),
			WithPersistRawSQL(true),
		}
		first, err := Wrap(db, DialectPostgres, options...)
		if err != nil {
			t.Fatalf("Wrap first persistent client returned error: %v", err)
		}
		const (
			source = "select id, name from pc_users where id = $1"
			target = "select id, item from pc_orders where user_id = $1 order by id limit 10"
			route  = "GET /pc_persisted_users/:id"
		)
		for i := 0; i < 8; i++ {
			userID := (i % 2) + 1
			sessionCtx := WithSessionID(ctx, fmt.Sprintf("postgres-persist-train-%d", i))
			sessionCtx = WithRoute(sessionCtx, route)
			runPostgresQuery(t, first, sessionCtx, source, userID)
			runPostgresQuery(t, first, sessionCtx, target, userID)
		}
		waitForStats(t, first, func(stats StatsSnapshot) bool {
			return stats.BindingRulesTotal > 0 && stats.PredictionsEvaluated > 0
		})
		if err := first.Close(); err != nil {
			t.Fatalf("closing first persistent client returned error: %v", err)
		}

		second, err := Wrap(db, DialectPostgres, options...)
		if err != nil {
			t.Fatalf("Wrap restored persistent client returned error: %v", err)
		}
		defer second.Close()
		if second.Stats().PersistenceLoads == 0 {
			t.Fatal("restored client did not load persisted state")
		}
		baseline := second.Stats()
		triggerCtx := WithSessionID(ctx, "postgres-persist-trigger")
		triggerCtx = WithRoute(triggerCtx, route)
		runPostgresQuery(t, second, triggerCtx, source, 99)
		waitForStats(t, second, func(stats StatsSnapshot) bool {
			return stats.PrefetchAttempts > baseline.PrefetchAttempts &&
				stats.PrefetchCompleted > baseline.PrefetchCompleted
		})
		waitForPrefetchIdle(t, second)

		rows, err := second.QueryContext(triggerCtx, target, 99)
		if err != nil {
			t.Fatalf("restored prefetch QueryContext returned error: %v", err)
		}
		if !rows.FromCache() {
			t.Fatal("persisted transition should prefetch target after restart")
		}
		if !rows.Next() {
			t.Fatal("expected persisted prefetch PostgreSQL row")
		}
		var orderID int64
		var item string
		if err := rows.Scan(&orderID, &item); err != nil {
			t.Fatalf("scanning persisted prefetch row failed: %v", err)
		}
		if orderID != 990 || item != "Predictive Cache" {
			t.Fatalf("persisted prefetch row = (%d, %q)", orderID, item)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("closing persisted prefetch rows failed: %v", err)
		}
	})
}

func TestPostgresAdvancedSyntaxExecutionCoverage(t *testing.T) {
	dsn := os.Getenv("PCACHE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("PCACHE_TEST_DATABASE_URL is not set")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open pgx returned error: %v", err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx returned error: %v", err)
	}
	defer tx.Rollback()

	setup := []string{
		`create temporary table syntax_nodes (id bigint primary key, parent_id bigint)`,
		`insert into syntax_nodes values (1, null), (2, 1), (3, 2)`,
		`create temporary table syntax_orders (
			id bigint primary key,
			user_id bigint,
			tenant_id bigint,
			status text,
			total numeric,
			created_at timestamptz default now()
		)`,
		`insert into syntax_orders (id, user_id, tenant_id, status, total)
			values (1, 10, 1, 'open', 12.5), (2, 10, 1, 'paid', 20), (3, 20, 1, 'paid', 30)`,
		`create temporary table syntax_documents (id bigint primary key, payload jsonb, tags text[])`,
		`insert into syntax_documents values (1, '{"name":"Ada"}', array['go','sql'])`,
		`create temporary table syntax_counters (
			tenant_id bigint,
			key text,
			value bigint,
			primary key (tenant_id, key)
		)`,
		`create temporary table syntax_staging_orders (id bigint primary key, status text)`,
		`insert into syntax_staging_orders values (1, 'paid')`,
		`create temporary table syntax_sessions (id bigint primary key, user_id bigint)`,
		`insert into syntax_sessions values (1, 10)`,
		`create temporary table syntax_users (id bigint primary key, disabled boolean)`,
		`insert into syntax_users values (10, true)`,
		`create temporary table syntax_inventory (sku text primary key, quantity bigint)`,
		`create temporary table syntax_incoming_inventory (sku text primary key, quantity bigint)`,
		`insert into syntax_inventory values ('A', 1)`,
		`insert into syntax_incoming_inventory values ('A', 5), ('B', 2)`,
	}
	for _, statement := range setup {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			t.Fatalf("setup statement failed: %v\nSQL: %s", err, statement)
		}
	}
	serverVersionNum := postgresServerVersionNum(t, tx)

	tests := []struct {
		name             string
		query            string
		args             []any
		minServerVersion int
	}{
		{
			name: "recursive cte",
			query: `WITH RECURSIVE tree AS (
				SELECT id, parent_id FROM syntax_nodes WHERE id = $1
				UNION ALL
				SELECT n.id, n.parent_id FROM syntax_nodes n JOIN tree t ON n.parent_id = t.id
			) SELECT * FROM tree ORDER BY id`,
			args: []any{1},
		},
		{
			name: "lateral aggregate window and filter",
			query: `SELECT u.user_id, recent.items,
				count(*) FILTER (WHERE u.status = 'paid') OVER (PARTITION BY u.user_id)
				FROM syntax_orders u
				LEFT JOIN LATERAL (
					SELECT array_agg(o.id ORDER BY o.created_at DESC) AS items
					FROM syntax_orders o WHERE o.user_id = u.user_id
				) recent ON true
				WHERE u.tenant_id = $1`,
			args: []any{1},
		},
		{
			name:  "json arrays casts and operators",
			query: `SELECT payload ->> 'name', tags @> ARRAY[$1]::text[] FROM syntax_documents WHERE payload @> $2::jsonb`,
			args:  []any{"go", `{"name":"Ada"}`},
		},
		{
			name: "insert on conflict returning",
			query: `INSERT INTO syntax_counters (tenant_id, key, value)
				VALUES ($1, $2, 1)
				ON CONFLICT (tenant_id, key)
				DO UPDATE SET value = syntax_counters.value + 1
				RETURNING value`,
			args: []any{1, "requests"},
		},
		{
			name: "update from returning",
			query: `UPDATE syntax_orders o SET status = s.status
				FROM syntax_staging_orders s
				WHERE o.id = s.id AND o.tenant_id = $1
				RETURNING o.id, o.status`,
			args: []any{1},
		},
		{
			name: "delete using returning",
			query: `DELETE FROM syntax_sessions s USING syntax_users u
				WHERE s.user_id = u.id AND u.disabled = true
				RETURNING s.id`,
		},
		{
			name:             "merge",
			minServerVersion: 150000,
			query: `MERGE INTO syntax_inventory i
				USING syntax_incoming_inventory n ON i.sku = n.sku
				WHEN MATCHED THEN UPDATE SET quantity = n.quantity
				WHEN NOT MATCHED THEN INSERT (sku, quantity) VALUES (n.sku, n.quantity)`,
		},
		{
			name:  "explain utility",
			query: `EXPLAIN (ANALYZE false, FORMAT JSON) SELECT * FROM syntax_orders WHERE tenant_id = $1`,
			args:  []any{1},
		},
	}

	sqlParser := parser.NewPostgresParser()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.minServerVersion > 0 && serverVersionNum < tt.minServerVersion {
				t.Skipf("PostgreSQL server_version_num = %d, need >= %d", serverVersionNum, tt.minServerVersion)
			}
			if _, err := sqlParser.Normalize(tt.query, tt.args); err != nil {
				t.Fatalf("parser rejected executable PostgreSQL syntax: %v", err)
			}
			rows, err := tx.QueryContext(ctx, tt.query, tt.args...)
			if err != nil {
				t.Fatalf("PostgreSQL execution failed: %v", err)
			}
			columns, err := rows.Columns()
			if err != nil {
				rows.Close()
				t.Fatalf("Columns returned error: %v", err)
			}
			dest := make([]any, len(columns))
			values := make([]any, len(columns))
			for i := range dest {
				dest[i] = &values[i]
			}
			for rows.Next() {
				if err := rows.Scan(dest...); err != nil {
					rows.Close()
					t.Fatalf("Scan returned error: %v", err)
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				t.Fatalf("Rows returned error: %v", err)
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("Close returned error: %v", err)
			}
		})
	}
}

func postgresServerVersionNum(t *testing.T, tx *sql.Tx) int {
	t.Helper()
	var version int
	if err := tx.QueryRow(`show server_version_num`).Scan(&version); err != nil {
		t.Fatalf("show server_version_num failed: %v", err)
	}
	return version
}

func resetPostgresFixture(t *testing.T, db *sql.DB) {
	t.Helper()
	statements := []string{
		`drop table if exists pc_orders`,
		`drop table if exists pc_users`,
		`create table pc_users (id bigint primary key, name text not null)`,
		`create table pc_orders (id bigint primary key, user_id bigint not null references pc_users(id), item text not null)`,
		`insert into pc_users (id, name) values (1, 'Ada'), (2, 'Grace'), (99, 'Demo User')`,
		`insert into pc_orders (id, user_id, item) values
			(10, 1, 'Compiler'), (11, 1, 'Notebook'), (20, 2, 'COBOL'), (990, 99, 'Predictive Cache')`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("fixture statement %q failed: %v", statement, err)
		}
	}
	t.Cleanup(func() {
		db.Exec(`drop table if exists pc_orders`)
		db.Exec(`drop table if exists pc_users`)
	})
}

func assertPostgresUserRows(t *testing.T, rows *Rows, wantID int64, wantName string, wantCache bool) {
	t.Helper()
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache = %v, want %v", rows.FromCache(), wantCache)
	}
	if !rows.Next() {
		t.Fatal("expected a Postgres row")
	}
	var id int64
	var name string
	if err := rows.Scan(&id, &name); err != nil {
		t.Fatalf("Scan returned error: %v", err)
	}
	if id != wantID || name != wantName {
		t.Fatalf("row = (%d, %q), want (%d, %q)", id, name, wantID, wantName)
	}
	if rows.Next() {
		t.Fatal("expected exactly one row")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Rows.Err returned error: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
}

func runPostgresQuery(t *testing.T, client *Client, ctx context.Context, query string, args ...any) {
	t.Helper()
	rows, err := client.QueryContext(ctx, query, args...)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns returned error: %v", err)
	}
	values := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			t.Fatalf("Scan returned error: %v", err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Rows.Err returned error: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
}

func assertPostgresCacheState(t *testing.T, client *Client, ctx context.Context, query string, wantCache bool, args ...any) {
	t.Helper()
	rows, err := client.QueryContext(ctx, query, args...)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache = %v, want %v for %q", rows.FromCache(), wantCache, query)
	}
	columns, err := rows.Columns()
	if err != nil {
		rows.Close()
		t.Fatalf("Columns returned error: %v", err)
	}
	values := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	count := 0
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			t.Fatalf("Scan returned error: %v", err)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatalf("Rows.Err returned error: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
	if count == 0 {
		t.Fatal("expected at least one PostgreSQL row")
	}
}
