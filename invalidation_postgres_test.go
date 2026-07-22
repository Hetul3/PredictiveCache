//go:build cgo

package predictivecache

import (
	"context"
	"testing"
	"time"
)

func TestWriteInvalidatesRelatedCacheWithoutClearingUnrelatedTables(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	usersQuery := "select id, name from users where id = $1"
	ordersQuery := "select id, name from orders where id = $1"
	runAndClose(t, client, usersQuery, 42, false)
	runAndClose(t, client, ordersQuery, 42, false)
	runAndClose(t, client, usersQuery, 42, true)
	runAndClose(t, client, ordersQuery, 42, true)

	if _, err := client.ExecContext(context.Background(), "update users set name = $1 where id = $2", "changed", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}

	runAndClose(t, client, usersQuery, 42, false)
	runAndClose(t, client, ordersQuery, 42, true)

	stats := client.Stats()
	if stats.TableVersionInvalidations != 1 {
		t.Fatalf("TableVersionInvalidations = %d, want 1", stats.TableVersionInvalidations)
	}
	if stats.FullCacheInvalidations != 0 {
		t.Fatalf("FullCacheInvalidations = %d, want 0", stats.FullCacheInvalidations)
	}
	if stats.CacheStaleMisses == 0 {
		t.Fatal("CacheStaleMisses should record the invalidated users lookup")
	}
}

func TestWriteInvalidatesJoinWhenAnyReferencedTableChanges(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	query := "select u.id, o.name from users u join orders o on o.user_id = u.id where u.id = $1"
	runAndClose(t, client, query, 42, false)
	runAndClose(t, client, query, 42, true)

	if _, err := client.ExecContext(context.Background(), "update orders set name = $1 where id = $2", "changed", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	runAndClose(t, client, query, 42, false)
}

func TestInvalidateTablesSupportsExternalWriteHooks(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	query := "select id, name from users where id = $1"
	runAndClose(t, client, query, 42, false)
	runAndClose(t, client, query, 42, true)

	if err := client.InvalidateTables("users"); err != nil {
		t.Fatalf("InvalidateTables returned error: %v", err)
	}
	runAndClose(t, client, query, 42, false)
}

func TestForegroundQueryStartedBeforeWriteCannotPopulateCurrentVersion(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeQueryDelay("version_race_users", 80*time.Millisecond)
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	query := "select id, name from version_race_users where id = $1"
	done := make(chan error, 1)
	go func() {
		rows, queryErr := client.QueryContext(context.Background(), query, 42)
		if queryErr == nil {
			closeRowsConcurrent(t, rows)
		}
		done <- queryErr
	}()
	time.Sleep(15 * time.Millisecond)
	if _, err := client.ExecContext(context.Background(), "update version_race_users set name = $1 where id = $2", "changed", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}

	runAndClose(t, client, query, 42, false)
}

func TestUnrelatedWriteDoesNotInvalidateInFlightPrefetch(t *testing.T) {
	client := newPrefetchTestClient(t)
	const (
		source = "select id, name from scoped_source where id = $1"
		target = "select id, name from scoped_target where source_id = $1"
		route  = "GET /scoped/:id"
	)
	trainPrefetchSequence(t, client, route, source, target, 8)
	setFakeQueryDelay("scoped_target", 80*time.Millisecond)
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "scoped-trigger")
	ctx = WithRoute(ctx, route)
	runQuery(t, client, ctx, source, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchAttempts > baseline.PrefetchAttempts
	})
	if _, err := client.ExecContext(context.Background(), "update unrelated_table set name = $1 where id = $2", "changed", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	waitForPrefetchIdle(t, client)

	rows, err := client.QueryContext(ctx, target, 42)
	if err != nil {
		t.Fatalf("target QueryContext returned error: %v", err)
	}
	if !rows.FromCache() {
		t.Fatal("unrelated write must not invalidate prefetched target")
	}
	closeRows(t, rows)
}

func TestQueryContextDataModifyingCTEInvalidatesWriteTarget(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	usersQuery := "select id, name from users where id = $1"
	runAndClose(t, client, usersQuery, 42, false)
	runAndClose(t, client, usersQuery, 42, true)

	rows, err := client.QueryContext(
		context.Background(),
		"with changed as (update users set name = $1 where id = $2 returning id) select id, id::text from changed",
		"changed",
		42,
	)
	if err != nil {
		t.Fatalf("data-modifying QueryContext returned error: %v", err)
	}
	closeRows(t, rows)

	runAndClose(t, client, usersQuery, 42, false)
}

func runAndClose(t *testing.T, client *Client, query string, arg any, wantCache bool) {
	t.Helper()
	rows, err := client.QueryContext(context.Background(), query, arg)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache = %v, want %v for %q", rows.FromCache(), wantCache, query)
	}
	closeRows(t, rows)
}
