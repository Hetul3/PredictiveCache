package predictivecache

import (
	"context"
	"database/sql/driver"
	"strconv"
	"testing"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestQueryContextCachesRepeatedIdenticalSelect(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	firstRows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("first QueryContext returned error: %v", err)
	}
	if firstRows.FromCache() {
		t.Fatal("first query should not be from cache")
	}
	closeRows(t, firstRows)

	secondRows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("second QueryContext returned error: %v", err)
	}
	if !secondRows.FromCache() {
		t.Fatal("second identical query should be served from cache")
	}
	closeRows(t, secondRows)

	if got := fakeQueryCount(); got != 1 {
		t.Fatalf("database query count = %d, want 1 after cache hit", got)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.CacheHits == 1 && stats.CacheMisses == 1
	})
	stats := client.Stats()
	if stats.CacheHits != 1 {
		t.Fatalf("CacheHits = %d, want 1", stats.CacheHits)
	}
	if stats.CacheMisses != 1 {
		t.Fatalf("CacheMisses = %d, want 1", stats.CacheMisses)
	}
	if stats.CacheEntries != 1 {
		t.Fatalf("CacheEntries = %d, want 1", stats.CacheEntries)
	}
}

func TestCacheKeyIncludesNormalizedArgsSoDifferentIDsDoNotCollide(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	setFakeRowsForArg("7", [][]any{{int64(7), "Grace"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertUserRow(t, client, 42, "Ada", false)
	assertUserRow(t, client, 7, "Grace", false)
	assertUserRow(t, client, 42, "Ada", true)
	assertUserRow(t, client, 7, "Grace", true)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 because two distinct args should miss independently", got)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.CacheHits == 2 && stats.CacheMisses == 2
	})
	stats := client.Stats()
	if stats.CacheHits != 2 {
		t.Fatalf("CacheHits = %d, want 2", stats.CacheHits)
	}
	if stats.CacheMisses != 2 {
		t.Fatalf("CacheMisses = %d, want 2", stats.CacheMisses)
	}
}

func TestCacheKeyDistinguishesDifferentArgumentTypesWithSameText(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	query := "select id, name from typed_values where value = $1"
	intRows, err := client.QueryContext(context.Background(), query, 1)
	if err != nil {
		t.Fatalf("integer QueryContext returned error: %v", err)
	}
	closeRows(t, intRows)

	stringRows, err := client.QueryContext(context.Background(), query, "1")
	if err != nil {
		t.Fatalf("string QueryContext returned error: %v", err)
	}
	if stringRows.FromCache() {
		t.Fatal("string argument must not collide with cached integer argument")
	}
	closeRows(t, stringRows)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 for distinct argument types", got)
	}
}

func TestCacheKeyIncludesRawLiteralValuesWhenQueryDoesNotUseArgs(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForQuery("where id = 42", [][]any{{int64(42), "Ada"}})
	setFakeRowsForQuery("where id = 7", [][]any{{int64(7), "Grace"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertLiteralUserRow(t, client, 42, "Ada", false)
	assertLiteralUserRow(t, client, 7, "Grace", false)
	assertLiteralUserRow(t, client, 42, "Ada", true)
	assertLiteralUserRow(t, client, 7, "Grace", true)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 because literal values should miss independently", got)
	}
}

func TestCachedByteSlicesCannotBeMutatedThroughAnyDestination(t *testing.T) {
	cache := newResultCache(time.Minute, 1024, 1024, 10)
	key := core.NewCacheKey(1, nil)
	if !cache.set(key, []string{"payload"}, [][]driver.Value{{[]byte("original")}}, time.Now()) {
		t.Fatal("cache set returned false")
	}

	first, ok := cache.get(key, time.Now())
	if !ok {
		t.Fatal("first cache get returned false")
	}
	firstRows := &Rows{source: &cachedRowsSource{result: first}}
	if !firstRows.Next() {
		t.Fatal("expected first cached row")
	}
	var firstValue any
	if err := firstRows.Scan(&firstValue); err != nil {
		t.Fatalf("first Scan returned error: %v", err)
	}
	firstValue.([]byte)[0] = 'X'

	second, ok := cache.get(key, time.Now())
	if !ok {
		t.Fatal("second cache get returned false")
	}
	secondRows := &Rows{source: &cachedRowsSource{result: second}}
	if !secondRows.Next() {
		t.Fatal("expected second cached row")
	}
	var secondValue any
	if err := secondRows.Scan(&secondValue); err != nil {
		t.Fatalf("second Scan returned error: %v", err)
	}
	if got := string(secondValue.([]byte)); got != "original" {
		t.Fatalf("cached bytes = %q, want %q after caller mutation", got, "original")
	}
}

func TestExecContextClearsExactCacheOnWrite(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertUserRow(t, client, 42, "Ada", false)
	assertUserRow(t, client, 42, "Ada", true)
	if _, err := client.ExecContext(context.Background(), "update users set name = $1 where id = $2", "Ada Lovelace", 42); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	assertUserRow(t, client, 42, "Ada", false)

	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.CacheInvalidations == 1
	})
	stats := client.Stats()
	if stats.CacheInvalidations != 1 {
		t.Fatalf("CacheInvalidations = %d, want 1", stats.CacheInvalidations)
	}
	if stats.CacheEntries != 1 {
		t.Fatalf("CacheEntries = %d, want 1 after repopulating cache", stats.CacheEntries)
	}
}

func TestExecContextUtilityStatementConservativelyClearsCache(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	assertUserRow(t, client, 42, "Ada", false)
	assertUserRow(t, client, 42, "Ada", true)
	if _, err := client.ExecContext(context.Background(), "truncate table users"); err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	assertUserRow(t, client, 42, "Ada", false)
	if client.Stats().FullCacheInvalidations == 0 {
		t.Fatal("utility ExecContext should record full-cache invalidation")
	}
}

func TestOversizedResultsAreNotCached(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024), WithMaxCacheEntryBytes(4))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertUserRow(t, client, 42, "Ada", false)
	assertUserRow(t, client, 42, "Ada", false)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 because oversized result should not be cached", got)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.CacheRejected == 2
	})
	stats := client.Stats()
	if stats.CacheEntries != 0 {
		t.Fatalf("CacheEntries = %d, want 0", stats.CacheEntries)
	}
	if stats.CacheRejected != 2 {
		t.Fatalf("CacheRejected = %d, want 2", stats.CacheRejected)
	}
}

func TestExpiredCacheEntryIsTreatedAsMiss(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(5*time.Millisecond), WithMaxCacheBytes(1024*1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertUserRow(t, client, 42, "Ada", false)
	assertUserRow(t, client, 42, "Ada", true)
	time.Sleep(20 * time.Millisecond)
	assertUserRow(t, client, 42, "Ada", false)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 after TTL expiry", got)
	}
}

func TestResultsOverMaxRowsAreNotCached(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}, {int64(43), "Grace"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute), WithMaxCacheBytes(1024*1024), WithMaxCacheRows(1))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	assertTwoUserRows(t, client, 42, false)
	assertTwoUserRows(t, client, 42, false)

	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want 2 because over-row-limit result should not be cached", got)
	}
}

func assertUserRow(t *testing.T, client *Client, userID int, wantName string, wantCache bool) {
	t.Helper()
	rows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", userID)
	if err != nil {
		t.Fatalf("QueryContext(%d) returned error: %v", userID, err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache for user %d = %v, want %v", userID, rows.FromCache(), wantCache)
	}
	if !rows.Next() {
		t.Fatalf("expected row for user %d", userID)
	}
	var gotID int64
	var gotName string
	if err := rows.Scan(&gotID, &gotName); err != nil {
		t.Fatalf("Scan returned error: %v", err)
	}
	if gotID != int64(userID) {
		t.Fatalf("id = %d, want %d", gotID, userID)
	}
	if gotName != wantName {
		t.Fatalf("name = %q, want %q", gotName, wantName)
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

func assertLiteralUserRow(t *testing.T, client *Client, userID int, wantName string, wantCache bool) {
	t.Helper()
	rows, err := client.QueryContext(context.Background(), "select id, name from users where id = "+strconv.Itoa(userID))
	if err != nil {
		t.Fatalf("literal QueryContext(%d) returned error: %v", userID, err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache for literal user %d = %v, want %v", userID, rows.FromCache(), wantCache)
	}
	if !rows.Next() {
		t.Fatalf("expected literal row for user %d", userID)
	}
	var gotID int64
	var gotName string
	if err := rows.Scan(&gotID, &gotName); err != nil {
		t.Fatalf("Scan returned error: %v", err)
	}
	if gotID != int64(userID) || gotName != wantName {
		t.Fatalf("row = (%d, %q), want (%d, %q)", gotID, gotName, userID, wantName)
	}
	if rows.Next() {
		t.Fatal("expected exactly one row")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
}

func assertTwoUserRows(t *testing.T, client *Client, userID int, wantCache bool) {
	t.Helper()
	rows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", userID)
	if err != nil {
		t.Fatalf("QueryContext(%d) returned error: %v", userID, err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache for multi-row user %d = %v, want %v", userID, rows.FromCache(), wantCache)
	}
	count := 0
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatalf("Scan returned error: %v", err)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("row count = %d, want 2", count)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
}
