//go:build !cgo

package predictivecache

import (
	"context"
	"testing"
	"time"
)

func TestNoCGOExternalTableInvalidationFallsBackToFullClear(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	usersQuery := "select id, name from users where id = $1"
	ordersQuery := "select id, name from orders where id = $1"
	runAndCloseFallback(t, client, usersQuery, false)
	runAndCloseFallback(t, client, ordersQuery, false)
	runAndCloseFallback(t, client, ordersQuery, true)

	if err := client.InvalidateTables("users"); err != nil {
		t.Fatalf("InvalidateTables returned error: %v", err)
	}
	runAndCloseFallback(t, client, ordersQuery, false)
}

func runAndCloseFallback(t *testing.T, client *Client, query string, wantCache bool) {
	t.Helper()
	rows, err := client.QueryContext(context.Background(), query, 42)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	if rows.FromCache() != wantCache {
		t.Fatalf("FromCache = %v, want %v", rows.FromCache(), wantCache)
	}
	closeRows(t, rows)
}
