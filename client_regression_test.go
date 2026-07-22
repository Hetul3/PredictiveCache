package predictivecache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRowsAreNotCachedWhenCallerAdvancesWithoutScanning(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	setFakeRowsForArg("42", [][]any{{int64(42), "Ada"}})
	client, err := Wrap(db, DialectPostgres, WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	rows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	if !rows.Next() {
		t.Fatal("expected a row")
	}
	if rows.Next() {
		t.Fatal("expected exactly one row")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	rows, err = client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("second QueryContext returned error: %v", err)
	}
	if rows.FromCache() {
		t.Fatal("unscanned live rows must not be admitted to cache")
	}
	closeRows(t, rows)
}

func TestConcurrentCloseAndQueriesDoNotPanic(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(1024))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}

	var wg sync.WaitGroup
	for worker := 0; worker < 20; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				rows, queryErr := client.QueryContext(
					context.Background(),
					"select id, name from close_race where id = $1",
					worker*100+i,
				)
				if queryErr != nil {
					if !errors.Is(queryErr, ErrClientClosed) {
						t.Errorf("QueryContext error = %v, want ErrClientClosed", queryErr)
					}
					return
				}
				closeRowsConcurrent(t, rows)
			}
		}(worker)
	}
	time.Sleep(time.Millisecond)
	if err := client.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	wg.Wait()
}

func closeRowsConcurrent(t *testing.T, rows *Rows) {
	t.Helper()
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Errorf("Scan returned error: %v", err)
			return
		}
	}
	if err := rows.Close(); err != nil {
		t.Errorf("Close returned error: %v", err)
	}
}
