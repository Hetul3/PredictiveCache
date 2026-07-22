//go:build cgo

package predictivecache

import (
	"context"
	"testing"
)

func TestValidUtilitySQLIsObservedButDoesNotTrainPredictor(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(16))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	rows, err := client.QueryContext(context.Background(), "explain select id, name from users where id = 1")
	if err != nil {
		t.Fatalf("utility QueryContext returned error: %v", err)
	}
	closeRows(t, rows)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 1
	})

	stats := client.Stats()
	if stats.ParseErrors != 0 {
		t.Fatalf("ParseErrors = %d, want 0", stats.ParseErrors)
	}
	if stats.TemplatesTotal != 1 {
		t.Fatalf("TemplatesTotal = %d, want 1", stats.TemplatesTotal)
	}
	if stats.TransitionContextsTotal != 0 {
		t.Fatalf("TransitionContextsTotal = %d, want 0 for utility SQL", stats.TransitionContextsTotal)
	}
}
