//go:build cgo

package predictivecache

import (
	"context"
	"fmt"
	"testing"
)

func TestStructuralFallbackBorrowsTransitionForColdSimilarTemplate(t *testing.T) {
	client := newStructuralTestClient(t)
	const (
		knownSource = "select id, name from users where id = $1"
		coldSource  = "select id, name from users where id = $1 order by id"
		target      = "select id, name from orders where user_id = $1"
		route       = "GET /structural/users/:id"
	)
	for i := 0; i < 10; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("structural-train-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, knownSource, i+1)
		runQuery(t, client, ctx, target, i+1)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 20
	})

	explainCtx := WithSessionID(context.Background(), "structural-cold")
	explainCtx = WithRoute(explainCtx, route)
	explainCtx = WithBindValue(explainCtx, "user_id", 99)
	explain, err := client.Explain(explainCtx, coldSource, 99)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	if len(explain.PredictionCandidates) == 0 {
		t.Fatal("expected structural fallback prediction")
	}
	if explain.PredictionCandidates[0].Source != "structural_fallback" {
		t.Fatalf("prediction source = %q, want structural_fallback", explain.PredictionCandidates[0].Source)
	}
	if len(explain.StructuralNeighbors) == 0 {
		t.Fatal("expected explainable structural neighbors")
	}
	if len(explain.StructuralNeighbors[0].Overlap) == 0 {
		t.Fatal("expected structural feature overlap")
	}
	if len(explain.BindingCandidates) == 0 || !explain.BindingCandidates[0].Executable {
		t.Fatalf("fallback binding should remain executable: %+v", explain.BindingCandidates)
	}
}

func TestObservedTransitionAlwaysWinsOverStructuralFallback(t *testing.T) {
	client := newStructuralTestClient(t)
	const (
		knownSource  = "select id, name from users where id = $1"
		coldSource   = "select id, name from users where id = $1 order by id"
		borrowedNext = "select id, name from orders where user_id = $1"
		observedNext = "select id, name from profiles where user_id = $1"
		route        = "GET /structural/priority/:id"
	)
	for i := 0; i < 8; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("borrowed-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, knownSource, i+1)
		runQuery(t, client, ctx, borrowedNext, i+1)
	}
	for i := 0; i < 4; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("observed-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, client, ctx, coldSource, i+100)
		runQuery(t, client, ctx, observedNext, i+100)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 24
	})

	explain, err := client.Explain(WithRoute(context.Background(), route), coldSource, 999)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	if len(explain.PredictionCandidates) == 0 {
		t.Fatal("expected observed prediction")
	}
	if explain.PredictionCandidates[0].Source == "structural_fallback" {
		t.Fatal("structural fallback must not replace observed transition history")
	}
	observedMeta, err := client.Explain(context.Background(), observedNext, 999)
	if err != nil {
		t.Fatalf("Explain observed target returned error: %v", err)
	}
	if explain.PredictionCandidates[0].TemplateID != observedMeta.Template.ID {
		t.Fatalf("top prediction = %d, want observed target %d", explain.PredictionCandidates[0].TemplateID, observedMeta.Template.ID)
	}
}

func TestStructuralFallbackPrefetchesColdSimilarTemplateTransition(t *testing.T) {
	client := newPrefetchTestClientWithOptions(
		t,
		WithStructuralFallbackEnabled(true),
		WithStructuralMinSimilarity(0.50),
		WithStructuralColdStartPenalty(0.40),
		WithStructuralPrefetchConfidence(0.20),
	)
	const (
		knownSource = "select id, name from structural_users where id = $1"
		coldSource  = "select id, name from structural_users where id = $1 order by id"
		target      = "select id, name from structural_orders where user_id = $1"
		route       = "GET /structural/prefetch/:id"
	)
	trainPrefetchSequence(t, client, route, knownSource, target, 8)
	resetFakeQueryCount()
	baseline := client.Stats()

	ctx := WithSessionID(context.Background(), "structural-prefetch-cold")
	ctx = WithRoute(ctx, route)
	ctx = WithBindValue(ctx, "user_id", 42)
	runQuery(t, client, ctx, coldSource, 42)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.StructuralFallbackAccepted > baseline.StructuralFallbackAccepted &&
			stats.PrefetchCompleted > baseline.PrefetchCompleted
	})
	waitForPrefetchIdle(t, client)

	rows, err := client.QueryContext(ctx, target, 42)
	if err != nil {
		t.Fatalf("predicted QueryContext returned error: %v", err)
	}
	if !rows.FromCache() {
		t.Fatal("structurally borrowed transition should serve target from prefetched cache")
	}
	closeRows(t, rows)

	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PrefetchHits > baseline.PrefetchHits &&
			stats.StructuralFallbackEvaluated > baseline.StructuralFallbackEvaluated
	})
	if accuracy := client.Stats().StructuralFallbackAccuracyAt1; accuracy != 1 {
		t.Fatalf("structural fallback accuracy@1 = %.3f, want 1.000", accuracy)
	}
	if got := fakeQueryCount(); got != 2 {
		t.Fatalf("database query count = %d, want current query plus one background prefetch", got)
	}
}

func TestStructuralFallbackIsEnabledByDefaultWhenParserSupportsFeatures(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithMaxCacheEntryBytes(1))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	if !client.structuralEnabled {
		t.Fatal("structural fallback should be enabled by default in cgo builds")
	}
}

func newStructuralTestClient(t *testing.T) *Client {
	t.Helper()
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(4096),
		WithMaxCacheEntryBytes(1),
		WithStructuralFallbackEnabled(true),
		WithStructuralMinSimilarity(0.50),
		WithStructuralColdStartPenalty(0.40),
		WithMaxStructuralNeighbors(3),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}
