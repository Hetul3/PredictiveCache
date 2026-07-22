package predictivecache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestContextHelpersPreserveSessionRouteAndTenantValues(t *testing.T) {
	ctx := context.Background()
	ctx = WithSessionID(ctx, "session-42")
	ctx = WithRoute(ctx, "GET /users/:id")
	ctx = WithTenant(ctx, "tenant-a")

	meta := requestMetadataFromContext(ctx)
	if meta.SessionID != "session-42" {
		t.Fatalf("SessionID = %q, want session-42", meta.SessionID)
	}
	if meta.Route != "GET /users/:id" {
		t.Fatalf("Route = %q, want GET /users/:id", meta.Route)
	}
	if meta.Tenant != "tenant-a" {
		t.Fatalf("Tenant = %q, want tenant-a", meta.Tenant)
	}
}

func TestRepeatedSequenceProducesHighConfidenceNextTemplatePrediction(t *testing.T) {
	client := newPredictionTestClient(t)
	const (
		userQuery   = "select id, name from users where id = $1"
		ordersQuery = "select id, name from orders where user_id = $1"
	)

	for i := 0; i < 12; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("train-%02d", i))
		ctx = WithRoute(ctx, "GET /users/:id")
		runQuery(t, client, ctx, userQuery, i+1)
		runQuery(t, client, ctx, ordersQuery, i+1)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 24 && stats.PredictionsEvaluated > 0
	})

	explainCtx := WithSessionID(context.Background(), "explain-session")
	explainCtx = WithRoute(explainCtx, "GET /users/:id")
	explain, err := client.Explain(explainCtx, userQuery, 999)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	if len(explain.PredictionCandidates) == 0 {
		t.Fatal("expected a next-template prediction after repeated training")
	}
	best := explain.PredictionCandidates[0]
	ordersMeta, err := client.Explain(context.Background(), ordersQuery, 999)
	if err != nil {
		t.Fatalf("Explain orders template returned error: %v", err)
	}
	if best.TemplateID != ordersMeta.Template.ID {
		t.Fatalf("best template = %d, want orders template %d", best.TemplateID, ordersMeta.Template.ID)
	}
	if best.Confidence < 0.70 {
		t.Fatalf("best confidence = %.3f, want >= 0.70", best.Confidence)
	}
	if best.Source != "route_context" {
		t.Fatalf("prediction source = %q, want route_context", best.Source)
	}
}

func TestRouteConditioningSeparatesBranchingNextQueries(t *testing.T) {
	client := newPredictionTestClient(t)
	const (
		entityQuery  = "select id, name from entities where id = $1"
		ordersQuery  = "select id, name from orders where entity_id = $1"
		reviewsQuery = "select id, name from reviews where entity_id = $1"
	)

	for i := 0; i < 10; i++ {
		userCtx := WithSessionID(context.Background(), fmt.Sprintf("user-%02d", i))
		userCtx = WithRoute(userCtx, "GET /users/:id")
		runQuery(t, client, userCtx, entityQuery, i+1)
		runQuery(t, client, userCtx, ordersQuery, i+1)

		productCtx := WithSessionID(context.Background(), fmt.Sprintf("product-%02d", i))
		productCtx = WithRoute(productCtx, "GET /products/:id")
		runQuery(t, client, productCtx, entityQuery, i+100)
		runQuery(t, client, productCtx, reviewsQuery, i+100)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 40
	})

	ordersMeta, err := client.Explain(context.Background(), ordersQuery, 1)
	if err != nil {
		t.Fatalf("Explain orders returned error: %v", err)
	}
	reviewsMeta, err := client.Explain(context.Background(), reviewsQuery, 1)
	if err != nil {
		t.Fatalf("Explain reviews returned error: %v", err)
	}

	userExplain, err := client.Explain(WithRoute(context.Background(), "GET /users/:id"), entityQuery, 1)
	if err != nil {
		t.Fatalf("user-route Explain returned error: %v", err)
	}
	productExplain, err := client.Explain(WithRoute(context.Background(), "GET /products/:id"), entityQuery, 1)
	if err != nil {
		t.Fatalf("product-route Explain returned error: %v", err)
	}

	if len(userExplain.PredictionCandidates) == 0 || userExplain.PredictionCandidates[0].TemplateID != ordersMeta.Template.ID {
		t.Fatalf("user route predictions = %+v, want orders template %d first", userExplain.PredictionCandidates, ordersMeta.Template.ID)
	}
	if len(productExplain.PredictionCandidates) == 0 || productExplain.PredictionCandidates[0].TemplateID != reviewsMeta.Template.ID {
		t.Fatalf("product route predictions = %+v, want reviews template %d first", productExplain.PredictionCandidates, reviewsMeta.Template.ID)
	}
}

func TestTenantConditioningSeparatesIdenticalRoutesWithDifferentBehavior(t *testing.T) {
	client := newPredictionTestClient(t)
	const (
		entityQuery = "select id, name from tenant_entities where id = $1"
		alphaQuery  = "select id, name from alpha_children where entity_id = $1"
		bravoQuery  = "select id, name from bravo_children where entity_id = $1"
		sharedRoute = "GET /entities/:id"
	)

	for i := 0; i < 8; i++ {
		alphaCtx := WithTenant(context.Background(), "alpha")
		alphaCtx = WithSessionID(alphaCtx, fmt.Sprintf("alpha-%02d", i))
		alphaCtx = WithRoute(alphaCtx, sharedRoute)
		runQuery(t, client, alphaCtx, entityQuery, i+1)
		runQuery(t, client, alphaCtx, alphaQuery, i+1)

		bravoCtx := WithTenant(context.Background(), "bravo")
		bravoCtx = WithSessionID(bravoCtx, fmt.Sprintf("bravo-%02d", i))
		bravoCtx = WithRoute(bravoCtx, sharedRoute)
		runQuery(t, client, bravoCtx, entityQuery, i+100)
		runQuery(t, client, bravoCtx, bravoQuery, i+100)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 32
	})

	alphaMeta, err := client.Explain(context.Background(), alphaQuery, 1)
	if err != nil {
		t.Fatalf("Explain alpha child returned error: %v", err)
	}
	bravoMeta, err := client.Explain(context.Background(), bravoQuery, 1)
	if err != nil {
		t.Fatalf("Explain bravo child returned error: %v", err)
	}

	alphaCtx := WithTenant(context.Background(), "alpha")
	alphaCtx = WithRoute(alphaCtx, sharedRoute)
	alphaExplain, err := client.Explain(alphaCtx, entityQuery, 1)
	if err != nil {
		t.Fatalf("alpha Explain returned error: %v", err)
	}
	bravoCtx := WithTenant(context.Background(), "bravo")
	bravoCtx = WithRoute(bravoCtx, sharedRoute)
	bravoExplain, err := client.Explain(bravoCtx, entityQuery, 1)
	if err != nil {
		t.Fatalf("bravo Explain returned error: %v", err)
	}

	if len(alphaExplain.PredictionCandidates) == 0 || alphaExplain.PredictionCandidates[0].TemplateID != alphaMeta.Template.ID {
		t.Fatalf("alpha predictions = %+v, want template %d", alphaExplain.PredictionCandidates, alphaMeta.Template.ID)
	}
	if len(bravoExplain.PredictionCandidates) == 0 || bravoExplain.PredictionCandidates[0].TemplateID != bravoMeta.Template.ID {
		t.Fatalf("bravo predictions = %+v, want template %d", bravoExplain.PredictionCandidates, bravoMeta.Template.ID)
	}
}

func TestColdExplainReturnsNoPredictionCandidates(t *testing.T) {
	client := newPredictionTestClient(t)

	explain, err := client.Explain(
		WithRoute(context.Background(), "GET /cold/:id"),
		"select id, name from cold_entities where id = $1",
		1,
	)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	if len(explain.PredictionCandidates) != 0 {
		t.Fatalf("cold predictions = %+v, want none", explain.PredictionCandidates)
	}
	if explain.PredictionSource != "none" {
		t.Fatalf("PredictionSource = %q, want none", explain.PredictionSource)
	}
}

func TestFailedDatabaseQueryDoesNotTrainPredictorOrAdvanceSession(t *testing.T) {
	client := newPredictionTestClient(t)
	ctx := WithSessionID(context.Background(), "failed-session")
	ctx = WithRoute(ctx, "GET /failed/:id")

	rows, err := client.QueryContext(ctx, "select id, name from force_error where id = $1", 1)
	if err == nil {
		if rows != nil {
			rows.Close()
		}
		t.Fatal("expected forced database error")
	}

	stats := client.Stats()
	if stats.QueriesTotal != 0 {
		t.Fatalf("QueriesTotal = %d, want 0 for failed query", stats.QueriesTotal)
	}
	if stats.TransitionContextsTotal != 0 {
		t.Fatalf("TransitionContextsTotal = %d, want 0 for failed query", stats.TransitionContextsTotal)
	}
}

func TestPredictionMetricsTrackAccuracyAtOneAndThree(t *testing.T) {
	client := newPredictionTestClient(t)
	const (
		firstQuery  = "select id, name from first_entities where id = $1"
		secondQuery = "select id, name from second_entities where first_id = $1"
	)

	for i := 0; i < 14; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("accuracy-%02d", i))
		ctx = WithRoute(ctx, "GET /accuracy/:id")
		runQuery(t, client, ctx, firstQuery, i+1)
		runQuery(t, client, ctx, secondQuery, i+1)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 28 && stats.PredictionsEvaluated >= 10
	})

	stats := client.Stats()
	if stats.PredictionsTotal == 0 {
		t.Fatal("PredictionsTotal should be greater than zero")
	}
	if stats.PredictionAccuracyAt1 < 0.80 {
		t.Fatalf("PredictionAccuracyAt1 = %.3f, want >= 0.80", stats.PredictionAccuracyAt1)
	}
	if stats.PredictionAccuracyAt3 < stats.PredictionAccuracyAt1 {
		t.Fatalf("accuracy@3 %.3f must be >= accuracy@1 %.3f", stats.PredictionAccuracyAt3, stats.PredictionAccuracyAt1)
	}
	if stats.TransitionContextsTotal == 0 {
		t.Fatal("TransitionContextsTotal should be greater than zero")
	}
}

func TestConcurrentSessionsCanLearnWithoutDataRacesOrLostEvents(t *testing.T) {
	client := newPredictionTestClient(t)
	const workers = 20
	const sequencesPerWorker = 10

	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			ctx := WithSessionID(context.Background(), fmt.Sprintf("concurrent-%02d", worker))
			ctx = WithRoute(ctx, "GET /concurrent/:id")
			for i := 0; i < sequencesPerWorker; i++ {
				runQuery(t, client, ctx, "select id, name from concurrent_a where id = $1", worker*100+i)
				runQuery(t, client, ctx, "select id, name from concurrent_b where a_id = $1", worker*100+i)
			}
		}(worker)
	}
	wg.Wait()

	wantQueries := uint64(workers * sequencesPerWorker * 2)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == wantQueries
	})
	if got := client.Stats().QueriesTotal; got != wantQueries {
		t.Fatalf("QueriesTotal = %d, want %d", got, wantQueries)
	}
}

func TestSessionHistoryStateRemainsBoundedByConfiguredLimit(t *testing.T) {
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(64),
		WithMaxCacheEntryBytes(1),
		WithMaxSessions(2),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	for i := 0; i < 3; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("bounded-%d", i))
		runQuery(t, client, ctx, "select id, name from bounded_entities where id = $1", i+1)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 3
	})

	if got := client.Stats().SessionsTotal; got != 2 {
		t.Fatalf("SessionsTotal = %d, want configured maximum 2", got)
	}
}

func newPredictionTestClient(t *testing.T) *Client {
	t.Helper()
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(4096),
		WithMaxCacheEntryBytes(1),
		WithMaxPredictionCandidates(3),
		WithMaxSessions(1000),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Close()
	})
	return client
}

func runQuery(t *testing.T, client *Client, ctx context.Context, query string, arg int) {
	t.Helper()
	rows, err := client.QueryContext(ctx, query, arg)
	if err != nil {
		t.Errorf("QueryContext returned error: %v", err)
		return
	}
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Errorf("Scan returned error: %v", err)
			return
		}
	}
	if err := rows.Err(); err != nil {
		t.Errorf("Rows.Err returned error: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Errorf("Rows.Close returned error: %v", err)
	}
}

func TestPredictionEventsAreProcessedAsynchronously(t *testing.T) {
	client := newPredictionTestClient(t)
	ctx := WithSessionID(context.Background(), "async")
	ctx = WithRoute(ctx, "GET /async/:id")

	start := time.Now()
	runQuery(t, client, ctx, "select id, name from async_entities where id = $1", 1)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("query path took %s; async learning should not materially block it", elapsed)
	}
}
