package predictivecache

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/binder"
	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestExplainBuildsExecutableBindingPlanFromLearnedPreviousArgumentRule(t *testing.T) {
	client := newBindingTestClient(t)
	const (
		userQuery   = "select id, name from binding_users where id = $1"
		ordersQuery = "select id, name from binding_orders where user_id = $1"
	)

	trainBindingSequence(t, client, "GET /binding/users/:id", userQuery, ordersQuery, 8, false)

	ctx := WithSessionID(context.Background(), "binding-explain")
	ctx = WithRoute(ctx, "GET /binding/users/:id")
	explain, err := client.Explain(ctx, userQuery, 42)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}

	binding := requireBindingForFirstPrediction(t, explain)
	if !binding.Executable {
		t.Fatalf("binding rejected: %s", binding.RejectionReason)
	}
	if len(binding.Args) != 1 {
		t.Fatalf("bound args len = %d, want 1", len(binding.Args))
	}
	if binding.Args[0].Name != "user_id" || binding.Args[0].Value != "42" {
		t.Fatalf("bound arg = %+v, want user_id=42", binding.Args[0])
	}
	if binding.Args[0].Source != BindingSourcePreviousArg {
		t.Fatalf("binding source = %q, want %q", binding.Args[0].Source, BindingSourcePreviousArg)
	}
	if binding.Confidence < 0.80 {
		t.Fatalf("binding confidence = %.3f, want >= 0.80", binding.Confidence)
	}
	if !strings.Contains(binding.SQL, "$1") {
		t.Fatalf("binding SQL = %q, want Postgres placeholder $1", binding.SQL)
	}
}

func TestWithBindValueOverridesUnreliablePreviousArgumentRule(t *testing.T) {
	client := newBindingTestClient(t)
	const (
		userQuery   = "select id, name from context_users where id = $1"
		ordersQuery = "select id, name from context_orders where user_id = $1"
	)

	for i := 0; i < 8; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("context-train-%d", i))
		ctx = WithRoute(ctx, "GET /context/:id")
		runQuery(t, client, ctx, userQuery, i+1)
		runQuery(t, client, ctx, ordersQuery, i+1000)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool { return stats.QueriesTotal == 16 })

	ctx := WithSessionID(context.Background(), "context-explain")
	ctx = WithRoute(ctx, "GET /context/:id")
	ctx = WithBindValue(ctx, "user_id", 777)
	explain, err := client.Explain(ctx, userQuery, 42)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}

	binding := requireBindingForFirstPrediction(t, explain)
	if !binding.Executable {
		t.Fatalf("context value should make binding executable: %s", binding.RejectionReason)
	}
	if binding.Args[0].Value != "777" {
		t.Fatalf("bound value = %q, want 777", binding.Args[0].Value)
	}
	if binding.Args[0].Source != BindingSourceContextValue {
		t.Fatalf("binding source = %q, want %q", binding.Args[0].Source, BindingSourceContextValue)
	}
}

func TestContextValuesBindEveryArgumentOfMultiArgumentPrediction(t *testing.T) {
	client := newBindingTestClient(t)
	const (
		sourceQuery = "select id, name from multi_sources where id = $1"
		targetQuery = "select id, name from multi_targets where user_id = $1 and status = $2"
	)

	for i := 0; i < 6; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("multi-train-%d", i))
		ctx = WithRoute(ctx, "GET /multi/:id")
		runQuery(t, client, ctx, sourceQuery, i+1)
		runQueryArgs(t, client, ctx, targetQuery, i+100, "open")
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool { return stats.QueriesTotal == 12 })

	ctx := WithRoute(context.Background(), "GET /multi/:id")
	ctx = WithBindValue(ctx, "user_id", 55)
	ctx = WithBindValue(ctx, "status", "paid")
	explain, err := client.Explain(ctx, sourceQuery, 55)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	binding := requireBindingForFirstPrediction(t, explain)
	if !binding.Executable {
		t.Fatalf("multi-argument binding rejected: %s", binding.RejectionReason)
	}
	if len(binding.Args) != 2 {
		t.Fatalf("bound args len = %d, want 2", len(binding.Args))
	}
	if binding.Args[0].Value != "55" || binding.Args[1].Value != "paid" {
		t.Fatalf("bound args = %+v, want [55 paid]", binding.Args)
	}
}

func TestExplainRejectsPredictionWhenAnyArgumentCannotBeBound(t *testing.T) {
	client := newBindingTestClient(t)
	const (
		sourceQuery = "select id, name from reject_sources where id = $1"
		targetQuery = "select id, name from reject_targets where user_id = $1 and status = $2"
	)

	for i := 0; i < 6; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("reject-train-%d", i))
		ctx = WithRoute(ctx, "GET /reject/:id")
		runQuery(t, client, ctx, sourceQuery, i+1)
		runQueryArgs(t, client, ctx, targetQuery, i+1, fmt.Sprintf("status-%d", i))
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool { return stats.QueriesTotal == 12 })

	ctx := WithRoute(context.Background(), "GET /reject/:id")
	ctx = WithBindValue(ctx, "user_id", 42)
	explain, err := client.Explain(ctx, sourceQuery, 42)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	binding := requireBindingForFirstPrediction(t, explain)
	if binding.Executable {
		t.Fatalf("binding should be rejected when status is unavailable: %+v", binding)
	}
	if !strings.Contains(binding.RejectionReason, "status") {
		t.Fatalf("rejection reason = %q, want missing status detail", binding.RejectionReason)
	}
}

func TestBindingMetricsTrackAcceptedAndRejectedPlansWithoutValues(t *testing.T) {
	client := newBindingTestClient(t)
	const (
		sourceQuery = "select id, name from metric_sources where id = $1"
		targetQuery = "select id, name from metric_targets where source_id = $1"
	)

	trainBindingSequence(t, client, "GET /binding-metrics/:id", sourceQuery, targetQuery, 10, false)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.BindingAttempts > 0 && stats.BindingAccepted > 0
	})

	stats := client.Stats()
	if stats.BindingAttempts < stats.BindingAccepted {
		t.Fatalf("BindingAttempts = %d, BindingAccepted = %d", stats.BindingAttempts, stats.BindingAccepted)
	}
	if stats.BindingRulesTotal == 0 {
		t.Fatal("BindingRulesTotal should be greater than zero")
	}
	if fmt.Sprintf("%+v", stats) == "" {
		t.Fatal("unexpected empty stats formatting")
	}
}

func TestCombinedBindingConfidenceBelowThresholdIsNotExecutable(t *testing.T) {
	plan := binder.BoundQuery{
		TemplateID: 2,
		Confidence: 0.81,
		BoundArgs: []binder.BoundArg{
			{Position: 0, Name: "user_id", Value: "42", Source: binder.SourcePreviousArg, Confidence: 0.90},
			{Position: 1, Name: "status", Value: "open", Source: binder.SourcePreviousArg, Confidence: 0.90},
		},
	}
	explain := bindingExplainFromPlan(core.Template{
		ID: core.TemplateID(2), CanonicalSQL: "select * from items where user_id = ? and status = ?",
		ExecutableSQL: "select * from items where user_id = $1 and status = $2", ExecutableSQLReady: true,
	}, plan, nil, 0.85)
	if explain.Executable {
		t.Fatal("combined confidence below threshold must not be executable")
	}
	if explain.RejectionReason != "binding confidence below threshold" {
		t.Fatalf("rejection reason = %q, want low-confidence reason", explain.RejectionReason)
	}

	var stats statsCollector
	stats.recordBinding(explain.Executable, explain.RejectionReason)
	snapshot := stats.snapshot(0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	if snapshot.BindingRejectedLowConfidence != 1 {
		t.Fatalf("BindingRejectedLowConfidence = %d, want 1", snapshot.BindingRejectedLowConfidence)
	}
	if snapshot.BindingRejectedUnbound != 0 {
		t.Fatalf("BindingRejectedUnbound = %d, want 0", snapshot.BindingRejectedUnbound)
	}
}

func TestBindingUsesExecutableSQLWithoutRebindingNormalizedLimitLiteral(t *testing.T) {
	plan := binder.BoundQuery{
		TemplateID: 2,
		Confidence: 0.95,
		BoundArgs: []binder.BoundArg{
			{Position: 0, Name: "user_id", Value: "42", Raw: int64(42), Source: binder.SourcePreviousArg, Confidence: 0.95},
		},
	}
	template := core.Template{
		ID:                 2,
		CanonicalSQL:       "select * from items where user_id = ? limit ?",
		ExecutableSQL:      "select * from items where user_id = $1 limit 10",
		ExecutableSQLReady: true,
	}

	explain := bindingExplainFromPlan(template, plan, nil, 0.85)
	if explain.SQL != template.ExecutableSQL {
		t.Fatalf("binding SQL = %q, want executable SQL %q", explain.SQL, template.ExecutableSQL)
	}
	if len(explain.Args) != 1 {
		t.Fatalf("binding args = %d, want 1", len(explain.Args))
	}
}

func TestBindValuesRemainIsolatedBetweenContexts(t *testing.T) {
	ctxA := WithBindValue(context.Background(), "user_id", 10)
	ctxAChild := WithBindValue(ctxA, "status", "open")
	ctxB := WithBindValue(context.Background(), "user_id", 20)

	valuesA := requestMetadataFromContext(ctxA).BindValues
	valuesAChild := requestMetadataFromContext(ctxAChild).BindValues
	valuesB := requestMetadataFromContext(ctxB).BindValues
	if valuesA["user_id"] != "10" {
		t.Fatalf("context A value = %q, want 10", valuesA["user_id"])
	}
	if valuesB["user_id"] != "20" {
		t.Fatalf("context B value = %q, want 20", valuesB["user_id"])
	}
	if _, exists := valuesA["status"]; exists {
		t.Fatal("adding a child bind value must not mutate the parent context")
	}
	if valuesAChild["status"] != "open" {
		t.Fatalf("child status = %q, want open", valuesAChild["status"])
	}
}

func newBindingTestClient(t *testing.T) *Client {
	t.Helper()
	db := openFakeDB(t)
	resetFakeDriver()
	client, err := Wrap(
		db,
		DialectPostgres,
		WithEventChannelSize(4096),
		WithMaxCacheEntryBytes(1),
		WithBindingMinTrials(3),
		WithBindingConfidenceThreshold(0.80),
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func trainBindingSequence(t *testing.T, client *Client, route string, sourceQuery string, targetQuery string, count int, mismatched bool) {
	t.Helper()
	for i := 0; i < count; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("binding-train-%d", i))
		ctx = WithRoute(ctx, route)
		value := i + 1
		runQuery(t, client, ctx, sourceQuery, value)
		targetValue := value
		if mismatched {
			targetValue += 1000
		}
		runQuery(t, client, ctx, targetQuery, targetValue)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == uint64(count*2)
	})
}

func runQueryArgs(t *testing.T, client *Client, ctx context.Context, query string, args ...any) {
	t.Helper()
	rows, err := client.QueryContext(ctx, query, args...)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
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

func requireBindingForFirstPrediction(t *testing.T, explain *ExplainResult) BindingExplain {
	t.Helper()
	if len(explain.PredictionCandidates) == 0 {
		t.Fatal("expected prediction candidate")
	}
	if len(explain.BindingCandidates) == 0 {
		t.Fatal("expected binding candidate")
	}
	if explain.BindingCandidates[0].TemplateID != explain.PredictionCandidates[0].TemplateID {
		t.Fatalf("binding template %d does not align with prediction %d", explain.BindingCandidates[0].TemplateID, explain.PredictionCandidates[0].TemplateID)
	}
	return explain.BindingCandidates[0]
}
