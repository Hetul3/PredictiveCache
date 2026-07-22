package binder

import (
	"errors"
	"fmt"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestLearnerBindsPreviousArg(t *testing.T) {
	learner := New(Config{MinTrials: 2, ConfidenceThreshold: 0.75})
	prev := event(1, arg("user_id", "42"))
	curr := event(2, arg("user_id", "42"))
	for i := 0; i < 3; i++ {
		learner.ObserveTransition(prev, curr)
	}

	bound, err := learner.Bind(prev, core.Template{ID: 2, ArgNames: []string{"user_id"}})
	if err != nil {
		t.Fatalf("Bind returned error: %v", err)
	}
	if len(bound.Args) != 1 || bound.Args[0].Value != "42" {
		t.Fatalf("bound args = %+v, want user_id 42", bound.Args)
	}
}

func TestLearnerRejectsLowConfidenceRule(t *testing.T) {
	learner := New(Config{MinTrials: 3, ConfidenceThreshold: 0.80})
	prev := event(1, arg("user_id", "42"))
	learner.ObserveTransition(prev, event(2, arg("user_id", "42")))
	learner.ObserveTransition(prev, event(2, arg("user_id", "7")))
	learner.ObserveTransition(prev, event(2, arg("user_id", "8")))

	_, err := learner.Bind(prev, core.Template{ID: 2, ArgNames: []string{"user_id"}})
	if !errors.Is(err, ErrUnboundArgument) {
		t.Fatalf("Bind error = %v, want ErrUnboundArgument", err)
	}
}

func TestLearnerChoosesTheReliableSourceAmongAmbiguousPreviousArguments(t *testing.T) {
	learner := New(Config{MinTrials: 3, ConfidenceThreshold: 0.80})
	for i := 0; i < 8; i++ {
		prev := event(1,
			core.ArgValue{Position: 0, Name: "account_id", Value: "stable"},
			core.ArgValue{Position: 1, Name: "request_id", Value: fmt.Sprintf("request-%d", i)},
		)
		curr := event(2, core.ArgValue{Position: 0, Name: "account_id", Value: "stable"})
		learner.ObserveTransition(prev, curr)
	}

	prev := event(1,
		core.ArgValue{Position: 0, Name: "account_id", Value: "stable"},
		core.ArgValue{Position: 1, Name: "request_id", Value: "new-request"},
	)
	bound, err := learner.Bind(prev, core.Template{ID: 2, ArgNames: []string{"account_id"}})
	if err != nil {
		t.Fatalf("Bind returned error: %v", err)
	}
	if bound.Args[0].Value != "stable" {
		t.Fatalf("bound value = %q, want stable source arg", bound.Args[0].Value)
	}
	if bound.BoundArgs[0].SourceArgPosition != 0 {
		t.Fatalf("source arg position = %d, want 0", bound.BoundArgs[0].SourceArgPosition)
	}
}

func TestPreviouslyReliableRuleStopsBindingAfterEnoughContradictions(t *testing.T) {
	learner := New(Config{MinTrials: 3, ConfidenceThreshold: 0.80})
	prev := event(1, arg("user_id", "42"))
	for i := 0; i < 8; i++ {
		learner.ObserveTransition(prev, event(2, arg("user_id", "42")))
	}
	if _, err := learner.Bind(prev, core.Template{ID: 2, ArgNames: []string{"user_id"}}); err != nil {
		t.Fatalf("reliable rule should initially bind: %v", err)
	}

	for i := 0; i < 8; i++ {
		learner.ObserveTransition(prev, event(2, arg("user_id", "different")))
	}
	if _, err := learner.Bind(prev, core.Template{ID: 2, ArgNames: []string{"user_id"}}); !errors.Is(err, ErrUnboundArgument) {
		t.Fatalf("degraded rule error = %v, want ErrUnboundArgument", err)
	}
}

func TestBindPlanUsesRecentSemanticValueWhenNoRuleIsAvailable(t *testing.T) {
	learner := New(Config{MinTrials: 5, ConfidenceThreshold: 0.85})
	plan, err := learner.BindPlan(BindInput{
		Previous:     event(1),
		Template:     core.Template{ID: 2, ArgNames: []string{"tenant_id"}},
		RecentValues: map[string]string{"tenant_id": "tenant-42"},
	})
	if err != nil {
		t.Fatalf("BindPlan returned error: %v", err)
	}
	if plan.BoundArgs[0].Source != SourceRecentSemantic {
		t.Fatalf("source = %q, want %q", plan.BoundArgs[0].Source, SourceRecentSemantic)
	}
	if plan.Args[0].Value != "tenant-42" {
		t.Fatalf("value = %q, want tenant-42", plan.Args[0].Value)
	}
}

func TestBindPlanPreservesRawTypedPreviousArgumentValue(t *testing.T) {
	learner := New(Config{MinTrials: 2, ConfidenceThreshold: 0.70})
	for i := 0; i < 4; i++ {
		prev := event(1, core.ArgValue{
			Position: 0,
			Name:     "ids",
			Type:     "[]int64",
			Value:    "[1 2 3]",
			Raw:      []int64{1, 2, 3},
		})
		curr := event(2, core.ArgValue{
			Position: 0,
			Name:     "ids",
			Type:     "[]int64",
			Value:    "[1 2 3]",
			Raw:      []int64{1, 2, 3},
		})
		learner.ObserveTransition(prev, curr)
	}
	plan, err := learner.Bind(event(1, core.ArgValue{
		Position: 0,
		Name:     "ids",
		Type:     "[]int64",
		Value:    "[4 5]",
		Raw:      []int64{4, 5},
	}), core.Template{ID: 2, ArgNames: []string{"ids"}})
	if err != nil {
		t.Fatalf("Bind returned error: %v", err)
	}
	raw, ok := plan.BoundArgs[0].Raw.([]int64)
	if !ok {
		t.Fatalf("raw value type = %T, want []int64", plan.BoundArgs[0].Raw)
	}
	if len(raw) != 2 || raw[0] != 4 || raw[1] != 5 {
		t.Fatalf("raw value = %v, want [4 5]", raw)
	}
}

func TestLearnerEvictsOldRulesAtConfiguredLimit(t *testing.T) {
	learner := New(Config{MinTrials: 1, ConfidenceThreshold: 0.50, MaxRules: 2})
	for templateID := core.TemplateID(1); templateID <= 4; templateID++ {
		learner.ObserveTransition(
			event(templateID, arg("id", "1")),
			event(templateID+10, arg("id", "1")),
		)
	}
	if got := learner.RulesLearned(); got != 2 {
		t.Fatalf("RulesLearned = %d, want configured maximum 2", got)
	}
}

func TestLearnerSnapshotRestorePreservesBindingConfidence(t *testing.T) {
	source := New(Config{MinTrials: 3, ConfidenceThreshold: 0.75})
	for i := 0; i < 8; i++ {
		source.ObserveTransition(event(1, arg("user_id", "42")), event(2, arg("user_id", "42")))
	}
	restored := New(Config{MinTrials: 3, ConfidenceThreshold: 0.75})
	if err := restored.Restore(source.Snapshot()); err != nil {
		t.Fatalf("Restore returned error: %v", err)
	}
	bound, err := restored.Bind(event(1, arg("user_id", "99")), core.Template{ID: 2, ArgNames: []string{"user_id"}})
	if err != nil {
		t.Fatalf("restored Bind returned error: %v", err)
	}
	if bound.Args[0].Value != "99" {
		t.Fatalf("restored bound value = %q, want 99", bound.Args[0].Value)
	}
}

func event(templateID core.TemplateID, args ...core.ArgValue) core.QueryEvent {
	return core.QueryEvent{TemplateID: templateID, Args: args}
}

func arg(name string, value string) core.ArgValue {
	return core.ArgValue{Position: 0, Name: name, Value: value}
}
