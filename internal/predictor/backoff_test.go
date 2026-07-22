package predictor

import (
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestPredictorRanksRepeatedTransition(t *testing.T) {
	p := New(Config{MaxOrder: 3, Alpha: 1})
	history := []core.TemplateID{1}
	for i := 0; i < 5; i++ {
		p.Observe(history, "GET /users/:id", 2)
	}
	p.Observe(history, "GET /users/:id", 3)

	predictions := p.Predict(history, "GET /users/:id", 2)
	if len(predictions) == 0 {
		t.Fatal("expected predictions")
	}
	if predictions[0].TemplateID != 2 {
		t.Fatalf("top prediction = %d, want 2", predictions[0].TemplateID)
	}
	if predictions[0].Probability <= predictions[1].Probability {
		t.Fatalf("top probability %.3f should exceed second %.3f", predictions[0].Probability, predictions[1].Probability)
	}
}

func TestPredictorBacksOffToGlobal(t *testing.T) {
	p := New(Config{MaxOrder: 3, Alpha: 1})
	p.Observe(nil, "", 9)

	predictions := p.Predict([]core.TemplateID{1, 2, 3}, "missing route", 1)
	if len(predictions) != 1 {
		t.Fatalf("predictions len = %d, want 1", len(predictions))
	}
	if predictions[0].TemplateID != 9 {
		t.Fatalf("global prediction = %d, want 9", predictions[0].TemplateID)
	}
}

func TestPredictorPrefersLongestAvailableContextOverConflictingShortContext(t *testing.T) {
	p := New(Config{MaxOrder: 3, Alpha: 1})

	for i := 0; i < 10; i++ {
		p.Observe([]core.TemplateID{3}, "", 9)
	}
	for i := 0; i < 4; i++ {
		p.Observe([]core.TemplateID{1, 2, 3}, "", 8)
	}

	predictions := p.Predict([]core.TemplateID{1, 2, 3}, "", 2)
	if len(predictions) == 0 {
		t.Fatal("expected predictions")
	}
	if predictions[0].TemplateID != 8 {
		t.Fatalf("top prediction = %d, want order-3 transition 8", predictions[0].TemplateID)
	}
	if predictions[0].ContextOrder != 3 {
		t.Fatalf("ContextOrder = %d, want 3", predictions[0].ContextOrder)
	}
}

func TestPredictorBacksOffFromMissingOrderThreeToOrderTwo(t *testing.T) {
	p := New(Config{MaxOrder: 3, Alpha: 1})
	for i := 0; i < 5; i++ {
		p.Observe([]core.TemplateID{2, 3}, "", 7)
	}

	predictions := p.Predict([]core.TemplateID{1, 2, 3}, "", 1)
	if len(predictions) != 1 {
		t.Fatalf("predictions len = %d, want 1", len(predictions))
	}
	if predictions[0].TemplateID != 7 {
		t.Fatalf("top prediction = %d, want 7", predictions[0].TemplateID)
	}
	if predictions[0].ContextOrder != 2 {
		t.Fatalf("ContextOrder = %d, want 2", predictions[0].ContextOrder)
	}
}

func TestPredictorSnapshotRestorePreservesTransitionRanking(t *testing.T) {
	source := New(Config{MaxOrder: 3, Alpha: 1})
	for i := 0; i < 5; i++ {
		source.Observe([]core.TemplateID{1}, "GET /users/:id", 2)
	}
	source.Observe([]core.TemplateID{1}, "GET /users/:id", 3)

	restored := New(Config{MaxOrder: 3, Alpha: 1})
	if err := restored.Restore(source.Snapshot()); err != nil {
		t.Fatalf("Restore returned error: %v", err)
	}
	predictions := restored.Predict([]core.TemplateID{1}, "GET /users/:id", 2)
	if len(predictions) != 2 || predictions[0].TemplateID != 2 {
		t.Fatalf("restored predictions = %+v", predictions)
	}
}

func TestPredictorRestoreRejectsInconsistentTotals(t *testing.T) {
	p := New(Config{MaxOrder: 3, Alpha: 1})
	err := p.Restore(Snapshot{Contexts: []ContextSnapshot{{
		Order: 1, IDs: [3]core.TemplateID{0, 0, 1}, Total: 2,
		Next: map[core.TemplateID]int{2: 1},
	}}})
	if err == nil {
		t.Fatal("Restore should reject inconsistent transition totals")
	}
}
