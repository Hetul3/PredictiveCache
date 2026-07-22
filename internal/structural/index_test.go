package structural

import (
	"math"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestWeightedJaccardIsSymmetricAndExplainable(t *testing.T) {
	left := core.FeatureMap{
		"op:select":        4,
		"main_table:users": 5,
		"predicate_col:id": 4,
		"has_where:true":   1,
	}
	right := core.FeatureMap{
		"op:select":         4,
		"main_table:users":  5,
		"predicate_col:id":  4,
		"has_order_by:true": 1,
	}

	score, overlap := WeightedJaccard(left, right)
	reverse, _ := WeightedJaccard(right, left)
	if math.Abs(score-reverse) > 1e-12 {
		t.Fatalf("score %f differs from reverse %f", score, reverse)
	}
	if score <= 0.70 || score >= 1 {
		t.Fatalf("score = %f, want strong but non-identical similarity", score)
	}
	if len(overlap) != 3 {
		t.Fatalf("overlap = %v, want three shared features", overlap)
	}
}

func TestIndexNearestUsesInvertedFeaturesAndExcludesQueryTemplate(t *testing.T) {
	index := New(Config{MaxTemplates: 10, MinSimilarity: 0.30})
	index.Add(1, core.FeatureMap{"op:select": 4, "main_table:users": 5, "predicate_col:id": 4})
	index.Add(2, core.FeatureMap{"op:select": 4, "main_table:orders": 5, "predicate_col:user_id": 4})
	index.Add(3, core.FeatureMap{"op:select": 4, "main_table:users": 5, "predicate_col:id": 4, "has_order_by:true": 1})

	neighbors := index.Nearest(3, core.FeatureMap{
		"op:select":         4,
		"main_table:users":  5,
		"predicate_col:id":  4,
		"has_order_by:true": 1,
	}, 2)
	if len(neighbors) == 0 {
		t.Fatal("expected structural neighbor")
	}
	if neighbors[0].TemplateID != 1 {
		t.Fatalf("nearest template = %d, want 1", neighbors[0].TemplateID)
	}
	for _, neighbor := range neighbors {
		if neighbor.TemplateID == 3 {
			t.Fatal("query template must be excluded from its own neighbors")
		}
	}
}

func TestIndexRemainsBounded(t *testing.T) {
	index := New(Config{MaxTemplates: 2, MaxFeaturesPerTemplate: 2, MinSimilarity: 0})
	index.Add(1, core.FeatureMap{"table:a": 1})
	index.Add(2, core.FeatureMap{"table:b": 1})
	index.Add(3, core.FeatureMap{"table:c": 1, "op:select": 4, "shape:select": 2})

	if got := index.Len(); got != 2 {
		t.Fatalf("Len = %d, want 2", got)
	}
	if index.Has(1) {
		t.Fatal("oldest template should be evicted")
	}
	if got := index.FeatureCount(); got != 3 {
		t.Fatalf("FeatureCount = %d, want one feature plus two capped features", got)
	}
}

func TestBorrowTransitionsAppliesSimilarityAndColdStartPenalty(t *testing.T) {
	index := New(Config{MaxTemplates: 10, MinSimilarity: 0.50})
	knownFeatures := core.FeatureMap{
		"op:select": 4, "main_table:users": 5, "predicate_col:id": 4,
	}
	currentFeatures := core.FeatureMap{
		"op:select": 4, "main_table:users": 5, "predicate_col:id": 4, "has_order_by:true": 1,
	}
	index.Add(1, knownFeatures)
	source := staticTransitions{
		1: {{TemplateID: 9, Probability: 0.80, Confidence: 0.80}},
	}

	predictions, neighbors := BorrowTransitions(
		index,
		source,
		core.Template{ID: 2, StructuralFeatures: currentFeatures},
		"GET /users/:id",
		3,
		1,
		0.40,
	)
	if len(predictions) != 1 || len(neighbors) != 1 {
		t.Fatalf("predictions=%v neighbors=%v, want one of each", predictions, neighbors)
	}
	want := neighbors[0].Similarity * 0.80 * 0.40
	if math.Abs(predictions[0].Confidence-want) > 1e-12 {
		t.Fatalf("confidence = %.6f, want %.6f", predictions[0].Confidence, want)
	}
	if predictions[0].Source != "structural_fallback" || predictions[0].BorrowedFrom != 1 {
		t.Fatalf("prediction metadata = %+v", predictions[0])
	}
	if len(predictions[0].StructuralOverlap) == 0 {
		t.Fatal("borrowed prediction should retain explainable feature overlap")
	}
}

type staticTransitions map[core.TemplateID][]core.Prediction

func (s staticTransitions) PredictFromTemplate(templateID core.TemplateID, _ string, limit int) []core.Prediction {
	predictions := append([]core.Prediction(nil), s[templateID]...)
	if len(predictions) > limit {
		predictions = predictions[:limit]
	}
	return predictions
}
