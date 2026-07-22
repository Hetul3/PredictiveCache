package sim

import (
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/workload"
)

func TestPredictiveModeImprovesCacheHitRate(t *testing.T) {
	cfg := workload.DefaultConfig()
	cfg.Seed = 7
	cfg.Requests = 1200
	cfg.UserPool = 50000
	cfg.OrderPool = 50000
	cfg.ProductPool = 10000
	cfg.WritePercent = 0
	cfg.NoisePercent = 0
	w := workload.GenerateECommerce(cfg)

	results, err := Compare(w, DefaultConfig(ModePredictive))
	if err != nil {
		t.Fatalf("Compare returned error: %v", err)
	}

	var exact, predictive Result
	for _, result := range results {
		switch result.Mode {
		case ModeExactCache:
			exact = result
		case ModePredictive:
			predictive = result
		}
	}
	if predictive.CacheHitRate <= exact.CacheHitRate {
		t.Fatalf("predictive hit rate %.3f should exceed exact %.3f", predictive.CacheHitRate, exact.CacheHitRate)
	}
	if predictive.PrefetchHitRate < 0.50 {
		t.Fatalf("prefetch hit rate %.3f, want >= 0.50", predictive.PrefetchHitRate)
	}
	if predictive.PrefetchWasteRate > 0.30 {
		t.Fatalf("prefetch waste rate %.3f, want <= 0.30", predictive.PrefetchWasteRate)
	}
	if predictive.MemoryBytes > 64*1024*1024 {
		t.Fatalf("memory bytes = %d, want <= 64MiB", predictive.MemoryBytes)
	}
}

func TestStructuralFallbackImprovesColdStartPrefetchWithoutExcessWaste(t *testing.T) {
	w := workload.GenerateStructuralColdStart(24)
	cfg := DefaultConfig(ModePredictive)
	cfg.MinEventsBeforePrefetch = 0
	cfg.PredictionConfidenceThreshold = 0.65
	cfg.StructuralPrefetchConfidence = 0.20
	cfg.BindingConfidenceThreshold = 0.70

	results, err := Compare(w, cfg)
	if err != nil {
		t.Fatalf("Compare returned error: %v", err)
	}
	var exactHistory, structural Result
	for _, result := range results {
		switch result.Mode {
		case ModePredictive:
			exactHistory = result
		case ModePredictiveStructural:
			structural = result
		}
	}
	if structural.CacheHitRate <= exactHistory.CacheHitRate {
		t.Fatalf("structural cache hit rate %.3f should exceed exact-history predictive %.3f", structural.CacheHitRate, exactHistory.CacheHitRate)
	}
	if structural.PrefetchHitRate <= exactHistory.PrefetchHitRate {
		t.Fatalf("structural prefetch hit rate %.3f should exceed exact-history predictive %.3f", structural.PrefetchHitRate, exactHistory.PrefetchHitRate)
	}
	if structural.StructuralFallbackAccepted == 0 {
		t.Fatal("expected accepted structural fallback predictions")
	}
	if structural.StructuralFallbackAccuracyAt1 < 0.80 {
		t.Fatalf("structural accuracy@1 = %.3f, want >= 0.80", structural.StructuralFallbackAccuracyAt1)
	}
	if structural.PrefetchWasteRate > 0.30 {
		t.Fatalf("structural prefetch waste rate = %.3f, want <= 0.30", structural.PrefetchWasteRate)
	}
	if structural.StructuralTemplates > 64 {
		t.Fatalf("structural templates = %d, want bounded index", structural.StructuralTemplates)
	}
}
