package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/sim"
)

func TestFormatResultsIncludesCacheLiftAgainstExactCache(t *testing.T) {
	results := []sim.Result{
		{Mode: sim.ModeExactCache, Selects: 10, CacheHitRate: 0.20, MemoryBytes: 2048},
		{Mode: sim.ModePredictive, Selects: 10, CacheHitRate: 0.45, CacheHitRateLiftVsBase: 0.25, PrefetchHitRate: 0.80, PrefetchWasteRate: 0.10, PredictionAccuracyAt1: 0.90, PredictionAccuracyAt3: 1.00, MemoryBytes: 4096},
	}

	var out bytes.Buffer
	writeResults(&out, results)

	text := out.String()
	if !strings.Contains(text, "CACHE_LIFT_VS_EXACT") {
		t.Fatalf("output header should include cache lift column:\n%s", text)
	}
	if !strings.Contains(text, "predictive") || !strings.Contains(text, "0.250") {
		t.Fatalf("predictive row should include cache hit-rate lift:\n%s", text)
	}
}
