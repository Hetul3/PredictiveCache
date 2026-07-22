package sim

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/binder"
	"github.com/Hetul3/PredictiveCache/internal/core"
	"github.com/Hetul3/PredictiveCache/internal/predictor"
	"github.com/Hetul3/PredictiveCache/internal/structural"
	"github.com/Hetul3/PredictiveCache/internal/workload"
)

type Mode string

const (
	ModeNoCache              Mode = "no_cache"
	ModeExactCache           Mode = "exact_cache"
	ModePredictive           Mode = "predictive"
	ModePredictiveStructural Mode = "predictive_structural"
)

type Config struct {
	Mode                          Mode
	MaxCacheBytes                 int64
	MinEventsBeforePrefetch       int
	MaxPredictionsPerEvent        int
	PredictionConfidenceThreshold float64
	BindingConfidenceThreshold    float64
	BindingMinTrials              int
	StructuralMinSimilarity       float64
	StructuralColdStartPenalty    float64
	StructuralPrefetchConfidence  float64
	MaxStructuralNeighbors        int
	MaxStructuralTemplates        int
	MaxStructuralFeatures         int
}

type Result struct {
	Mode                          Mode
	Events                        int
	Selects                       int
	Writes                        int
	CacheHits                     int
	CacheMisses                   int
	PrefetchAttempts              int
	PrefetchHits                  int
	PrefetchWasted                int
	PrefetchRejected              int
	PredictionAttempts            int
	PredictionAccepted            int
	EstimatedDBLatency            time.Duration
	EstimatedCacheLatency         time.Duration
	EstimatedLatencySaved         time.Duration
	CacheEntries                  int
	CacheBytes                    int64
	ContextsObserved              int
	BindingRulesLearned           int
	PredictionAccuracyAt1         float64
	PredictionAccuracyAt3         float64
	CacheHitRate                  float64
	PrefetchHitRate               float64
	PrefetchWasteRate             float64
	MemoryBytes                   int64
	CacheHitRateLiftVsBase        float64
	StructuralFallbackAccepted    int
	StructuralFallbackEvaluated   int
	StructuralFallbackAccuracyAt1 float64
	StructuralTemplates           int
}

type sessionState struct {
	history      []core.TemplateID
	last         core.QueryEvent
	hasLast      bool
	recentValues map[string]string
	recentTypes  map[string]string
	recentRaw    map[string]any
}

type prefetchedKey struct {
	used bool
}

func DefaultConfig(mode Mode) Config {
	return Config{
		Mode:                          mode,
		MaxCacheBytes:                 64 * 1024 * 1024,
		MinEventsBeforePrefetch:       50,
		MaxPredictionsPerEvent:        2,
		PredictionConfidenceThreshold: 0.65,
		BindingConfidenceThreshold:    0.80,
		BindingMinTrials:              3,
		StructuralMinSimilarity:       0.55,
		StructuralColdStartPenalty:    0.40,
		StructuralPrefetchConfidence:  0.20,
		MaxStructuralNeighbors:        3,
		MaxStructuralTemplates:        10000,
		MaxStructuralFeatures:         128,
	}
}

func Run(w workload.Workload, cfg Config) (Result, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModePredictive
	}
	if cfg.MaxPredictionsPerEvent <= 0 {
		cfg.MaxPredictionsPerEvent = 2
	}
	if cfg.PredictionConfidenceThreshold <= 0 {
		cfg.PredictionConfidenceThreshold = 0.65
	}
	if cfg.BindingConfidenceThreshold <= 0 {
		cfg.BindingConfidenceThreshold = 0.80
	}
	if cfg.BindingMinTrials <= 0 {
		cfg.BindingMinTrials = 3
	}
	if cfg.StructuralMinSimilarity <= 0 {
		cfg.StructuralMinSimilarity = 0.55
	}
	if cfg.StructuralColdStartPenalty <= 0 {
		cfg.StructuralColdStartPenalty = 0.40
	}
	if cfg.StructuralPrefetchConfidence <= 0 {
		cfg.StructuralPrefetchConfidence = 0.20
	}
	if cfg.MaxStructuralNeighbors <= 0 {
		cfg.MaxStructuralNeighbors = 3
	}
	if cfg.MaxStructuralTemplates <= 0 {
		cfg.MaxStructuralTemplates = 10000
	}
	if cfg.MaxStructuralFeatures <= 0 {
		cfg.MaxStructuralFeatures = 128
	}
	if len(w.Events) == 0 {
		return Result{Mode: cfg.Mode}, nil
	}

	c := newCache(cfg.MaxCacheBytes)
	p := predictor.New(predictor.Config{MaxOrder: 3, Alpha: 5})
	b := binder.New(binder.Config{
		MinTrials:           cfg.BindingMinTrials,
		ConfidenceThreshold: cfg.BindingConfidenceThreshold,
	})
	structuralIndex := structural.New(structural.Config{
		MaxTemplates: cfg.MaxStructuralTemplates, MaxFeaturesPerTemplate: cfg.MaxStructuralFeatures,
		MinSimilarity: cfg.StructuralMinSimilarity,
	})
	structuralEnabled := cfg.Mode == ModePredictiveStructural
	sessions := make(map[string]*sessionState)
	prefetched := make(map[core.CacheKey]*prefetchedKey)
	var result Result
	result.Mode = cfg.Mode

	var top1Correct, top3Correct, predictionChecks int

	for _, ev := range w.Events {
		result.Events++
		state := sessions[ev.SessionID]
		if state == nil {
			state = &sessionState{
				recentValues: make(map[string]string),
				recentTypes:  make(map[string]string),
				recentRaw:    make(map[string]any),
			}
			sessions[ev.SessionID] = state
		}

		if state.hasLast {
			predictions, _ := predictNext(
				w.Templates, p, structuralIndex, state.history, ev.Route, 3,
				structuralEnabled, cfg,
			)
			if len(predictions) > 0 {
				predictionChecks++
				if predictions[0].Source == "structural_fallback" {
					result.StructuralFallbackEvaluated++
				}
				if predictions[0].TemplateID == ev.TemplateID {
					top1Correct++
					if predictions[0].Source == "structural_fallback" {
						result.StructuralFallbackAccuracyAt1++
					}
				}
				for _, pred := range predictions {
					if pred.TemplateID == ev.TemplateID {
						top3Correct++
						break
					}
				}
			}
		}

		switch ev.Operation {
		case core.OpWrite:
			result.Writes++
			if cfg.Mode != ModeNoCache {
				c.clear()
				prefetched = make(map[core.CacheKey]*prefetchedKey)
			}
		case core.OpSelect:
			result.Selects++
			key := core.NewCacheKey(ev.TemplateID, ev.Args)
			if cfg.Mode != ModeNoCache {
				if entry, ok := c.get(key); ok {
					result.CacheHits++
					result.EstimatedCacheLatency += 100 * time.Microsecond
					if entry.prefetched {
						if marker := prefetched[key]; marker != nil {
							if !marker.used {
								result.PrefetchHits++
								marker.used = true
							}
						}
					}
				} else {
					result.CacheMisses++
					result.EstimatedDBLatency += ev.DBLatency
					if ev.Cacheable {
						c.set(key, ev.ResultBytes, false)
					}
				}
			} else {
				result.CacheMisses++
				result.EstimatedDBLatency += ev.DBLatency
			}
		default:
			return Result{}, fmt.Errorf("unsupported operation for event %d", ev.EventID)
		}

		if tmpl, ok := w.Templates[ev.TemplateID]; structuralEnabled && ok && tmpl.StructuralFeaturesKnown {
			structuralIndex.Add(tmpl.ID, tmpl.StructuralFeatures)
		}
		if state.hasLast {
			p.Observe(state.history, ev.Route, ev.TemplateID)
			b.ObserveTransition(state.last, ev)
		}
		state.history = appendHistory(state.history, ev.TemplateID, 3)
		state.last = ev
		state.hasLast = true
		for _, arg := range ev.Args {
			if arg.Name == "" || arg.Name == "arg" {
				continue
			}
			state.recentValues[arg.Name] = arg.Value
			state.recentTypes[arg.Name] = arg.Type
			state.recentRaw[arg.Name] = arg.Raw
		}

		if (cfg.Mode == ModePredictive || cfg.Mode == ModePredictiveStructural) && result.Events >= cfg.MinEventsBeforePrefetch {
			accepted := prefetch(w.Templates, c, p, b, structuralIndex, state, ev.Route, cfg, prefetched, structuralEnabled)
			result.PredictionAttempts += accepted.attempts
			result.PredictionAccepted += accepted.accepted
			result.PrefetchAttempts += accepted.prefetches
			result.PrefetchRejected += accepted.rejected
			result.StructuralFallbackAccepted += accepted.structuralAccepted
		}
	}

	for _, marker := range prefetched {
		if !marker.used {
			result.PrefetchWasted++
		}
	}
	result.CacheEntries = c.len()
	result.CacheBytes = c.bytes
	result.ContextsObserved = p.ContextsObserved()
	result.BindingRulesLearned = b.RulesLearned()
	result.StructuralTemplates = structuralIndex.Len()
	result.MemoryBytes = c.bytes + int64(result.ContextsObserved*96) + int64(result.BindingRulesLearned*64)
	result.MemoryBytes += int64(structuralIndex.Len()*64 + structuralIndex.FeatureCount()*64)
	if predictionChecks > 0 {
		result.PredictionAccuracyAt1 = float64(top1Correct) / float64(predictionChecks)
		result.PredictionAccuracyAt3 = float64(top3Correct) / float64(predictionChecks)
	}
	if result.Selects > 0 {
		result.CacheHitRate = float64(result.CacheHits) / float64(result.Selects)
	}
	if result.PrefetchAttempts > 0 {
		result.PrefetchHitRate = float64(result.PrefetchHits) / float64(result.PrefetchAttempts)
		result.PrefetchWasteRate = float64(result.PrefetchWasted) / float64(result.PrefetchAttempts)
	}
	if result.StructuralFallbackEvaluated > 0 {
		result.StructuralFallbackAccuracyAt1 /= float64(result.StructuralFallbackEvaluated)
	}
	result.EstimatedLatencySaved = result.EstimatedDBLatency - result.EstimatedCacheLatency
	if result.EstimatedLatencySaved < 0 {
		result.EstimatedLatencySaved = 0
	}
	return result, nil
}

func Compare(w workload.Workload, cfg Config) ([]Result, error) {
	modes := []Mode{ModeNoCache, ModeExactCache, ModePredictive, ModePredictiveStructural}
	results := make([]Result, 0, len(modes))
	var exactHitRate float64
	for _, mode := range modes {
		modeCfg := cfg
		modeCfg.Mode = mode
		result, err := Run(w, modeCfg)
		if err != nil {
			return nil, err
		}
		if mode == ModeExactCache {
			exactHitRate = result.CacheHitRate
		}
		results = append(results, result)
	}
	for i := range results {
		if results[i].Mode == ModePredictive || results[i].Mode == ModePredictiveStructural {
			results[i].CacheHitRateLiftVsBase = results[i].CacheHitRate - exactHitRate
		}
	}
	return results, nil
}

type prefetchResult struct {
	attempts           int
	accepted           int
	prefetches         int
	rejected           int
	structuralAccepted int
}

func prefetch(templates map[core.TemplateID]core.Template, c *cache, p *predictor.BackoffPredictor, b *binder.Learner, structuralIndex *structural.Index, state *sessionState, route string, cfg Config, prefetched map[core.CacheKey]*prefetchedKey, structuralEnabled bool) prefetchResult {
	var result prefetchResult
	predictions, _ := predictNext(
		templates, p, structuralIndex, state.history, route,
		cfg.MaxPredictionsPerEvent, structuralEnabled, cfg,
	)
	for _, prediction := range predictions {
		result.attempts++
		confidenceThreshold := cfg.PredictionConfidenceThreshold
		if prediction.Source == "structural_fallback" {
			confidenceThreshold = cfg.StructuralPrefetchConfidence
		}
		if prediction.Confidence < confidenceThreshold {
			result.rejected++
			continue
		}
		tmpl, ok := templates[prediction.TemplateID]
		if !ok || tmpl.Operation != core.OpSelect || !tmpl.Cacheable {
			result.rejected++
			continue
		}
		bound, err := b.BindPlan(binder.BindInput{
			Previous: state.last, Template: tmpl,
			RecentValues: state.recentValues, RecentTypes: state.recentTypes, RecentRaw: state.recentRaw,
		})
		if err != nil {
			if !errors.Is(err, binder.ErrUnboundArgument) {
				result.rejected++
				continue
			}
			result.rejected++
			continue
		}
		if bound.Confidence < cfg.BindingConfidenceThreshold {
			result.rejected++
			continue
		}
		key := core.NewCacheKey(tmpl.ID, bound.Args)
		if _, ok := c.get(key); ok {
			result.rejected++
			continue
		}
		if c.set(key, tmpl.ResultBytes, true) {
			prefetched[key] = &prefetchedKey{}
			result.prefetches++
			result.accepted++
			if prediction.Source == "structural_fallback" {
				result.structuralAccepted++
			}
		} else {
			result.rejected++
		}
	}
	return result
}

func predictNext(templates map[core.TemplateID]core.Template, p *predictor.BackoffPredictor, index *structural.Index, history []core.TemplateID, route string, limit int, enabled bool, cfg Config) ([]core.Prediction, []core.StructuralNeighbor) {
	if len(history) == 0 || !enabled || p.HasObservedContext(history, route) {
		return p.Predict(history, route, limit), nil
	}
	current, ok := templates[history[len(history)-1]]
	if !ok || !current.StructuralFeaturesKnown {
		return p.Predict(history, route, limit), nil
	}
	predictions, neighbors := structural.BorrowTransitions(
		index, p, current, route, cfg.MaxStructuralNeighbors, limit, cfg.StructuralColdStartPenalty,
	)
	if len(predictions) > 0 {
		return predictions, neighbors
	}
	return p.Predict(history, route, limit), neighbors
}

func appendHistory(history []core.TemplateID, id core.TemplateID, limit int) []core.TemplateID {
	history = append(history, id)
	if len(history) > limit {
		return append([]core.TemplateID(nil), history[len(history)-limit:]...)
	}
	return history
}

func SortResults(results []Result) {
	sort.Slice(results, func(i, j int) bool {
		return results[i].Mode < results[j].Mode
	})
}
