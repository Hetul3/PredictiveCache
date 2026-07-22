package predictivecache

import (
	"sync"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

// StatsSnapshot is a point-in-time copy of cache, prediction, binding,
// invalidation, prefetch, structural fallback, and persistence metrics.
type StatsSnapshot struct {
	QueriesTotal                  uint64
	SelectsTotal                  uint64
	WritesTotal                   uint64
	ParseErrors                   uint64
	TemplatesTotal                int64
	EventsDropped                 uint64
	CacheHits                     uint64
	CacheMisses                   uint64
	CacheRejected                 uint64
	CacheInvalidations            uint64
	TableVersionInvalidations     uint64
	FullCacheInvalidations        uint64
	CacheStaleMisses              uint64
	CacheEntries                  int64
	CacheBytes                    int64
	PredictionsTotal              uint64
	PredictionsEvaluated          uint64
	PredictionAccuracyAt1         float64
	PredictionAccuracyAt3         float64
	TransitionContextsTotal       int64
	SessionsTotal                 int64
	BindingAttempts               uint64
	BindingAccepted               uint64
	BindingRejectedUnbound        uint64
	BindingRejectedLowConfidence  uint64
	BindingRulesTotal             int64
	PrefetchCandidates            uint64
	PrefetchAccepted              uint64
	PrefetchAttempts              uint64
	PrefetchCompleted             uint64
	PrefetchHits                  uint64
	PrefetchWasted                uint64
	PrefetchErrors                uint64
	PrefetchTimeouts              uint64
	PrefetchRejectedLowConfidence uint64
	PrefetchRejectedUnbound       uint64
	PrefetchRejectedDuplicate     uint64
	PrefetchRejectedQueueFull     uint64
	PrefetchRejectedStale         uint64
	StructuralFallbackCandidates  uint64
	StructuralFallbackAccepted    uint64
	StructuralFallbackEvaluated   uint64
	StructuralFallbackAccuracyAt1 float64
	StructuralTemplatesTotal      int64
	PersistenceLoads              uint64
	PersistenceFlushes            uint64
	PersistenceErrors             uint64
	PersistenceRecoveries         uint64
}

type statsState struct {
	Current           StatsSnapshot
	PredictionsAt1Hit uint64
	PredictionsAt3Hit uint64
	StructuralAt1Hit  uint64
}

type statsCollector struct {
	mu                sync.RWMutex
	current           StatsSnapshot
	predictionsAt1Hit uint64
	predictionsAt3Hit uint64
	structuralAt1Hit  uint64
}

func (s *statsCollector) snapshot(templatesTotal int64, cacheEntries int64, cacheBytes int64, transitionContexts int64, sessionsTotal int64, bindingRules int64, prefetchHits uint64, prefetchWasted uint64, staleMisses uint64, structuralTemplates int64) StatsSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.current
	snapshot.TemplatesTotal = templatesTotal
	snapshot.CacheEntries = cacheEntries
	snapshot.CacheBytes = cacheBytes
	snapshot.TransitionContextsTotal = transitionContexts
	snapshot.SessionsTotal = sessionsTotal
	snapshot.BindingRulesTotal = bindingRules
	snapshot.PrefetchHits += prefetchHits
	snapshot.PrefetchWasted += prefetchWasted
	snapshot.CacheStaleMisses += staleMisses
	snapshot.StructuralTemplatesTotal = structuralTemplates
	if snapshot.PredictionsEvaluated > 0 {
		snapshot.PredictionAccuracyAt1 = float64(s.predictionsAt1Hit) / float64(snapshot.PredictionsEvaluated)
		snapshot.PredictionAccuracyAt3 = float64(s.predictionsAt3Hit) / float64(snapshot.PredictionsEvaluated)
	}
	if snapshot.StructuralFallbackEvaluated > 0 {
		snapshot.StructuralFallbackAccuracyAt1 = float64(s.structuralAt1Hit) / float64(snapshot.StructuralFallbackEvaluated)
	}
	return snapshot
}

func (s *statsCollector) persistenceState(prefetchHits uint64, prefetchWasted uint64, staleMisses uint64) statsState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current := s.current
	current.PrefetchHits += prefetchHits
	current.PrefetchWasted += prefetchWasted
	current.CacheStaleMisses += staleMisses
	current.CacheEntries = 0
	current.CacheBytes = 0
	current.SessionsTotal = 0
	return statsState{
		Current: current, PredictionsAt1Hit: s.predictionsAt1Hit,
		PredictionsAt3Hit: s.predictionsAt3Hit, StructuralAt1Hit: s.structuralAt1Hit,
	}
}

func (s *statsCollector) restorePersistence(state statsState) {
	state.Current.CacheEntries = 0
	state.Current.CacheBytes = 0
	state.Current.SessionsTotal = 0
	s.mu.Lock()
	s.current = state.Current
	s.predictionsAt1Hit = state.PredictionsAt1Hit
	s.predictionsAt3Hit = state.PredictionsAt3Hit
	s.structuralAt1Hit = state.StructuralAt1Hit
	s.mu.Unlock()
}

func (s *statsCollector) recordPersistenceLoad() {
	s.mu.Lock()
	s.current.PersistenceLoads++
	s.mu.Unlock()
}

func (s *statsCollector) recordPersistenceFlush() {
	s.mu.Lock()
	s.current.PersistenceFlushes++
	s.mu.Unlock()
}

func (s *statsCollector) recordPersistenceError() {
	s.mu.Lock()
	s.current.PersistenceErrors++
	s.mu.Unlock()
}

func (s *statsCollector) recordPersistenceRecovery() {
	s.mu.Lock()
	s.current.PersistenceRecoveries++
	s.mu.Unlock()
}

func (s *statsCollector) recordStructuralFallbackCandidate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.StructuralFallbackCandidates++
}

func (s *statsCollector) recordStructuralFallbackAccepted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.StructuralFallbackAccepted++
}

func (s *statsCollector) recordTableInvalidation(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.TableVersionInvalidations += uint64(count)
}

func (s *statsCollector) recordFullInvalidation() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.FullCacheInvalidations++
}

func (s *statsCollector) recordExternalTableInvalidation(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.CacheInvalidations++
	s.current.TableVersionInvalidations += uint64(count)
}

func (s *statsCollector) recordExternalFullInvalidation() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.CacheInvalidations++
	s.current.FullCacheInvalidations++
}

type prefetchStatEvent uint8

const (
	prefetchCandidate prefetchStatEvent = iota + 1
	prefetchAccepted
	prefetchAttempt
	prefetchComplete
	prefetchError
	prefetchTimeout
	prefetchRejectLowConfidence
	prefetchRejectUnbound
	prefetchRejectDuplicate
	prefetchRejectQueueFull
	prefetchRejectStale
)

func (s *statsCollector) recordPrefetch(event prefetchStatEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch event {
	case prefetchCandidate:
		s.current.PrefetchCandidates++
	case prefetchAccepted:
		s.current.PrefetchAccepted++
	case prefetchAttempt:
		s.current.PrefetchAttempts++
	case prefetchComplete:
		s.current.PrefetchCompleted++
	case prefetchError:
		s.current.PrefetchErrors++
	case prefetchTimeout:
		s.current.PrefetchTimeouts++
	case prefetchRejectLowConfidence:
		s.current.PrefetchRejectedLowConfidence++
	case prefetchRejectUnbound:
		s.current.PrefetchRejectedUnbound++
	case prefetchRejectDuplicate:
		s.current.PrefetchRejectedDuplicate++
	case prefetchRejectQueueFull:
		s.current.PrefetchRejectedQueueFull++
	case prefetchRejectStale:
		s.current.PrefetchRejectedStale++
	}
}

func (s *statsCollector) recordBinding(accepted bool, rejectionReason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.BindingAttempts++
	if accepted {
		s.current.BindingAccepted++
		return
	}
	if rejectionReason == "binding confidence below threshold" {
		s.current.BindingRejectedLowConfidence++
		return
	}
	s.current.BindingRejectedUnbound++
}

func (s *statsCollector) record(ev queryEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.observe {
		s.current.QueriesTotal++
		if ev.parseErr {
			s.current.ParseErrors++
		} else {
			switch ev.operation {
			case core.OpSelect:
				s.current.SelectsTotal++
			case core.OpWrite:
				s.current.WritesTotal++
			}
		}
	}
	if ev.cacheHit {
		s.current.CacheHits++
	}
	if ev.cacheMiss {
		s.current.CacheMisses++
	}
	if ev.cacheReject {
		s.current.CacheRejected++
	}
	if ev.cacheInvalidate {
		s.current.CacheInvalidations++
	}
}

func (s *statsCollector) dropped() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.EventsDropped++
}

func (s *statsCollector) recordPrediction(predictions []core.Prediction, actual core.TemplateID) {
	if len(predictions) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.PredictionsEvaluated++
	s.current.PredictionsTotal += uint64(len(predictions))
	if predictions[0].Source == "structural_fallback" {
		s.current.StructuralFallbackEvaluated++
		if predictions[0].TemplateID == actual {
			s.structuralAt1Hit++
		}
	}
	if predictions[0].TemplateID == actual {
		s.predictionsAt1Hit++
	}
	for i := 0; i < len(predictions) && i < 3; i++ {
		if predictions[i].TemplateID == actual {
			s.predictionsAt3Hit++
			break
		}
	}
}
