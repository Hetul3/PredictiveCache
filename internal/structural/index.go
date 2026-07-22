package structural

import (
	"sort"
	"sync"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

type TransitionSource interface {
	PredictFromTemplate(templateID core.TemplateID, route string, limit int) []core.Prediction
}

type Config struct {
	MaxTemplates           int
	MaxFeaturesPerTemplate int
	MinSimilarity          float64
}

type Index struct {
	mu             sync.RWMutex
	maxTemplates   int
	maxFeatures    int
	minSimilarity  float64
	features       map[core.TemplateID]core.FeatureMap
	postings       map[string]map[core.TemplateID]struct{}
	insertionOrder []core.TemplateID
}

func New(cfg Config) *Index {
	if cfg.MaxTemplates <= 0 {
		cfg.MaxTemplates = 10000
	}
	if cfg.MaxFeaturesPerTemplate <= 0 {
		cfg.MaxFeaturesPerTemplate = 128
	}
	if cfg.MinSimilarity < 0 {
		cfg.MinSimilarity = 0
	}
	return &Index{
		maxTemplates:  cfg.MaxTemplates,
		maxFeatures:   cfg.MaxFeaturesPerTemplate,
		minSimilarity: cfg.MinSimilarity,
		features:      make(map[core.TemplateID]core.FeatureMap),
		postings:      make(map[string]map[core.TemplateID]struct{}),
	}
}

func (idx *Index) Add(id core.TemplateID, features core.FeatureMap) {
	if id == 0 || len(features) == 0 {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if _, exists := idx.features[id]; exists {
		idx.removeLocked(id)
	} else {
		for len(idx.features) >= idx.maxTemplates && len(idx.insertionOrder) > 0 {
			idx.removeLocked(idx.insertionOrder[0])
		}
	}
	cloned := cloneFeatures(features, idx.maxFeatures)
	idx.features[id] = cloned
	idx.insertionOrder = append(idx.insertionOrder, id)
	for feature := range cloned {
		posting := idx.postings[feature]
		if posting == nil {
			posting = make(map[core.TemplateID]struct{})
			idx.postings[feature] = posting
		}
		posting[id] = struct{}{}
	}
}

func (idx *Index) Nearest(exclude core.TemplateID, query core.FeatureMap, limit int) []core.StructuralNeighbor {
	if len(query) == 0 {
		return nil
	}
	if limit <= 0 {
		limit = 3
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	candidates := make(map[core.TemplateID]struct{})
	for feature := range query {
		for id := range idx.postings[feature] {
			if id != exclude {
				candidates[id] = struct{}{}
			}
		}
	}
	neighbors := make([]core.StructuralNeighbor, 0, len(candidates))
	for id := range candidates {
		score, overlap := WeightedJaccard(query, idx.features[id])
		if score < idx.minSimilarity {
			continue
		}
		neighbors = append(neighbors, core.StructuralNeighbor{
			TemplateID: id,
			Similarity: score,
			Overlap:    overlap,
		})
	}
	sort.Slice(neighbors, func(i, j int) bool {
		if neighbors[i].Similarity == neighbors[j].Similarity {
			return neighbors[i].TemplateID < neighbors[j].TemplateID
		}
		return neighbors[i].Similarity > neighbors[j].Similarity
	})
	if len(neighbors) > limit {
		neighbors = neighbors[:limit]
	}
	return neighbors
}

func WeightedJaccard(left, right core.FeatureMap) (float64, []string) {
	if len(left) == 0 && len(right) == 0 {
		return 0, nil
	}
	keys := make(map[string]struct{}, len(left)+len(right))
	for key := range left {
		keys[key] = struct{}{}
	}
	for key := range right {
		keys[key] = struct{}{}
	}
	var intersection, union float64
	overlap := make([]string, 0)
	for key := range keys {
		lw, rw := left[key], right[key]
		if lw < rw {
			intersection += lw
			union += rw
		} else {
			intersection += rw
			union += lw
		}
		if lw > 0 && rw > 0 {
			overlap = append(overlap, key)
		}
	}
	sort.Strings(overlap)
	if union == 0 {
		return 0, overlap
	}
	return intersection / union, overlap
}

func BorrowTransitions(index *Index, source TransitionSource, current core.Template, route string, neighborLimit int, predictionLimit int, penalty float64) ([]core.Prediction, []core.StructuralNeighbor) {
	if predictionLimit <= 0 {
		predictionLimit = 3
	}
	neighbors := index.Nearest(current.ID, current.StructuralFeatures, neighborLimit)
	byTarget := make(map[core.TemplateID]core.Prediction)
	for _, neighbor := range neighbors {
		for _, transition := range source.PredictFromTemplate(neighbor.TemplateID, route, predictionLimit) {
			score := neighbor.Similarity * transition.Probability * penalty
			existing, exists := byTarget[transition.TemplateID]
			if exists && existing.Confidence >= score {
				continue
			}
			byTarget[transition.TemplateID] = core.Prediction{
				TemplateID:           transition.TemplateID,
				Probability:          score,
				Confidence:           score,
				Source:               "structural_fallback",
				BorrowedFrom:         neighbor.TemplateID,
				StructuralSimilarity: neighbor.Similarity,
				StructuralOverlap:    append([]string(nil), neighbor.Overlap...),
			}
		}
	}
	predictions := make([]core.Prediction, 0, len(byTarget))
	for _, prediction := range byTarget {
		predictions = append(predictions, prediction)
	}
	sort.Slice(predictions, func(i, j int) bool {
		if predictions[i].Confidence == predictions[j].Confidence {
			return predictions[i].TemplateID < predictions[j].TemplateID
		}
		return predictions[i].Confidence > predictions[j].Confidence
	})
	if len(predictions) > predictionLimit {
		predictions = predictions[:predictionLimit]
	}
	return predictions, neighbors
}

func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.features)
}

func (idx *Index) FeatureCount() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	total := 0
	for _, features := range idx.features {
		total += len(features)
	}
	return total
}

func (idx *Index) Has(id core.TemplateID) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	_, ok := idx.features[id]
	return ok
}

func (idx *Index) removeLocked(id core.TemplateID) {
	features, exists := idx.features[id]
	if !exists {
		return
	}
	delete(idx.features, id)
	for feature := range features {
		posting := idx.postings[feature]
		delete(posting, id)
		if len(posting) == 0 {
			delete(idx.postings, feature)
		}
	}
	for i, candidate := range idx.insertionOrder {
		if candidate == id {
			idx.insertionOrder = append(idx.insertionOrder[:i], idx.insertionOrder[i+1:]...)
			break
		}
	}
}

func cloneFeatures(features core.FeatureMap, limit int) core.FeatureMap {
	type weightedFeature struct {
		key    string
		weight float64
	}
	ordered := make([]weightedFeature, 0, len(features))
	for key, weight := range features {
		if weight > 0 {
			ordered = append(ordered, weightedFeature{key: key, weight: weight})
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].weight == ordered[j].weight {
			return ordered[i].key < ordered[j].key
		}
		return ordered[i].weight > ordered[j].weight
	})
	if len(ordered) > limit {
		ordered = ordered[:limit]
	}
	cloned := make(core.FeatureMap, len(ordered))
	for _, feature := range ordered {
		cloned[feature.key] = feature.weight
	}
	return cloned
}
