package predictor

import (
	"errors"
	"sort"
	"sync"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

type Config struct {
	MaxOrder int
	Alpha    float64
}

type BackoffPredictor struct {
	mu       sync.RWMutex
	maxOrder int
	alpha    float64
	nodes    map[contextKey]*contextNode
}

type contextKey struct {
	Route string
	Order int
	IDs   [3]core.TemplateID
}

type contextNode struct {
	Total int
	Next  map[core.TemplateID]int
}

type ContextSnapshot struct {
	Route string
	Order int
	IDs   [3]core.TemplateID
	Total int
	Next  map[core.TemplateID]int
}

type Snapshot struct {
	Contexts []ContextSnapshot
}

func New(cfg Config) *BackoffPredictor {
	if cfg.MaxOrder <= 0 {
		cfg.MaxOrder = 3
	}
	if cfg.MaxOrder > 3 {
		cfg.MaxOrder = 3
	}
	if cfg.Alpha <= 0 {
		cfg.Alpha = 5
	}
	return &BackoffPredictor{
		maxOrder: cfg.MaxOrder,
		alpha:    cfg.Alpha,
		nodes:    make(map[contextKey]*contextNode),
	}
}

func (p *BackoffPredictor) Observe(history []core.TemplateID, route string, next core.TemplateID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, key := range p.contexts(history, route) {
		node := p.nodes[key]
		if node == nil {
			node = &contextNode{Next: make(map[core.TemplateID]int)}
			p.nodes[key] = node
		}
		node.Total++
		node.Next[next]++
	}
}

func (p *BackoffPredictor) Predict(history []core.TemplateID, route string, limit int) []core.Prediction {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if limit <= 0 {
		limit = 3
	}
	for order := min(len(history), p.maxOrder); order >= 1; order-- {
		for _, routeKey := range []string{route, ""} {
			key := makeContextKey(history, routeKey, order)
			node := p.nodes[key]
			if node == nil || node.Total == 0 {
				continue
			}
			return p.rank(node, key, limit)
		}
	}
	key := contextKey{Order: 0}
	node := p.nodes[key]
	if node == nil || node.Total == 0 {
		return nil
	}
	return p.rank(node, key, limit)
}

func (p *BackoffPredictor) ContextsObserved() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.nodes)
}

func (p *BackoffPredictor) Snapshot() Snapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	contexts := make([]ContextSnapshot, 0, len(p.nodes))
	for key, node := range p.nodes {
		next := make(map[core.TemplateID]int, len(node.Next))
		for id, count := range node.Next {
			next[id] = count
		}
		contexts = append(contexts, ContextSnapshot{
			Route: key.Route, Order: key.Order, IDs: key.IDs, Total: node.Total, Next: next,
		})
	}
	sort.Slice(contexts, func(i, j int) bool {
		if contexts[i].Route != contexts[j].Route {
			return contexts[i].Route < contexts[j].Route
		}
		if contexts[i].Order != contexts[j].Order {
			return contexts[i].Order < contexts[j].Order
		}
		for position := range contexts[i].IDs {
			if contexts[i].IDs[position] != contexts[j].IDs[position] {
				return contexts[i].IDs[position] < contexts[j].IDs[position]
			}
		}
		return false
	})
	return Snapshot{Contexts: contexts}
}

func (p *BackoffPredictor) Restore(snapshot Snapshot) error {
	nodes := make(map[contextKey]*contextNode, len(snapshot.Contexts))
	for _, persisted := range snapshot.Contexts {
		if persisted.Order < 0 || persisted.Order > p.maxOrder || persisted.Total < 0 {
			return errors.New("invalid persisted predictor context")
		}
		key := contextKey{Route: persisted.Route, Order: persisted.Order, IDs: persisted.IDs}
		if _, exists := nodes[key]; exists {
			return errors.New("duplicate persisted predictor context")
		}
		node := &contextNode{Total: persisted.Total, Next: make(map[core.TemplateID]int, len(persisted.Next))}
		total := 0
		for id, count := range persisted.Next {
			if id == 0 || count <= 0 {
				return errors.New("invalid persisted predictor transition")
			}
			node.Next[id] = count
			total += count
		}
		if total != persisted.Total {
			return errors.New("persisted predictor total mismatch")
		}
		nodes[key] = node
	}
	p.mu.Lock()
	p.nodes = nodes
	p.mu.Unlock()
	return nil
}

func (p *BackoffPredictor) HasObservedContext(history []core.TemplateID, route string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for order := min(len(history), p.maxOrder); order >= 1; order-- {
		for _, routeKey := range []string{route, ""} {
			node := p.nodes[makeContextKey(history, routeKey, order)]
			if node != nil && node.Total > 0 {
				return true
			}
		}
	}
	return false
}

func (p *BackoffPredictor) PredictFromTemplate(templateID core.TemplateID, route string, limit int) []core.Prediction {
	p.mu.RLock()
	defer p.mu.RUnlock()
	history := []core.TemplateID{templateID}
	for _, routeKey := range []string{route, ""} {
		key := makeContextKey(history, routeKey, 1)
		node := p.nodes[key]
		if node != nil && node.Total > 0 {
			return p.rank(node, key, limit)
		}
	}
	return nil
}

func (p *BackoffPredictor) contexts(history []core.TemplateID, route string) []contextKey {
	keys := []contextKey{{Order: 0}}
	maxOrder := min(len(history), p.maxOrder)
	for order := 1; order <= maxOrder; order++ {
		keys = append(keys, makeContextKey(history, "", order))
		if route != "" {
			keys = append(keys, makeContextKey(history, route, order))
		}
	}
	return keys
}

func (p *BackoffPredictor) rank(node *contextNode, key contextKey, limit int) []core.Prediction {
	predictions := make([]core.Prediction, 0, len(node.Next))
	unique := len(node.Next)
	for templateID, count := range node.Next {
		probability := (float64(count) + p.alpha/float64(max(unique, 1))) / (float64(node.Total) + p.alpha)
		source := "global"
		if key.Order > 0 && key.Route != "" {
			source = "route_context"
		} else if key.Order > 0 {
			source = "context"
		}
		predictions = append(predictions, core.Prediction{
			TemplateID:   templateID,
			Probability:  probability,
			Confidence:   probability,
			ContextOrder: key.Order,
			Source:       source,
		})
	}
	sort.Slice(predictions, func(i, j int) bool {
		if predictions[i].Probability == predictions[j].Probability {
			return predictions[i].TemplateID < predictions[j].TemplateID
		}
		return predictions[i].Probability > predictions[j].Probability
	})
	if len(predictions) > limit {
		return predictions[:limit]
	}
	return predictions
}

func makeContextKey(history []core.TemplateID, route string, order int) contextKey {
	key := contextKey{Route: route, Order: order}
	start := len(history) - order
	for i := 0; i < order; i++ {
		key.IDs[3-order+i] = history[start+i]
	}
	return key
}
