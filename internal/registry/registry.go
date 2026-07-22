package registry

import (
	"errors"
	"sort"
	"sync"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

var ErrEmptyFingerprint = errors.New("empty template fingerprint")

type TemplateRegistry struct {
	mu     sync.RWMutex
	byHash map[uint64]core.TemplateID
	byID   map[core.TemplateID]core.Template
	nextID core.TemplateID
}

type Snapshot struct {
	Templates []core.Template
	NextID    core.TemplateID
}

func New() *TemplateRegistry {
	return &TemplateRegistry{
		byHash: make(map[uint64]core.TemplateID),
		byID:   make(map[core.TemplateID]core.Template),
		nextID: 1,
	}
}

func (r *TemplateRegistry) GetOrCreate(meta core.Template) (core.TemplateID, bool, error) {
	if meta.FingerprintHash == 0 {
		return 0, false, ErrEmptyFingerprint
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if id, ok := r.byHash[meta.FingerprintHash]; ok {
		existing := r.byID[id]
		if meta.ExecutableSQLReady {
			existing.ExecutableSQL = meta.ExecutableSQL
			existing.ExecutableSQLReady = true
			r.byID[id] = existing
		}
		return id, false, nil
	}
	id := r.nextID
	r.nextID++
	meta.ID = id
	r.byHash[meta.FingerprintHash] = id
	r.byID[id] = meta
	return id, true, nil
}

func (r *TemplateRegistry) Get(id core.TemplateID) (core.Template, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	meta, ok := r.byID[id]
	return meta, ok
}

func (r *TemplateRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byID)
}

func (r *TemplateRegistry) Snapshot() Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	templates := make([]core.Template, 0, len(r.byID))
	for _, template := range r.byID {
		templates = append(templates, cloneTemplate(template))
	}
	sort.Slice(templates, func(i, j int) bool {
		return templates[i].ID < templates[j].ID
	})
	return Snapshot{Templates: templates, NextID: r.nextID}
}

func (r *TemplateRegistry) Restore(snapshot Snapshot) error {
	byHash := make(map[uint64]core.TemplateID, len(snapshot.Templates))
	byID := make(map[core.TemplateID]core.Template, len(snapshot.Templates))
	nextID := snapshot.NextID
	if nextID == 0 {
		nextID = 1
	}
	for _, template := range snapshot.Templates {
		if template.ID == 0 || template.FingerprintHash == 0 {
			return errors.New("invalid persisted template")
		}
		if _, exists := byID[template.ID]; exists {
			return errors.New("duplicate persisted template id")
		}
		if _, exists := byHash[template.FingerprintHash]; exists {
			return errors.New("duplicate persisted template fingerprint")
		}
		byID[template.ID] = cloneTemplate(template)
		byHash[template.FingerprintHash] = template.ID
		if template.ID >= nextID {
			nextID = template.ID + 1
		}
	}
	r.mu.Lock()
	r.byHash = byHash
	r.byID = byID
	r.nextID = nextID
	r.mu.Unlock()
	return nil
}

func cloneTemplate(template core.Template) core.Template {
	template.ArgNames = append([]string(nil), template.ArgNames...)
	template.ReadTables = append([]string(nil), template.ReadTables...)
	template.WriteTables = append([]string(nil), template.WriteTables...)
	if template.StructuralFeatures != nil {
		features := make(core.FeatureMap, len(template.StructuralFeatures))
		for key, weight := range template.StructuralFeatures {
			features[key] = weight
		}
		template.StructuralFeatures = features
	}
	return template
}
