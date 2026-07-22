package predictivecache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/binder"
	"github.com/Hetul3/PredictiveCache/internal/core"
	metastore "github.com/Hetul3/PredictiveCache/internal/persistence"
	"github.com/Hetul3/PredictiveCache/internal/predictor"
	"github.com/Hetul3/PredictiveCache/internal/registry"
	"github.com/Hetul3/PredictiveCache/internal/structural"
)

const persistenceStateVersion = 1

type persistedState struct {
	Version         int
	Registry        registry.Snapshot
	Predictor       predictor.Snapshot
	Binder          binder.Snapshot
	TableVersions   map[string]uint64
	Stats           statsState
	ProcessedEvents uint64
}

type persistenceRuntime struct {
	store    *metastore.Store
	interval time.Duration
	batch    int
	dirty    chan struct{}
	stop     chan struct{}
	wg       sync.WaitGroup
	flush    func() error
	onFlush  func()
	onError  func()

	mu       sync.Mutex
	closeErr error
}

func newPersistenceRuntime(store *metastore.Store, interval time.Duration, batch int, flush func() error, onFlush, onError func()) *persistenceRuntime {
	queueSize := batch
	if queueSize > 1024 {
		queueSize = 1024
	}
	runtime := &persistenceRuntime{
		store: store, interval: interval, batch: batch,
		dirty: make(chan struct{}, queueSize), stop: make(chan struct{}),
		flush: flush, onFlush: onFlush, onError: onError,
	}
	runtime.wg.Add(1)
	go runtime.run()
	return runtime
}

func (r *persistenceRuntime) markDirty() {
	if r == nil {
		return
	}
	select {
	case r.dirty <- struct{}{}:
	default:
	}
}

func (r *persistenceRuntime) run() {
	defer r.wg.Done()
	timer := time.NewTimer(r.interval)
	defer timer.Stop()
	pending := 0
	flush := func(force bool) {
		if pending == 0 && !force {
			return
		}
		if err := r.flush(); err != nil {
			r.onError()
			r.mu.Lock()
			r.closeErr = err
			r.mu.Unlock()
		} else {
			r.onFlush()
			pending = 0
			r.mu.Lock()
			r.closeErr = nil
			r.mu.Unlock()
		}
	}
	for {
		select {
		case <-r.dirty:
			pending++
			if pending >= r.batch {
				flush(false)
				resetTimer(timer, r.interval)
			}
		case <-timer.C:
			flush(false)
			timer.Reset(r.interval)
		case <-r.stop:
			flush(true)
			return
		}
	}
}

func (r *persistenceRuntime) close() error {
	if r == nil {
		return nil
	}
	close(r.stop)
	r.wg.Wait()
	storeErr := r.store.Close()
	r.mu.Lock()
	err := errors.Join(r.closeErr, storeErr)
	r.mu.Unlock()
	return err
}

func resetTimer(timer *time.Timer, interval time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(interval)
}

func (c *Client) initializePersistence(cfg options) error {
	if cfg.logDir == "" {
		return nil
	}
	store, recovered, err := metastore.Open(cfg.logDir)
	if err != nil {
		return err
	}
	if recovered {
		c.stats.recordPersistenceRecovery()
	}
	payload, loadErr := store.Load(context.Background())
	needsRewrite := recovered || loadErr != nil
	if loadErr != nil {
		c.stats.recordPersistenceError()
		c.stats.recordPersistenceRecovery()
	} else if len(payload) > 0 {
		if err := c.restorePersistedState(payload, cfg); err != nil {
			c.stats.recordPersistenceError()
			c.stats.recordPersistenceRecovery()
			needsRewrite = true
		} else {
			c.stats.recordPersistenceLoad()
		}
	}
	c.persistence = newPersistenceRuntime(
		store,
		cfg.persistenceInterval,
		cfg.persistenceBatchSize,
		c.flushPersistence,
		c.stats.recordPersistenceFlush,
		c.stats.recordPersistenceError,
	)
	if needsRewrite {
		c.persistence.markDirty()
	}
	return nil
}

func (c *Client) restorePersistedState(payload []byte, cfg options) error {
	var state persistedState
	if err := json.Unmarshal(payload, &state); err != nil {
		return fmt.Errorf("decode persistence state: %w", err)
	}
	if state.Version != persistenceStateVersion {
		return fmt.Errorf("unsupported persistence state version %d", state.Version)
	}
	if err := validatePersistedReferences(state); err != nil {
		return err
	}
	restoredRegistry := registry.New()
	if err := restoredRegistry.Restore(state.Registry); err != nil {
		return err
	}
	restoredPredictor := predictor.New(predictor.Config{MaxOrder: cfg.maxContextOrder, Alpha: cfg.predictorAlpha})
	if err := restoredPredictor.Restore(state.Predictor); err != nil {
		return err
	}
	restoredBinder := binder.New(binder.Config{
		MinTrials: cfg.bindingMinTrials, ConfidenceThreshold: cfg.bindingConfidence, MaxRules: cfg.maxBindingRules,
	})
	if err := restoredBinder.Restore(state.Binder); err != nil {
		return err
	}
	c.registry = restoredRegistry
	c.predictor = restoredPredictor
	c.binder = restoredBinder
	c.cache.versions.restore(state.TableVersions)
	c.stats.restorePersistence(state.Stats)
	c.processedEvents.Store(state.ProcessedEvents)
	c.structuralIndex = structural.New(structural.Config{
		MaxTemplates: cfg.maxStructuralTemplates, MaxFeaturesPerTemplate: cfg.maxStructuralFeatures,
		MinSimilarity: cfg.structuralMinSimilarity,
	})
	if c.structuralEnabled {
		for _, template := range state.Registry.Templates {
			c.indexTemplate(template)
		}
	}
	return nil
}

func validatePersistedReferences(state persistedState) error {
	templates := make(map[core.TemplateID]struct{}, len(state.Registry.Templates))
	for _, template := range state.Registry.Templates {
		templates[template.ID] = struct{}{}
	}
	requireTemplate := func(id core.TemplateID) error {
		if id == 0 {
			return nil
		}
		if _, ok := templates[id]; !ok {
			return fmt.Errorf("persisted state references missing template %d", id)
		}
		return nil
	}
	for _, context := range state.Predictor.Contexts {
		for _, id := range context.IDs {
			if err := requireTemplate(id); err != nil {
				return err
			}
		}
		for id := range context.Next {
			if err := requireTemplate(id); err != nil {
				return err
			}
		}
	}
	for _, rule := range state.Binder.Rules {
		if err := requireTemplate(rule.FromTemplate); err != nil {
			return err
		}
		if err := requireTemplate(rule.ToTemplate); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) flushPersistence() error {
	if c.persistence == nil {
		return nil
	}
	_, _, prefetchHits, prefetchWasted, staleMisses := c.cache.stats()
	state := persistedState{
		Version:         persistenceStateVersion,
		Predictor:       c.predictor.Snapshot(),
		Binder:          c.binder.Snapshot(),
		TableVersions:   c.cache.versions.all(),
		Stats:           c.stats.persistenceState(prefetchHits, prefetchWasted, staleMisses),
		ProcessedEvents: c.processedEvents.Load(),
	}
	// Registry is captured last because registration precedes every transition.
	state.Registry = c.registry.Snapshot()
	if !c.persistRawSQL {
		for i := range state.Registry.Templates {
			state.Registry.Templates[i].ExecutableSQL = ""
			state.Registry.Templates[i].ExecutableSQLReady = false
		}
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode persistence state: %w", err)
	}
	metrics, err := json.Marshal(state.Stats.Current)
	if err != nil {
		return fmt.Errorf("encode metrics snapshot: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.persistence.store.Save(ctx, payload, metrics)
}

func (c *Client) markPersistenceDirty() {
	if c.persistence != nil {
		c.persistence.markDirty()
	}
}
