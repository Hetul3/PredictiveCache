package predictivecache

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/binder"
	"github.com/Hetul3/PredictiveCache/internal/core"
	"github.com/Hetul3/PredictiveCache/internal/parser"
	"github.com/Hetul3/PredictiveCache/internal/predictor"
	"github.com/Hetul3/PredictiveCache/internal/registry"
	"github.com/Hetul3/PredictiveCache/internal/structural"
)

// ErrClientClosed is returned when an operation starts after Client.Close.
var ErrClientClosed = errors.New("predictivecache client is closed")

// Client wraps database/sql query execution, exact caching, online transition
// learning, and optional predictive prefetching.
type Client struct {
	db                           *sql.DB
	ownDB                        bool
	parser                       normalizer
	registry                     *registry.TemplateRegistry
	cache                        *resultCache
	predictor                    *predictor.BackoffPredictor
	binder                       *binder.Learner
	maxPredictions               int
	bindingConfidence            float64
	prefetchEnabled              bool
	minPrefetchEvents            int
	predictionConfidence         float64
	prefetch                     *prefetchScheduler
	tableDependenciesSupported   bool
	structuralEnabled            bool
	structuralIndex              *structural.Index
	structuralPenalty            float64
	structuralPrefetchConfidence float64
	maxStructuralNeighbors       int
	maxSessions                  int
	sessionsMu                   sync.RWMutex
	sessions                     map[string]sessionState
	sessionClock                 uint64
	events                       chan queryEvent
	done                         chan struct{}
	wg                           sync.WaitGroup
	stats                        statsCollector
	processedEvents              atomic.Uint64
	lifecycleMu                  sync.RWMutex
	emitMu                       sync.Mutex
	closed                       bool
	closeErr                     error
	closeComplete                chan struct{}
	persistence                  *persistenceRuntime
	persistRawSQL                bool
}

type queryEvent struct {
	observe         bool
	parseErr        bool
	operation       core.Operation
	templateID      core.TemplateID
	sessionID       string
	route           string
	tenant          string
	args            []core.ArgValue
	bindValues      map[string]string
	bindTypes       map[string]string
	bindRaw         map[string]any
	cacheHit        bool
	cacheMiss       bool
	cacheSet        bool
	cacheReject     bool
	cacheInvalidate bool
}

// ExplainResult describes how the client normalized a query and what it would
// predict next. Explain does not execute a query or advance session history.
type ExplainResult struct {
	Template             Template
	Cacheable            bool
	PredictionCandidates []Prediction
	PredictionSource     string
	ContextHistory       []TemplateID
	BindingCandidates    []BindingExplain
	StructuralNeighbors  []StructuralNeighbor
}

type sessionState struct {
	History      []core.TemplateID
	LastSeen     uint64
	LastEvent    core.QueryEvent
	HasLastEvent bool
	RecentValues map[string]string
	RecentTypes  map[string]string
	RecentRaw    map[string]any
}

// Open creates a database/sql connection and wraps it. Closing the returned
// client also closes the database handle.
func Open(driverName string, dsn string, opts ...Option) (*Client, error) {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, err
	}
	client, err := newClient(db, true, DialectPostgres, opts...)
	if err != nil {
		db.Close()
		return nil, err
	}
	return client, nil
}

// Wrap adds caching and learning to an existing database/sql handle. Closing
// the returned client does not close db.
func Wrap(db *sql.DB, dialect Dialect, opts ...Option) (*Client, error) {
	if db == nil {
		return nil, errors.New("nil db")
	}
	return newClient(db, false, dialect, opts...)
}

func newClient(db *sql.DB, ownDB bool, dialect Dialect, opts ...Option) (*Client, error) {
	cfg := defaultOptions(dialect)
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.dialect != DialectPostgres {
		return nil, errors.New("unsupported dialect")
	}
	client := &Client{
		db:                         db,
		ownDB:                      ownDB,
		parser:                     cfg.parser,
		registry:                   registry.New(),
		cache:                      newResultCache(cfg.cacheTTL, cfg.maxCacheBytes, cfg.maxEntryBytes, cfg.maxCacheRows),
		predictor:                  predictor.New(predictor.Config{MaxOrder: cfg.maxContextOrder, Alpha: cfg.predictorAlpha}),
		binder:                     binder.New(binder.Config{MinTrials: cfg.bindingMinTrials, ConfidenceThreshold: cfg.bindingConfidence, MaxRules: cfg.maxBindingRules}),
		maxPredictions:             cfg.maxPredictions,
		bindingConfidence:          cfg.bindingConfidence,
		prefetchEnabled:            cfg.prefetchEnabled,
		minPrefetchEvents:          cfg.minPrefetchEvents,
		predictionConfidence:       cfg.predictionConfidence,
		tableDependenciesSupported: parser.TableDependenciesSupported(),
		structuralEnabled:          cfg.structuralEnabled && parser.StructuralFeaturesSupported(),
		structuralIndex: structural.New(structural.Config{
			MaxTemplates:           cfg.maxStructuralTemplates,
			MaxFeaturesPerTemplate: cfg.maxStructuralFeatures,
			MinSimilarity:          cfg.structuralMinSimilarity,
		}),
		structuralPenalty:            cfg.structuralPenalty,
		structuralPrefetchConfidence: cfg.structuralPrefetchConfidence,
		maxStructuralNeighbors:       cfg.maxStructuralNeighbors,
		maxSessions:                  cfg.maxSessions,
		sessions:                     make(map[string]sessionState),
		events:                       make(chan queryEvent, cfg.eventChannelSize),
		done:                         make(chan struct{}),
		closeComplete:                make(chan struct{}),
		persistRawSQL:                cfg.persistRawSQL,
	}
	if cfg.prefetchEnabled {
		client.prefetch = newPrefetchScheduler(db, client.cache, &client.stats, cfg)
	}
	if err := client.initializePersistence(cfg); err != nil {
		if client.prefetch != nil {
			client.prefetch.close()
		}
		if ownDB {
			db.Close()
		}
		return nil, err
	}
	client.wg.Add(1)
	go client.processEvents()
	return client, nil
}

// QueryContext executes a query or returns an exact cached result. Its Rows
// type follows the common database/sql Rows methods and reports cache origin.
func (c *Client) QueryContext(ctx context.Context, query string, args ...any) (*Rows, error) {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.closed {
		return nil, ErrClientClosed
	}
	meta, parseErr := c.normalize(query, args)
	requestMeta := requestMetadataFromContext(ctx)
	if parseErr == nil && meta.Operation == core.OpSelect && meta.Cacheable {
		normalizedArgs := normalizeArgs(meta, query, args)
		key := core.NewCacheKey(meta.ID, normalizedArgs)
		generation, tableVersions := c.cache.captureVersions(meta.ReadTables)
		if cached, ok := c.cache.get(key, time.Now()); ok {
			c.emitObservation(meta, nil, requestMeta, normalizedArgs, true, false, false)
			return &Rows{source: &cachedRowsSource{result: cached}}, nil
		}
		rows, err := c.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		columns, err := rows.Columns()
		if err != nil {
			rows.Close()
			return nil, err
		}
		c.emitObservation(meta, nil, requestMeta, normalizedArgs, false, true, false)
		recorder := newRowRecorder(columns, c.cache.maxRows)
		return &Rows{source: &liveRowsSource{
			rows:     rows,
			recorder: recorder,
			onSuccess: func(columns []string, rows [][]driver.Value) {
				if c.cache.setAtVersions(key, columns, rows, time.Now(), generation, tableVersions) {
					c.emitMaintenance(false, false)
				} else {
					c.emitMaintenance(true, false)
				}
			},
		}}, nil
	}
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	if parseErr == nil && meta.Operation == core.OpWrite {
		normalizedArgs := normalizeArgs(meta, query, args)
		return &Rows{source: &liveRowsSource{
			rows: rows,
			onClose: func() {
				c.invalidateTemplate(meta)
				c.emitObservation(meta, nil, requestMeta, normalizedArgs, false, false, true)
			},
		}}, nil
	}
	c.emitObservation(meta, parseErr, requestMeta, normalizeArgs(meta, query, args), false, false, false)
	return &Rows{source: &liveRowsSource{rows: rows}}, nil
}

// QueryRowContext executes a query expected to return at most one consumed row.
func (c *Client) QueryRowContext(ctx context.Context, query string, args ...any) *Row {
	rows, err := c.QueryContext(ctx, query, args...)
	return &Row{rows: rows, err: err}
}

// ExecContext executes a statement and invalidates affected cached reads after
// a successful write.
func (c *Client) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.closed {
		return nil, ErrClientClosed
	}
	meta, parseErr := c.normalize(query, args)
	requestMeta := requestMetadataFromContext(ctx)
	result, err := c.db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	if parseErr == nil && meta.Operation == core.OpWrite {
		c.invalidateTemplate(meta)
		c.emitObservation(meta, nil, requestMeta, normalizeArgs(meta, query, args), false, false, true)
		return result, nil
	}
	if parseErr != nil || meta.Operation == core.OpUtility {
		c.cache.clear()
		c.stats.recordFullInvalidation()
		c.emitObservation(meta, parseErr, requestMeta, normalizeArgs(meta, query, args), false, false, true)
		return result, nil
	}
	c.emitObservation(meta, parseErr, requestMeta, normalizeArgs(meta, query, args), false, false, false)
	return result, nil
}

func (c *Client) invalidateTemplate(meta core.Template) {
	if meta.TableDependenciesKnown && len(meta.WriteTables) > 0 {
		c.cache.versions.increment(meta.WriteTables)
		c.stats.recordTableInvalidation(len(meta.WriteTables))
		return
	}
	c.cache.clear()
	c.stats.recordFullInvalidation()
}

// Explain normalizes query and returns current prediction and binding details
// without executing SQL or advancing learned session history.
func (c *Client) Explain(ctx context.Context, query string, args ...any) (*ExplainResult, error) {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.closed {
		return nil, ErrClientClosed
	}
	meta, err := c.parser.Normalize(query, args)
	if err != nil {
		return nil, err
	}
	id, created, err := c.registry.GetOrCreate(meta)
	if err != nil {
		return nil, err
	}
	meta.ID = id
	c.indexTemplate(meta)
	if created {
		c.markPersistenceDirty()
	}
	requestMeta := requestMetadataFromContext(ctx)
	history := c.sessionHistory(sessionKey(requestMeta))
	hypothetical := appendHistory(history, meta.ID, 3)
	predictions, neighbors := c.predictNext(hypothetical, predictorRoute(requestMeta), c.maxPredictions)
	state := c.sessionSnapshot(sessionKey(requestMeta))
	currentEvent := core.QueryEvent{
		TemplateID: meta.ID,
		Operation:  meta.Operation,
		Args:       normalizeArgs(meta, query, args),
	}
	recentValues := cloneStringMap(state.RecentValues)
	recentTypes := cloneStringMap(state.RecentTypes)
	recentRaw := cloneRawMap(state.RecentRaw)
	addRecentValues(recentValues, currentEvent.Args)
	addRecentTypes(recentTypes, currentEvent.Args)
	addRecentRaw(recentRaw, currentEvent.Args)
	bindings := c.buildBindings(predictions, currentEvent, requestMeta.BindValues, requestMeta.BindTypes, requestMeta.BindRaw, recentValues, recentTypes, recentRaw)
	source := "none"
	if len(predictions) > 0 {
		source = predictions[0].Source
	}
	return &ExplainResult{
		Template:             publicTemplate(meta),
		Cacheable:            meta.Cacheable,
		PredictionCandidates: publicPredictions(predictions),
		PredictionSource:     source,
		ContextHistory:       publicTemplateIDs(hypothetical),
		BindingCandidates:    bindings,
		StructuralNeighbors:  publicStructuralNeighbors(neighbors),
	}, nil
}

// Stats returns a point-in-time copy of client metrics.
func (c *Client) Stats() StatsSnapshot {
	entries, bytes, prefetchHits, prefetchWasted, staleMisses := c.cache.stats()
	return c.stats.snapshot(
		int64(c.registry.Count()),
		entries,
		bytes,
		int64(c.predictor.ContextsObserved()),
		int64(c.sessionCount()),
		int64(c.binder.RulesLearned()),
		prefetchHits,
		prefetchWasted,
		staleMisses,
		int64(c.structuralIndex.Len()),
	)
}

// InvalidateTables marks cached results that depend on the named tables stale.
// Applications should call this when writes occur outside PredictiveCache.
func (c *Client) InvalidateTables(tables ...string) error {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.closed {
		return ErrClientClosed
	}
	tables = normalizeInvalidationTables(tables)
	if len(tables) == 0 {
		return nil
	}
	if !c.tableDependenciesSupported {
		c.cache.clear()
		c.stats.recordExternalFullInvalidation()
		return nil
	}
	c.cache.versions.increment(tables)
	c.stats.recordExternalTableInvalidation(len(tables))
	c.markPersistenceDirty()
	return nil
}

// InvalidateAll clears all cached results and invalidates in-flight prefetches.
func (c *Client) InvalidateAll() error {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.closed {
		return ErrClientClosed
	}
	c.cache.clear()
	c.stats.recordExternalFullInvalidation()
	c.markPersistenceDirty()
	return nil
}

// Close drains asynchronous work, flushes enabled persistence, and releases
// resources. It is safe to call more than once.
func (c *Client) Close() error {
	c.lifecycleMu.Lock()
	if c.closed {
		complete := c.closeComplete
		c.lifecycleMu.Unlock()
		<-complete
		c.lifecycleMu.RLock()
		defer c.lifecycleMu.RUnlock()
		return c.closeErr
	}
	c.emitMu.Lock()
	c.closed = true
	close(c.done)
	close(c.events)
	c.emitMu.Unlock()
	c.lifecycleMu.Unlock()

	c.wg.Wait()
	if c.prefetch != nil {
		c.prefetch.close()
	}
	persistenceErr := error(nil)
	if c.persistence != nil {
		persistenceErr = c.persistence.close()
	}
	if c.ownDB {
		c.closeErr = c.db.Close()
	}
	c.closeErr = errors.Join(c.closeErr, persistenceErr)
	c.lifecycleMu.Lock()
	close(c.closeComplete)
	err := c.closeErr
	c.lifecycleMu.Unlock()
	return err
}

func (c *Client) normalize(query string, args []any) (core.Template, error) {
	meta, err := c.parser.Normalize(query, args)
	if err != nil {
		return core.Template{}, err
	}
	id, created, err := c.registry.GetOrCreate(meta)
	if err != nil {
		return core.Template{}, err
	}
	meta.ID = id
	c.indexTemplate(meta)
	if created {
		c.markPersistenceDirty()
	}
	return meta, nil
}

func (c *Client) emitObservation(meta core.Template, parseErr error, requestMeta requestMetadata, args []core.ArgValue, cacheHit bool, cacheMiss bool, invalidate bool) {
	ev := queryEvent{
		observe:         true,
		operation:       meta.Operation,
		templateID:      meta.ID,
		sessionID:       requestMeta.SessionID,
		route:           requestMeta.Route,
		tenant:          requestMeta.Tenant,
		args:            cloneArgValues(args),
		bindValues:      cloneStringMap(requestMeta.BindValues),
		bindTypes:       cloneStringMap(requestMeta.BindTypes),
		bindRaw:         cloneRawMap(requestMeta.BindRaw),
		cacheHit:        cacheHit,
		cacheMiss:       cacheMiss,
		cacheInvalidate: invalidate,
	}
	if parseErr != nil {
		ev.parseErr = true
	}
	c.emitEvent(ev)
}

func (c *Client) emitMaintenance(reject bool, invalidate bool) {
	ev := queryEvent{
		cacheReject:     reject,
		cacheInvalidate: invalidate,
	}
	c.emitEvent(ev)
}

func (c *Client) emitEvent(ev queryEvent) {
	c.emitMu.Lock()
	defer c.emitMu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.events <- ev:
	default:
		c.stats.dropped()
	}
}

func (c *Client) processEvents() {
	defer c.wg.Done()
	for ev := range c.events {
		c.stats.record(ev)
		c.markPersistenceDirty()
		if !ev.observe || ev.parseErr || ev.templateID == 0 {
			continue
		}
		if ev.operation == core.OpUtility {
			continue
		}
		c.processedEvents.Add(1)
		key := sessionKey(requestMetadata{SessionID: ev.sessionID, Tenant: ev.tenant})
		state := c.sessionSnapshot(key)
		history := state.History
		currentEvent := core.QueryEvent{
			TemplateID: ev.templateID,
			Operation:  ev.operation,
			Args:       cloneArgValues(ev.args),
		}
		if len(history) > 0 {
			predictions, _ := c.predictNext(history, predictorRoute(requestMetadata{Route: ev.route, Tenant: ev.tenant}), c.maxPredictions)
			c.stats.recordPrediction(predictions, ev.templateID)
			if state.HasLastEvent {
				c.evaluateBindings(predictions, state.LastEvent, ev.bindValues, ev.bindTypes, ev.bindRaw, state.RecentValues, state.RecentTypes, state.RecentRaw)
			}
		}
		if state.HasLastEvent {
			c.binder.ObserveTransition(state.LastEvent, currentEvent)
		}
		c.predictor.Observe(history, predictorRoute(requestMetadata{Route: ev.route, Tenant: ev.tenant}), ev.templateID)
		recentValues := cloneStringMap(state.RecentValues)
		recentTypes := cloneStringMap(state.RecentTypes)
		recentRaw := cloneRawMap(state.RecentRaw)
		addRecentValues(recentValues, currentEvent.Args)
		addRecentTypes(recentTypes, currentEvent.Args)
		addRecentRaw(recentRaw, currentEvent.Args)
		newState := sessionState{
			History:      appendHistory(history, ev.templateID, 3),
			LastEvent:    currentEvent,
			HasLastEvent: true,
			RecentValues: recentValues,
			RecentTypes:  recentTypes,
			RecentRaw:    recentRaw,
		}
		c.setSessionState(key, newState)
		c.schedulePrefetch(newState, requestMetadata{
			SessionID:  ev.sessionID,
			Route:      ev.route,
			Tenant:     ev.tenant,
			BindValues: cloneStringMap(ev.bindValues),
			BindTypes:  cloneStringMap(ev.bindTypes),
			BindRaw:    cloneRawMap(ev.bindRaw),
		})
	}
}

var _ normalizer = (*parser.PostgresParser)(nil)

var literalValueRE = regexp.MustCompile(`'([^']|'')*'|\b\d+(?:\.\d+)?\b`)

func normalizeArgs(meta core.Template, query string, args []any) []core.ArgValue {
	if len(args) == 0 {
		literals := literalValueRE.FindAllString(query, -1)
		out := make([]core.ArgValue, len(literals))
		for i, literal := range literals {
			name := "arg"
			if i < len(meta.ArgNames) && meta.ArgNames[i] != "" {
				name = meta.ArgNames[i]
			}
			out[i] = core.ArgValue{
				Position: i,
				Name:     name,
				Type:     literalArgType(literal),
				Value:    literal,
				Raw:      rawLiteralValue(literal),
			}
		}
		return out
	}
	out := make([]core.ArgValue, len(args))
	for i, arg := range args {
		name := "arg"
		if i < len(meta.ArgNames) && meta.ArgNames[i] != "" {
			name = meta.ArgNames[i]
		}
		out[i] = core.ArgValue{
			Position: i,
			Name:     name,
			Type:     normalizedArgType(arg),
			Value:    fmt.Sprint(arg),
			Raw:      cloneRawValue(arg),
		}
	}
	return out
}

func normalizedArgType(value any) string {
	switch value.(type) {
	case nil:
		return "nil"
	case string:
		return "string"
	case []byte:
		return "bytes"
	case bool:
		return "bool"
	case int, int8, int16, int32, int64:
		return "int"
	case uint, uint8, uint16, uint32, uint64:
		return "uint"
	case float32, float64:
		return "float"
	case time.Time:
		return "time"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func literalArgType(literal string) string {
	if len(literal) > 0 && literal[0] == '\'' {
		return "string"
	}
	return "number"
}

func rawLiteralValue(literal string) any {
	if len(literal) > 1 && literal[0] == '\'' && literal[len(literal)-1] == '\'' {
		return strings.ReplaceAll(literal[1:len(literal)-1], "''", "'")
	}
	if strings.Contains(literal, ".") {
		if value, err := strconv.ParseFloat(literal, 64); err == nil {
			return value
		}
	}
	if value, err := strconv.ParseInt(literal, 10, 64); err == nil {
		return value
	}
	return literal
}

func sessionKey(meta requestMetadata) string {
	sessionID := meta.SessionID
	if sessionID == "" {
		sessionID = "__global__"
	}
	return meta.Tenant + "\x00" + sessionID
}

func predictorRoute(meta requestMetadata) string {
	if meta.Tenant == "" {
		return meta.Route
	}
	return meta.Tenant + "\x00" + meta.Route
}

func (c *Client) sessionHistory(key string) []core.TemplateID {
	return c.sessionSnapshot(key).History
}

func (c *Client) sessionSnapshot(key string) sessionState {
	c.sessionsMu.RLock()
	defer c.sessionsMu.RUnlock()
	state := c.sessions[key]
	state.History = append([]core.TemplateID(nil), state.History...)
	state.LastEvent.Args = cloneArgValues(state.LastEvent.Args)
	state.RecentValues = cloneStringMap(state.RecentValues)
	state.RecentTypes = cloneStringMap(state.RecentTypes)
	state.RecentRaw = cloneRawMap(state.RecentRaw)
	return state
}

func (c *Client) setSessionState(key string, state sessionState) {
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	c.sessionClock++
	if _, exists := c.sessions[key]; !exists && len(c.sessions) >= c.maxSessions {
		var oldestKey string
		var oldestSeen uint64
		for candidateKey, state := range c.sessions {
			if oldestKey == "" || state.LastSeen < oldestSeen {
				oldestKey = candidateKey
				oldestSeen = state.LastSeen
			}
		}
		delete(c.sessions, oldestKey)
	}
	state.History = append([]core.TemplateID(nil), state.History...)
	state.LastEvent.Args = cloneArgValues(state.LastEvent.Args)
	state.RecentValues = cloneStringMap(state.RecentValues)
	state.RecentTypes = cloneStringMap(state.RecentTypes)
	state.RecentRaw = cloneRawMap(state.RecentRaw)
	state.LastSeen = c.sessionClock
	c.sessions[key] = state
}

func (c *Client) sessionCount() int {
	c.sessionsMu.RLock()
	defer c.sessionsMu.RUnlock()
	return len(c.sessions)
}

func appendHistory(history []core.TemplateID, id core.TemplateID, limit int) []core.TemplateID {
	history = append(append([]core.TemplateID(nil), history...), id)
	if len(history) > limit {
		history = history[len(history)-limit:]
	}
	return history
}

func (c *Client) buildBindings(predictions []core.Prediction, previous core.QueryEvent, contextValues map[string]string, contextTypes map[string]string, contextRaw map[string]any, recentValues map[string]string, recentTypes map[string]string, recentRaw map[string]any) []BindingExplain {
	bindings := make([]BindingExplain, 0, len(predictions))
	for _, prediction := range predictions {
		template, ok := c.registry.Get(prediction.TemplateID)
		if !ok {
			bindings = append(bindings, BindingExplain{
				TemplateID:      TemplateID(prediction.TemplateID),
				RejectionReason: "predicted template not found",
			})
			continue
		}
		plan, err := c.binder.BindPlan(binder.BindInput{
			Previous:      previous,
			Template:      template,
			ContextValues: cloneStringMap(contextValues),
			ContextTypes:  cloneStringMap(contextTypes),
			ContextRaw:    cloneRawMap(contextRaw),
			RecentValues:  cloneStringMap(recentValues),
			RecentTypes:   cloneStringMap(recentTypes),
			RecentRaw:     cloneRawMap(recentRaw),
		})
		bindings = append(bindings, bindingExplainFromPlan(template, plan, err, c.bindingConfidence))
	}
	return bindings
}

func (c *Client) evaluateBindings(predictions []core.Prediction, previous core.QueryEvent, contextValues map[string]string, contextTypes map[string]string, contextRaw map[string]any, recentValues map[string]string, recentTypes map[string]string, recentRaw map[string]any) {
	for _, binding := range c.buildBindings(predictions, previous, contextValues, contextTypes, contextRaw, recentValues, recentTypes, recentRaw) {
		c.stats.recordBinding(binding.Executable, binding.RejectionReason)
	}
}

func addRecentValues(values map[string]string, args []core.ArgValue) {
	for _, arg := range args {
		if arg.Name != "" && arg.Name != "arg" {
			values[arg.Name] = arg.Value
		}
	}
}

func addRecentTypes(types map[string]string, args []core.ArgValue) {
	for _, arg := range args {
		if arg.Name != "" && arg.Name != "arg" {
			types[arg.Name] = arg.Type
		}
	}
}

func addRecentRaw(raw map[string]any, args []core.ArgValue) {
	for _, arg := range args {
		if arg.Name != "" && arg.Name != "arg" {
			raw[arg.Name] = cloneRawValue(arg.Raw)
		}
	}
}

func cloneStringMap(values map[string]string) map[string]string {
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func cloneRawMap(values map[string]any) map[string]any {
	cloned := make(map[string]any, len(values))
	for key, value := range values {
		cloned[key] = cloneRawValue(value)
	}
	return cloned
}

func cloneRawValue(value any) any {
	switch typed := value.(type) {
	case []byte:
		return append([]byte(nil), typed...)
	}
	reflected := reflect.ValueOf(value)
	if !reflected.IsValid() {
		return nil
	}
	switch reflected.Kind() {
	case reflect.Slice:
		cloned := reflect.MakeSlice(reflected.Type(), reflected.Len(), reflected.Len())
		reflect.Copy(cloned, reflected)
		return cloned.Interface()
	case reflect.Map:
		cloned := reflect.MakeMapWithSize(reflected.Type(), reflected.Len())
		iter := reflected.MapRange()
		for iter.Next() {
			cloned.SetMapIndex(iter.Key(), iter.Value())
		}
		return cloned.Interface()
	default:
		return value
	}
}

func cloneArgValues(args []core.ArgValue) []core.ArgValue {
	cloned := append([]core.ArgValue(nil), args...)
	for i := range cloned {
		cloned[i].Raw = cloneRawValue(cloned[i].Raw)
	}
	return cloned
}

func (c *Client) indexTemplate(template core.Template) {
	if !c.structuralEnabled || !template.StructuralFeaturesKnown {
		return
	}
	c.structuralIndex.Add(template.ID, template.StructuralFeatures)
}

func (c *Client) predictNext(history []core.TemplateID, route string, limit int) ([]core.Prediction, []core.StructuralNeighbor) {
	if len(history) == 0 || !c.structuralEnabled || c.predictor.HasObservedContext(history, route) {
		return c.predictor.Predict(history, route, limit), nil
	}
	currentID := history[len(history)-1]
	current, ok := c.registry.Get(currentID)
	if !ok || !current.StructuralFeaturesKnown {
		return c.predictor.Predict(history, route, limit), nil
	}
	predictions, neighbors := structural.BorrowTransitions(
		c.structuralIndex,
		c.predictor,
		current,
		route,
		c.maxStructuralNeighbors,
		limit,
		c.structuralPenalty,
	)
	if len(predictions) > 0 {
		return predictions, neighbors
	}
	return c.predictor.Predict(history, route, limit), neighbors
}

func (c *Client) schedulePrefetch(state sessionState, requestMeta requestMetadata) {
	if !c.prefetchEnabled || c.prefetch == nil || c.processedEvents.Load() < uint64(c.minPrefetchEvents) {
		return
	}
	predictions, _ := c.predictNext(state.History, predictorRoute(requestMeta), c.maxPredictions)
	bindings := c.buildBindings(predictions, state.LastEvent, requestMeta.BindValues, requestMeta.BindTypes, requestMeta.BindRaw, state.RecentValues, state.RecentTypes, state.RecentRaw)
	for i, prediction := range predictions {
		c.stats.recordPrefetch(prefetchCandidate)
		confidenceThreshold := c.predictionConfidence
		if prediction.Source == "structural_fallback" {
			confidenceThreshold = c.structuralPrefetchConfidence
			c.stats.recordStructuralFallbackCandidate()
		}
		if prediction.Confidence < confidenceThreshold {
			c.stats.recordPrefetch(prefetchRejectLowConfidence)
			continue
		}
		if i >= len(bindings) || !bindings[i].Executable {
			c.stats.recordPrefetch(prefetchRejectUnbound)
			continue
		}
		template, ok := c.registry.Get(prediction.TemplateID)
		if !ok || template.Operation != core.OpSelect || !template.Cacheable {
			c.stats.recordPrefetch(prefetchRejectUnbound)
			continue
		}
		binding := bindings[i]
		cacheArgs := make([]core.ArgValue, len(binding.Args))
		queryArgs := make([]any, len(binding.Args))
		for argIndex, arg := range binding.Args {
			cacheArgs[argIndex] = core.ArgValue{
				Position: arg.Position,
				Name:     arg.Name,
				Type:     arg.Type,
				Value:    arg.Value,
			}
			if arg.rawValue != nil {
				queryArgs[argIndex] = cloneRawValue(arg.rawValue)
			} else {
				queryArgs[argIndex] = arg.Value
			}
		}
		enqueued := c.prefetch.enqueue(prefetchJob{
			key:           core.NewCacheKey(prediction.TemplateID, cacheArgs),
			sql:           binding.SQL,
			args:          queryArgs,
			created:       time.Now(),
			generation:    c.cache.currentGeneration(),
			tableVersions: c.cache.versions.snapshot(template.ReadTables),
		})
		if enqueued && prediction.Source == "structural_fallback" {
			c.stats.recordStructuralFallbackAccepted()
		}
	}
}

func (c *Client) prefetchIdle() bool {
	return c.prefetch == nil || c.prefetch.idle()
}

func normalizeInvalidationTables(tables []string) []string {
	seen := make(map[string]struct{}, len(tables))
	normalized := make([]string, 0, len(tables))
	for _, table := range tables {
		table = strings.TrimSpace(table)
		if table == "" {
			continue
		}
		parts := strings.Split(table, ".")
		for i := range parts {
			part := strings.TrimSpace(parts[i])
			if len(part) >= 2 && part[0] == '"' && part[len(part)-1] == '"' {
				parts[i] = strings.ReplaceAll(part[1:len(part)-1], `""`, `"`)
			} else {
				parts[i] = strings.ToLower(part)
			}
		}
		table = strings.Join(parts, ".")
		if _, exists := seen[table]; exists {
			continue
		}
		seen[table] = struct{}{}
		normalized = append(normalized, table)
	}
	return normalized
}
