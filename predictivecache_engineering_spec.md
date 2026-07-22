# PredictiveCache Engineering Specification

**Project:** PredictiveCache  
**Artifact type:** Engineering handoff / HLD + LLD + implementation spec  
**Primary language:** Go  
**Target usage:** Local embeddable Go library for predictive SQL result caching  
**Target reader:** Engineer joining the project with no prior context  
**Status:** Finalized v1 design with future extension paths  

---

## 0. Executive Summary

PredictiveCache is a Go library that wraps database access, observes SQL query sequences, learns recurring query-template transitions, and proactively prefetches likely next query results into an in-memory cache. The goal is not to generate SQL from scratch or build a heavy ML system. The goal is a production-realistic, local-only, low-latency predictive cache that works because many application workloads follow repeated query paths.

The finalized design pivots away from the original idea of:

```text
SQL fingerprint -> ML/neural model -> generated SQL
```

That approach is too brittle. A SQL fingerprint removes literal values, and a generic ML model cannot safely reconstruct exact executable SQL. It also creates unnecessary complexity around dynamic output spaces as new query templates appear.

The finalized architecture is:

```text
SQL query
  -> dialect parser
  -> canonical template registry
  -> exact cache key construction
  -> variable-order transition predictor
  -> parameter binding rule learner
  -> prefetch scheduler
  -> bounded result cache
  -> metrics + feedback loop
```

The core model is a **template-centric variable-order Markov / context-tree predictor** with backoff, smoothing, route/session/time conditioning, and utility-based prefetch gating. It is intentionally not an LLM, transformer, RNN, or fixed-output neural classifier. The main reason is that this system must be lightweight, local, online, dynamically extensible, and safe inside a cache. A count-based statistical predictor satisfies these constraints better than a neural model.

Structural similarity is retained only as an **optional cold-start helper**, not as the main predictor. Instead of claiming we are building real learned semantic embeddings from scratch, the design uses a transparent **weighted structural similarity engine** over parsed SQL features. This is used when an unseen template has little transition history. It does not replace observed transition counts.

The project is strong as a systems/data-infrastructure project because it touches query parsing, workload modeling, online learning, caching, prefetch scheduling, invalidation, concurrency, and metrics. It is also feasible for a single engineer to implement incrementally.

### 0.1 Confirmed v1 Decisions

After implementation research, v1 should make these choices explicit:

1. **Dialect:** Postgres first.
2. **Database driver:** use `pgx` as the preferred Postgres driver because it is pure Go and supports both native and `database/sql` styles.
3. **Postgres parsing/fingerprinting:** use `pg_query_go` as the best parser/fingerprint path if cgo is acceptable. Connecting to Postgres does not require cgo, but using the actual Postgres parser through `pg_query_go` does.
4. **API:** the custom `predictivecache.Rows` API is acceptable for v1. A transparent `database/sql/driver` wrapper remains a v2 path.
5. **App context:** route/session/tenant context helpers should be part of v1 because they materially improve transition quality and binding confidence.
6. **Evaluation:** the main success metric is prefetch hit rate and cache hit-rate lift over exact caching alone. Memory usage and demo polish are secondary but important.
7. **Benchmark approach:** start with a first-party deterministic synthetic workload. Existing benchmarks such as BenchBase and go-tpc are useful references, but they do not directly exercise an embeddable Go predictive cache API or application-level route/session sequences.
8. **Transactions:** v1 should not claim full transaction-aware caching. If transaction support is exposed, transaction reads should bypass global cache hits and prefetch by default unless the user explicitly opts into a narrower, transaction-local mode.

---

## 1. Goals and Non-Goals

### 1.1 Product Goal

Build a Go library that applications can use to wrap database queries. The library should learn recurring query access patterns and prefetch likely next SELECT results before the application asks for them.

Example application behavior:

```text
1. App queries user by ID.
2. App almost always queries that user's orders next.
3. PredictiveCache learns this transition.
4. When the user query happens again, PredictiveCache prefetches the orders query in the background.
5. When the app asks for orders, the result is already cached.
```

### 1.2 Functional Requirements

The library must:

1. Run fully locally.
2. Avoid paid APIs and cloud dependencies.
3. Be distributed as a Go module.
4. Wrap application SQL access.
5. Parse SQL into canonical templates.
6. Assign each template a stable `TemplateID`.
7. Learn query-template transitions online.
8. Predict likely next query templates.
9. Bind predicted template parameters conservatively.
10. Prefetch only when the prediction and binding are sufficiently confident.
11. Store prefetched results in a bounded in-memory cache.
12. Invalidate cached results safely on writes.
13. Expose metrics proving whether the system helps.
14. Persist learned metadata locally across restarts.

### 1.3 Technical Requirements

The implementation must be:

- **Fast:** cache lookup and predictor inference should be microsecond-to-low-millisecond scale.
- **Lightweight:** no mandatory ONNX, PyTorch, OpenAI API, cloud services, or model downloads.
- **Memory-bounded:** all caches and model state must have configurable limits.
- **Dynamically extensible:** new templates should be added without retraining from scratch.
- **Online:** learning should happen incrementally as queries are observed.
- **Safe:** never prefetch if executable SQL parameters cannot be confidently bound.
- **Correct by default:** stale-cache risk should be explicitly controlled.
- **Explainable:** predictions should provide score breakdowns for debugging.

### 1.4 Non-Goals for v1

The v1 project should not attempt to:

1. Generate arbitrary SQL from a model.
2. Predict never-before-seen SQL templates before they have been observed.
3. Support full transaction-aware caching.
4. Guarantee correctness if other processes write to the same database without going through the wrapper.
5. Cache unbounded or streaming result sets.
6. Support every SQL dialect perfectly.
7. Use a heavy neural model as the default predictor.
8. Replace a database optimizer.
9. Prove universal benefit for all workloads.

PredictiveCache is intended for read-heavy, repeated application query flows, not ad-hoc analytics workloads where every query is unique.

---

## 2. Final Architecture Decision

### 2.1 Recommended Core Architecture

The final v1 architecture is:

```text
Application
  |
  v
PredictiveCache Client
  |
  +-- Parser + Template Registry
  |
  +-- Exact Cache Lookup
  |
  +-- Real DB Execution
  |
  +-- Async Query Event Channel
          |
          v
      Event Processor
          |
          +-- Transition Predictor Update
          +-- Binding Rule Learner Update
          +-- Timing Model Update
          +-- Metrics Update
          |
          v
      Prediction Engine
          |
          v
      Parameter Binder
          |
          v
      Prefetch Scheduler
          |
          v
      Bounded Result Cache
```

### 2.2 Model Choice

The main predictor should be a **variable-order Markov / context-tree model** over SQL template IDs.

It predicts:

```text
Given recent context, which observed TemplateID is most likely next?
```

It does not output SQL strings. It outputs:

```go
type Prediction struct {
    TemplateID      TemplateID
    Probability     float64
    Confidence      float64
    ExpectedDelay   time.Duration
    Source          PredictionSource
    ScoreBreakdown  ScoreBreakdown
}
```

The predicted `TemplateID` points to a known template in the template registry. That template contains the canonical SQL string and argument descriptors needed to reconstruct the executable query.

### 2.3 Why Not a Neural Model?

A GRU, LSTM, transformer, or fixed-output softmax classifier is not recommended for v1 because:

1. **Dynamic templates break fixed output layers.** New SQL templates appear online. A softmax over template IDs has to grow, requiring retraining or output-layer surgery.
2. **The library has limited local data.** Each application starts from zero observations. Neural models need more data than most application query logs provide early on.
3. **Inference overhead matters.** This is a cache. Prediction must be cheap enough to run frequently.
4. **Go deployment becomes harder.** Native Go statistical models are simple. Neural inference usually requires ONNX Runtime, cgo, model downloads, or a separate process.
5. **Observed transitions are the strongest signal.** In application workloads, query flows are usually driven by code paths. Counting repeated transitions is often more reliable than semantic modeling.

Neural models can be future experimental plugins, but should not be the default architecture.

### 2.4 Why Not Make Embeddings the Core Predictor?

The project previously considered creating structural embeddings from SQL features and using vector search as the main predictor. The final decision is **not** to make this the core predictor.

Reasoning:

- Hand-built vectors from `tables`, `columns`, `where fields`, and `joins` are not true learned semantic embeddings.
- Their axes do not emerge from large training data the way language embeddings do.
- They capture explicit structural overlap, not hidden business meaning.
- SQL templates that look structurally similar may occur in very different application flows.
- SQL templates that look structurally different may be behaviorally related.

However, structural similarity is still useful as a cold-start fallback:

```text
If template T_new has no transition history,
find known templates that structurally overlap with T_new,
then borrow their transition priors cautiously.
```

This is not called the main model. It is a fallback candidate generator with low confidence.

---

## 3. High-Level System Design

### 3.1 Main Components

| Component | Responsibility |
|---|---|
| `Client` | Public library entry point; wraps DB access. |
| `DialectParser` | Parses raw SQL into normalized template metadata. |
| `TemplateRegistry` | Maps canonical SQL templates to stable `TemplateID`s. |
| `CacheKeyBuilder` | Builds exact cache keys from `TemplateID` + normalized args. |
| `ResultCache` | Stores prefetched query results with TTL and byte limits. |
| `EventLog` | Persists query events and model state to local SQLite. |
| `Predictor` | Learns transitions and predicts next template IDs. |
| `BindingLearner` | Learns how to bind predicted query args. |
| `ParameterBinder` | Converts predicted templates into executable SQL + args. |
| `Prefetcher` | Runs safe predicted queries in the background. |
| `Invalidator` | Clears or versions cache entries on writes. |
| `Metrics` | Tracks hit rate, prediction accuracy, waste, latency saved. |

### 3.2 Synchronous Query Path

For every application query:

```text
1. Receive QueryContext(ctx, sql, args...).
2. Parse SQL into TemplateMeta.
3. Look up or create TemplateID.
4. If SELECT/cacheable:
      build exact cache key = TemplateID + normalized args + table versions.
      check result cache.
      if hit: return cached rows.
5. If miss:
      execute query against real DB.
      return live rows.
6. Emit QueryEvent asynchronously.
7. Predictor may schedule a background prefetch for future queries.
```

The synchronous path must not block on model training, disk persistence, or prefetching.

### 3.3 Asynchronous Learning Path

```text
QueryEvent channel
  -> event processor
  -> update template/session history
  -> update transition counts
  -> update timing statistics
  -> update binding-rule stats
  -> update metrics
  -> ask predictor for next candidates
  -> bind predicted parameters
  -> enqueue safe prefetch job
```

### 3.4 Prefetch Path

```text
1. Receive Prediction candidate.
2. Verify prefetch is globally enabled.
3. Verify candidate is SELECT-only and cacheable.
4. Verify confidence threshold.
5. Verify expected timing window.
6. Bind all parameters using high-confidence binding rules.
7. Check cache does not already contain the exact result.
8. Execute query in background with timeout.
9. Materialize result subject to row/byte limits.
10. Store result in cache with TTL and table-version snapshot.
11. Record prefetch metrics.
```

---

## 4. Public API Design

### 4.1 Recommended v1 Public API

Because Go's `database/sql.Rows` is a concrete type, a truly drop-in wrapper around `*sql.DB.QueryContext` is difficult unless we implement a full `database/sql/driver` wrapper. For v1, use a DB-like API that returns PredictiveCache's own `Rows` abstraction.

```go
package predictivecache

func Open(driverName string, dsn string, opts ...Option) (*Client, error)
func Wrap(db *sql.DB, dialect Dialect, opts ...Option) (*Client, error)

type Client struct { /* internal fields */ }

func (c *Client) QueryContext(ctx context.Context, query string, args ...any) (*Rows, error)
func (c *Client) QueryRowContext(ctx context.Context, query string, args ...any) *Row
func (c *Client) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
func (c *Client) Close() error
func (c *Client) Stats() StatsSnapshot
func (c *Client) Explain(ctx context.Context, query string, args ...any) (*ExplainResult, error)
```

The `Rows` type should mimic the important parts of `*sql.Rows`:

```go
type Rows struct { /* internal */ }

func (r *Rows) Next() bool
func (r *Rows) Scan(dest ...any) error
func (r *Rows) Columns() ([]string, error)
func (r *Rows) ColumnTypes() ([]*sql.ColumnType, error)
func (r *Rows) Close() error
func (r *Rows) Err() error
func (r *Rows) FromCache() bool
```

This keeps the implementation feasible and allows cache hits to return rows from memory.

### 4.2 Future Drop-In API

A future v2 can implement a `database/sql/driver` wrapper so users can do:

```go
db := sql.OpenDB(predictivecache.NewConnector(baseConnector, opts...))
rows, err := db.QueryContext(ctx, "SELECT ...", args...)
```

This would be more transparent but significantly more complex. It should not block v1.

### 4.3 Context Helpers

The library benefits from optional route/session context. The application can provide this without coupling the cache to a web framework.

```go
func WithSessionID(ctx context.Context, sessionID string) context.Context
func WithRoute(ctx context.Context, route string) context.Context
func WithTenant(ctx context.Context, tenant string) context.Context
func WithBindValue(ctx context.Context, key string, value any) context.Context
```

Example:

```go
ctx = predictivecache.WithRoute(ctx, "GET /users/:id")
ctx = predictivecache.WithSessionID(ctx, requestID)
ctx = predictivecache.WithBindValue(ctx, "user_id", userID)
rows, err := pc.QueryContext(ctx, "SELECT * FROM users WHERE id = ?", userID)
```

These helpers improve prediction and parameter binding, but the library should still work without them.

### 4.4 Transaction Policy

Full transaction-aware caching is out of scope for v1.

If v1 exposes no `Begin` / `BeginTx` API, transaction behavior is naturally excluded. If v1 does expose transaction methods, the safe default should be:

1. Observe transaction queries for learning if metadata is available.
2. Do not serve global cache hits inside explicit transactions.
3. Do not run background prefetches for explicit transaction contexts.
4. Invalidate global cache state only after a transaction commit is known.
5. Discard transaction write observations on rollback.

Reasoning: transaction reads may depend on isolation level, connection-local state, uncommitted writes, temporary tables, advisory locks, `SET LOCAL`, or snapshot timing. A global cache entry and a background prefetch run from a different connection can be correct outside the transaction but incorrect inside it.

Future transaction-aware caching can use a transaction-local cache keyed by transaction ID and snapshot metadata, but that should not be part of v1.

---

## 5. Configuration

### 5.1 Options

```go
type Options struct {
    Dialect Dialect

    EnablePrefetch bool
    MinEventsBeforePrefetch int
    PredictionConfidenceThreshold float64
    BindingConfidenceThreshold float64
    MaxPredictionsPerEvent int

    CacheTTL time.Duration
    MaxCacheBytes int64
    MaxCacheEntryBytes int64
    MaxCacheRows int

    LogDir string
    PersistRawSQL bool
    PersistArgValues bool
    PersistResultValues bool

    EventChannelSize int
    DropEventsOnBackpressure bool

    MaxTemplates int
    MaxContextOrder int
    DecayHalfLife time.Duration

    PrefetchConcurrency int
    PrefetchTimeout time.Duration
    PrefetchMaxQPS int

    InvalidationMode InvalidationMode

    EnableStructuralFallback bool
    StructuralFallbackMinSimilarity float64
    StructuralFallbackMaxCandidates int
}
```

### 5.2 Recommended Defaults

```go
Options{
    EnablePrefetch: false, // opt-in for safety
    MinEventsBeforePrefetch: 500,
    PredictionConfidenceThreshold: 0.70,
    BindingConfidenceThreshold: 0.85,
    MaxPredictionsPerEvent: 2,

    CacheTTL: 5 * time.Second,
    MaxCacheBytes: 64 * 1024 * 1024,
    MaxCacheEntryBytes: 1 * 1024 * 1024,
    MaxCacheRows: 1000,

    LogDir: "", // persistence is opt-in to avoid unexpected filesystem writes
    PersistRawSQL: false,
    PersistArgValues: false,
    PersistResultValues: false,

    EventChannelSize: 8192,
    DropEventsOnBackpressure: true,

    MaxTemplates: 10000,
    MaxContextOrder: 3,
    DecayHalfLife: 24 * time.Hour,

    PrefetchConcurrency: 2,
    PrefetchTimeout: 500 * time.Millisecond,
    PrefetchMaxQPS: 20,

    InvalidationMode: TableVersionInvalidation,

    EnableStructuralFallback: true,
    StructuralFallbackMinSimilarity: 0.55,
    StructuralFallbackMaxCandidates: 8,
}
```

---

## 6. Dialect and Parser Strategy

### 6.1 Parser Interface

```go
type Dialect string

const (
    DialectPostgres Dialect = "postgres"
    DialectMySQL    Dialect = "mysql"
    DialectSQLite   Dialect = "sqlite"
)

type DialectParser interface {
    Parse(query string, args []any) (*ParsedQuery, error)
    Normalize(query string, args []any) (*TemplateMeta, error)
    PlaceholderStyle() PlaceholderStyle
}
```

### 6.2 Recommended Implementation Order

The original idea scoped MySQL and SQLite. Research and implementation review suggests a better engineering sequence:

1. **Postgres first**, because parser/fingerprinting tooling is strongest and `pgx` gives a mature pure-Go driver path.
2. **MySQL second** using Vitess SQL parser.
3. **SQLite third** with limited parsing or fallback normalization.

If the project must stick to MySQL/SQLite for v1, then implement MySQL first and SQLite second. SQLite should have narrower support initially because full SQL parsing and result-type handling are more annoying.

For Postgres:

- `pgx` is the preferred database access path and does not require cgo.
- `pg_query_go/v6` is the default parser/fingerprinter when cgo is enabled because it uses the actual PostgreSQL parser and exposes parse, normalize, and fingerprint capabilities.
- If cgo is disabled, v1 uses a narrower pure-Go fallback normalizer for common SELECT/INSERT/UPDATE/DELETE/MERGE patterns and explicitly rejects unsupported syntax.

Postgres server-side `pg_stat_statements` also computes normalized query identifiers, but it is not a complete replacement for local parsing because it requires server configuration, tracks statements after execution, and does not provide all argument descriptors needed for binding.

### 6.2.1 Parser Dependency Policy

Parser dependencies should be optional by dialect. A user who only wants Postgres with `pgx` should not be forced to compile MySQL or SQLite parser dependencies. A user who wants a pure-Go build should be able to disable the `pg_query_go` parser with a build tag or option and accept lower SQL coverage.

### 6.3 Template Metadata

The parser must output a `TemplateMeta` object, not just a string fingerprint.

```go
type TemplateID uint64

type Operation uint8

const (
    OpUnknown Operation = iota
    OpSelect
    OpInsert
    OpUpdate
    OpDelete
    OpDDL
)

type TemplateMeta struct {
    ID TemplateID

    Dialect Dialect
    CanonicalSQL string
    Fingerprint string
    FingerprintHash uint64

    Operation Operation
    IsRead bool
    IsWrite bool
    IsCacheable bool

    Tables []TableRef
    SelectedColumns []ColumnRef
    PredicateColumns []ColumnRef
    JoinEdges []JoinEdge

    HasWhere bool
    HasJoin bool
    HasGroupBy bool
    HasOrderBy bool
    HasLimit bool
    HasSubquery bool
    NumJoins int

    ArgDescriptors []ArgDescriptor

    CreatedAt time.Time
    LastSeenAt time.Time
    SeenCount uint64
}
```

### 6.4 Argument Descriptors

Each placeholder must be described structurally.

```go
type ArgDescriptor struct {
    Position int
    Placeholder string

    Column *ColumnRef
    Operator string // =, >, <, IN, LIKE, BETWEEN, etc.
    Context ArgContext
    GoType string
    Nullable bool
}

type ArgContext uint8

const (
    ArgContextUnknown ArgContext = iota
    ArgContextPredicate
    ArgContextLimit
    ArgContextOffset
    ArgContextInsertValue
    ArgContextUpdateValue
)
```

Example query:

```sql
SELECT id, total FROM orders WHERE user_id = ? AND status = ? ORDER BY created_at DESC LIMIT ?
```

Template metadata:

```text
Operation: SELECT
Tables: orders
SelectedColumns: orders.id, orders.total
PredicateColumns: orders.user_id, orders.status
HasOrderBy: true
HasLimit: true
ArgDescriptors:
  arg0 -> orders.user_id, operator =
  arg1 -> orders.status, operator =
  arg2 -> LIMIT
```

### 6.5 Canonical SQL Rules

Canonicalization should:

1. Normalize whitespace.
2. Normalize keyword casing.
3. Replace literals with placeholders.
4. Preserve table names, column names, joins, predicates, and selected columns.
5. Normalize placeholder style internally.
6. Sort commutative predicate terms when safe.
7. Avoid canonicalizing queries with dynamic string concatenation or unsupported syntax.

Example:

```sql
SELECT email, name FROM users WHERE id = 5
```

Canonical form:

```sql
SELECT email, name FROM users WHERE id = ?
```

Fingerprint identity should include structure and columns, but not literal values.

---

## 7. Template Registry

### 7.1 Purpose

The template registry maps canonical query structures to stable IDs.

```text
CanonicalSQL/FingerprintHash -> TemplateID -> TemplateMeta
```

The predictor only works over `TemplateID`s.

### 7.2 Data Structures

```go
type TemplateRegistry struct {
    mu sync.RWMutex
    byHash map[uint64]TemplateID
    byID map[TemplateID]*TemplateMeta
    nextID atomic.Uint64
    store MetadataStore
    maxTemplates int
}
```

### 7.3 Methods

```go
func (r *TemplateRegistry) GetOrCreate(meta *TemplateMeta) (TemplateID, bool, error)
func (r *TemplateRegistry) Get(id TemplateID) (*TemplateMeta, bool)
func (r *TemplateRegistry) FindByHash(hash uint64) (TemplateID, bool)
func (r *TemplateRegistry) MarkSeen(id TemplateID, ts time.Time)
func (r *TemplateRegistry) EvictColdTemplates(limit int) error
func (r *TemplateRegistry) Snapshot() TemplateRegistrySnapshot
```

### 7.4 Template Growth

New templates should not require retraining. The registry simply allocates a new ID. The transition predictor starts with zero counts for that ID and learns as events arrive.

If `MaxTemplates` is exceeded:

1. Do not evict templates that are referenced by cache entries.
2. Do not evict templates with recent activity.
3. Prefer evicting low-frequency, old templates.
4. Persist evicted templates as inactive so IDs are not reused incorrectly.

Template IDs should be monotonic and never reused.

---

## 8. Query Event Model

### 8.1 QueryEvent

Every observed query creates an event.

```go
type QueryEvent struct {
    EventID uint64
    Timestamp time.Time

    SessionID string
    RouteKey string
    TenantKey string

    TemplateID TemplateID
    Operation Operation
    IsCacheHit bool
    IsPrefetchHit bool

    Args []ArgValue
    ArgHash uint64

    Tables []TableRef

    Duration time.Duration
    RowCount int
    ResultBytes int
    ErrorClass string

    CacheKey CacheKey
}
```

### 8.2 ArgValue

Arguments should be handled carefully because they may contain PII.

```go
type ArgValue struct {
    Position int
    Type string
    Value any        // memory only by default
    Hash uint64      // persisted by default
    Redacted bool
}
```

Default behavior:

- Raw arg values may be used in memory for binding within short-lived session state.
- Raw arg values should not be persisted unless `PersistArgValues=true`.
- Hashes and types may be persisted.

### 8.3 Session State

The predictor needs recent query history per session/request.

```go
type SessionState struct {
    SessionID string
    RouteKey string
    TenantKey string

    RecentTemplates RingBuffer[TemplateID]
    RecentEvents RingBuffer[QueryEventSummary]
    RecentValues map[SemanticValueKey]any
    LastSeen time.Time
}
```

`SessionID` can be request ID, user session ID, trace ID, or a synthetic session derived from goroutine/request context. If absent, use a global session with lower prediction confidence.

---

## 9. Predictor Design

### 9.1 Final Predictor Type

The main predictor is a **Variable-Order Backoff Transition Predictor**.

It stores counts for contexts of different lengths:

```text
order 3: previous 3 templates -> next template
order 2: previous 2 templates -> next template
order 1: previous 1 template  -> next template
order 0: global popularity     -> next template
```

It can optionally condition contexts on route and time bucket:

```text
(route, time_bucket, previous templates) -> next template
```

### 9.2 Context Key

```go
type ContextKey struct {
    Order uint8
    RouteID uint32
    TimeBucket uint8
    TemplateIDs [3]TemplateID
}
```

Rules:

- `Order=0`: ignore `TemplateIDs`.
- `Order=1`: use only `TemplateIDs[2]`.
- `Order=2`: use `TemplateIDs[1]`, `TemplateIDs[2]`.
- `Order=3`: use all three.
- `RouteID=0` means no route conditioning.
- `TimeBucket=255` means no time conditioning.

### 9.3 Transition Statistics

```go
type TransitionStat struct {
    Count uint64
    LastSeenUnix int64

    AvgDelayNanos float64
    DelayVariance float64
    DelayHist [16]uint32

    AvgSourceLatencyNanos float64
    AvgResultBytes float64
    AvgRowCount float64

    PrefetchAttempts uint64
    PrefetchHits uint64
    PrefetchWasted uint64
    PrefetchErrors uint64
}
```

### 9.4 Context Node

```go
type ContextNode struct {
    Total uint64
    Next map[TemplateID]*TransitionStat
    TopK []TemplateScore
    LastUpdatedUnix int64
}
```

`TopK` should be maintained for fast inference. It can be recomputed periodically or updated lazily.

### 9.5 Predictor State

```go
type BackoffPredictor struct {
    mu sync.RWMutex
    maxOrder int
    alpha float64
    decayHalfLife time.Duration

    contexts map[ContextKey]*ContextNode
    global ContextNode

    structuralFallback StructuralFallback
    clock Clock
}
```

### 9.6 Training Update

When a new query event arrives, update transitions from prior contexts to the current template.

If session history is:

```text
[A, B, C]
```

and current template is:

```text
D
```

Update:

```text
[A, B, C] -> D
[B, C]    -> D
[C]       -> D
global    -> D
```

Also update route/time conditioned variants if present:

```text
[route, A, B, C] -> D
[route, B, C]    -> D
[time, C]        -> D
[route, time, C] -> D
```

Pseudocode:

```go
func (p *BackoffPredictor) Observe(ev QueryEvent, session *SessionState) {
    p.mu.Lock()
    defer p.mu.Unlock()

    histories := buildContexts(session.RecentTemplates, ev.RouteKey, ev.Timestamp, p.maxOrder)
    for _, ctx := range histories {
        node := p.getOrCreateNode(ctx)
        stat := node.getOrCreateTransition(ev.TemplateID)

        node.Total++
        stat.Count++
        stat.LastSeenUnix = ev.Timestamp.Unix()
        updateDelay(stat, session.LastEventTime, ev.Timestamp)
        updateLatencyAndResultStats(stat, ev)
    }

    p.global.Total++
    p.global.Next[ev.TemplateID].Count++
}
```

### 9.7 Prediction

Given a session state, predict candidates:

```go
func (p *BackoffPredictor) Predict(ctx context.Context, session *SessionState) []Prediction
```

The predictor checks contexts from most specific to least specific:

1. Route + time + order 3.
2. Route + order 3.
3. Time + order 3.
4. Order 3.
5. Route + time + order 2.
6. Route + order 2.
7. Order 2.
8. Route + order 1.
9. Order 1.
10. Global.
11. Structural fallback if template is cold.

### 9.8 Smoothed Probability

Use backoff smoothing:

```text
P_k(next | context_k) =
  (count(context_k -> next) + alpha * P_{k-1}(next | context_{k-1}))
  / (total(context_k) + alpha)
```

Where:

```text
P_0(next) = global_count(next) / total_global
```

Recommended alpha:

```text
alpha = 5.0 to 20.0
```

For very sparse contexts, backoff dominates. For high-count contexts, observed counts dominate.

### 9.9 Recency Decay

Optionally decay old transitions:

```text
decay = exp(-age / half_life)
adjusted_count = count * decay
```

For v1, avoid physically decaying all counts on every query. Compute decay lazily during scoring or during periodic compaction.

Recommended default:

```text
half_life = 24 hours
```

### 9.10 Utility-Based Score

Probability alone is not enough. A prediction should be prefetched only if expected utility is positive.

```text
utility =
    P(next) * expected_latency_saved
  - P(waste) * expected_prefetch_cost
  - memory_penalty
  - db_load_penalty
```

Simplified v1 score:

```text
score = probability * binding_confidence * timing_confidence * utility_multiplier
```

Where:

```text
utility_multiplier = clamp(avg_db_latency / avg_prefetch_cost, 0.5, 2.0)
```

### 9.11 Prediction Output

```go
type Prediction struct {
    TemplateID TemplateID
    Probability float64
    Confidence float64
    ExpectedDelay time.Duration

    Source PredictionSource
    ContextUsed ContextKey

    Score ScoreBreakdown
}

type PredictionSource uint8

const (
    PredictionSourceExactContext PredictionSource = iota
    PredictionSourceBackoff
    PredictionSourceGlobal
    PredictionSourceStructuralFallback
)

type ScoreBreakdown struct {
    TransitionProbability float64
    BindingConfidence float64
    TimingConfidence float64
    ExpectedLatencySaved time.Duration
    ExpectedPrefetchCost time.Duration
    FinalScore float64
}
```

---

## 10. Structural Similarity Fallback

### 10.1 Purpose

Structural similarity is used only when exact transition history is weak or missing.

It answers:

```text
This new template has little/no transition history.
Which known templates are structurally similar enough that their transition distributions may be useful priors?
```

### 10.2 Important Design Correction

Do not market this as a learned semantic embedding. It is not. It is a **weighted SQL feature-overlap model**.

This directly addresses the concern that real embeddings have axes that emerge from training. We are not pretending feature hashing creates deep semantics. We are using explicit, inspectable SQL features.

### 10.3 Structural Feature Set

Each template produces a set of weighted features:

```go
type StructuralFeature struct {
    Key string
    Weight float64
}
```

Features:

```text
op:SELECT
main_table:users
table:orders
select_col:orders.id
select_col:orders.total
predicate_col:orders.user_id
predicate_op:orders.user_id:=
join:users.id=orders.user_id
has_where:true
has_join:false
has_order_by:true
has_limit:true
shape:select_where_order_limit
```

Recommended weights:

| Feature | Weight |
|---|---:|
| operation | 4.0 |
| main table | 5.0 |
| joined table | 3.0 |
| predicate column | 4.0 |
| join edge | 4.0 |
| selected column | 1.0 |
| group/order/limit flags | 1.0 |
| shape feature | 2.0 |

Predicate columns are more important than selected columns because they often determine access pattern and parameter binding.

### 10.4 Similarity Function

Use weighted Jaccard similarity:

```text
sim(A, B) = sum(min(w_A(f), w_B(f))) / sum(max(w_A(f), w_B(f)))
```

This is more interpretable than dense vector cosine similarity.

### 10.5 Inverted Index

Avoid scanning all templates by maintaining an inverted feature index:

```go
type StructuralIndex struct {
    mu sync.RWMutex
    featuresByTemplate map[TemplateID]FeatureMap
    postings map[string][]TemplateID
    idf map[string]float64
}

type FeatureMap map[string]float64
```

Candidate retrieval:

```go
func (idx *StructuralIndex) Nearest(meta *TemplateMeta, k int) []StructuralNeighbor {
    qFeatures := extractFeatures(meta)
    candidateScores := map[TemplateID]float64{}

    for feature := range qFeatures {
        for _, tid := range idx.postings[feature] {
            candidateScores[tid] += qFeatures[feature] * idx.idf[feature]
        }
    }

    // compute exact weighted Jaccard only for candidates
    return topKByJaccard(candidateScores)
}
```

Complexity:

```text
O(sum posting list lengths for query features + candidates * feature_count)
```

This is better than dense vector search for v1 and avoids misleading “embedding” claims.

### 10.6 Fallback Usage

If current template has low history:

```go
if predictor.ContextCount(currentContext) < MinContextCount {
    neighbors := structuralIndex.Nearest(currentTemplate, k)
    for _, n := range neighbors {
        borrowedTransitions := predictor.TransitionsFrom(n.TemplateID)
        downweight by n.Similarity * ColdStartPenalty
    }
}
```

Recommended cold-start penalty:

```text
0.25 to 0.50
```

This ensures structural fallback never dominates strong observed history.

---

## 11. Parameter Binding

### 11.1 Why Binding Is the Hardest Part

The predictor outputs a `TemplateID`, not a complete executable query.

Example predicted template:

```sql
SELECT id, total FROM orders WHERE user_id = ?
```

The library still needs the value for `user_id`.

If the library cannot confidently bind all parameters, it must not prefetch.

```text
No safe binding -> No prefetch
```

This rule is critical.

### 11.2 Binding Rule Types

```go
type BindingRuleType uint8

const (
    BindFromPreviousArg BindingRuleType = iota
    BindFromSessionValue
    BindFromRecentSemanticValue
    BindFromPreviousResultColumn
    BindConstantObserved // disabled by default except LIMIT/OFFSET
)
```

### 11.3 Binding Rule

```go
type BindingRule struct {
    RuleID uint64

    FromTemplate TemplateID
    ToTemplate TemplateID
    TargetArgPosition int

    Type BindingRuleType

    SourceArgPosition int
    SourceKey SemanticValueKey
    SourceColumn ColumnRef

    Trials uint64
    Successes uint64
    LastSeenUnix int64

    Confidence float64
}
```

### 11.4 Semantic Value Key

```go
type SemanticValueKey struct {
    Table string
    Column string
    Name string // optional app-provided key, e.g. "user_id"
}
```

Examples:

```text
users.id
orders.user_id
context.user_id
```

### 11.5 Binding Learner

The binding learner observes actual transitions and tests candidate rules.

Suppose the observed transition is:

```text
A: SELECT * FROM users WHERE id = ?      args: [42]
B: SELECT * FROM orders WHERE user_id=?  args: [42]
```

The learner proposes:

```text
B.arg0 = A.arg0
B.arg0 = recent semantic value users.id
B.arg0 = context.user_id, if provided
```

If future actual `B.arg0` matches the proposed value, the rule gets a success. Otherwise, it gets a failure.

### 11.6 Binding Rule Confidence

Use a Beta posterior estimate instead of raw success rate:

```text
confidence = (successes + 1) / (trials + 2)
```

Require:

```text
trials >= MinBindingTrials
confidence >= BindingConfidenceThreshold
```

Recommended defaults:

```text
MinBindingTrials = 5
BindingConfidenceThreshold = 0.85
```

### 11.7 Binding Plan

```go
type BindingPlan struct {
    TemplateID TemplateID
    Args []BoundArg
    Confidence float64
    Rules []BindingRule
}

type BoundArg struct {
    Position int
    Value any
    Source BindingRuleType
    Confidence float64
}
```

### 11.8 Parameter Binder

```go
type ParameterBinder interface {
    Bind(ctx context.Context, pred Prediction, session *SessionState) (*ExecutableQuery, error)
}

type ExecutableQuery struct {
    TemplateID TemplateID
    SQL string
    Args []any
    CacheKey CacheKey
    BindingPlan BindingPlan
}
```

Binding algorithm:

```text
1. Load TemplateMeta for predicted TemplateID.
2. For each ArgDescriptor:
      find candidate binding rules.
      filter rules by availability and confidence.
      choose highest-confidence rule.
3. If any arg cannot be bound: return ErrUnboundArgument.
4. Build executable SQL using canonical SQL and args.
5. Build exact cache key.
6. Return ExecutableQuery.
```

### 11.9 Previous Result Column Binding

This is useful but harder. It requires observing values returned by previous queries.

Example:

```text
A returns users.id = 42
B needs orders.user_id = 42
```

This requires either:

1. The `Rows` wrapper captures scanned values, or
2. The application provides values using `WithBindValue`, or
3. The library avoids result-column binding in v1.

Recommended v1:

- Support `BindFromPreviousArg`.
- Support `BindFromSessionValue`.
- Support `BindFromRecentSemanticValue` based on args.
- Defer `BindFromPreviousResultColumn` from the MVP prefetch path.

Rationale: result-column binding is attractive for demos, but it expands v1 scope into full row materialization, column provenance, scan conversion behavior, and PII handling. Previous-arg binding plus app-provided `WithBindValue` handles the most common web-service access pattern:

```text
SELECT user WHERE id = ?
SELECT orders WHERE user_id = ?
```

Add previous-result-column binding after exact cache row recording is stable and metrics show that many rejected prefetches are rejected only because the required value appeared in the previous result, not in previous args or context values.

---

## 12. Cache Key Design

### 12.1 Why Fingerprint Alone Is Incorrect

This is incorrect:

```text
cache key = fingerprint
```

Because:

```sql
SELECT * FROM users WHERE id = 1
SELECT * FROM users WHERE id = 2
```

have the same fingerprint but different results.

### 12.2 Correct Cache Key

```go
type CacheKey struct {
    Dialect Dialect
    TemplateID TemplateID
    ArgHash uint64
    TableVersionHash uint64
}
```

The actual cache map key can be a string or 128-bit hash:

```text
cache_key = hash(dialect, template_id, normalized_arg_values, table_versions)
```

### 12.3 Arg Hashing

```go
func HashArgs(args []any) uint64
```

Rules:

1. Include argument count.
2. Include normalized type.
3. Include normalized value.
4. Distinguish `nil` from empty string.
5. Normalize time values to UTC.
6. Normalize numeric representations consistently.

Do not use raw `fmt.Sprintf` as the only serialization. Use stable typed encoding.

---

## 13. Result Cache

### 13.1 Cache Requirements

The cache must be:

- TTL-bound.
- Memory-bound.
- Entry-size-bound.
- Safe on writes.
- Able to distinguish prefetch hits from ordinary hits.

### 13.2 Cached Result

```go
type CachedResult struct {
    Columns []string
    ColumnTypes []ColumnTypeInfo
    Rows [][]driver.Value

    TemplateID TemplateID
    CacheKey CacheKey

    CreatedAt time.Time
    ExpiresAt time.Time
    SizeBytes int64
    RowCount int

    TableVersions map[string]uint64

    Prefetched bool
    PrefetchEventID uint64
}
```

### 13.3 Result Cache Interface

```go
type ResultCache interface {
    Get(key CacheKey) (*CachedResult, bool)
    Set(key CacheKey, result *CachedResult) bool
    Delete(key CacheKey)
    Clear()
    Stats() CacheStats
}
```

### 13.4 Recommended Implementation

Use one of two implementations:

1. **Simple in-house LRU/TTL cache** for minimal dependencies.
2. **Ristretto** as optional production cache implementation.

For v1, an in-house cache is easier to understand and avoids dependency questions. Ristretto can be enabled behind an adapter.

### 13.5 Cache Admission

Only cache if:

```text
operation == SELECT
result_bytes <= MaxCacheEntryBytes
row_count <= MaxCacheRows
query has no unsupported nondeterminism
no error occurred
```

Do not cache queries containing obvious nondeterministic functions unless explicitly allowed:

```text
NOW(), RAND(), RANDOM(), UUID(), CURRENT_TIMESTAMP
```

### 13.6 Cache Hit Path

On cache hit:

```text
1. Validate TTL.
2. Validate table versions.
3. Return Rows backed by CachedResult.
4. Mark hit as prefetch hit if result was prefetched.
5. Update metrics.
```

---

## 14. Cache Invalidation

### 14.1 v1 Safe Mode

The simplest correct mode:

```text
Any INSERT/UPDATE/DELETE clears the entire cache.
```

This is safe but aggressive.

### 14.2 Recommended Default: Table-Version Invalidation

Maintain a monotonically increasing version per table.

```go
type TableVersionStore struct {
    mu sync.RWMutex
    versions map[string]uint64
}
```

On write query:

```text
UPDATE users SET ...
```

Increment:

```text
versions["users"]++
```

When caching a SELECT result, store the table versions for all tables touched:

```go
CachedResult.TableVersions = map[string]uint64{
    "users": 17,
    "orders": 42,
}
```

On cache lookup, result is valid only if current versions match stored versions.

This invalidates stale cache values without necessarily deleting them immediately. The old entry can remain in memory until TTL or LRU eviction, but it must be treated as a miss once any referenced table version changes.

For v1, do not attempt to update cached result values in place after writes. Correctly patching arbitrary cached SELECT results after INSERT/UPDATE/DELETE is much harder than invalidating them and can easily be wrong for joins, aggregates, filters, ordering, limits, and computed columns.

Optionally, the cache can maintain a reverse index:

```text
table_name -> cache keys that read that table
```

This allows eager deletion of affected entries on writes, but the version check should still remain the correctness guard.

### 14.3 Limitations

This only works if writes go through PredictiveCache. If another service writes directly to the database, PredictiveCache will not know. This must be documented clearly.

Future options:

1. Database triggers to bump versions.
2. CDC integration.
3. Polling table checksums.
4. User-provided invalidation hooks.

These are out of scope for v1.

---

## 15. Prefetch Scheduler

### 15.1 Prefetch Job

```go
type PrefetchJob struct {
    JobID uint64
    Prediction Prediction
    Executable ExecutableQuery
    CreatedAt time.Time
    Deadline time.Time
    Priority float64
}
```

### 15.2 Scheduler Constraints

The scheduler must enforce:

- Max concurrent prefetches.
- Max prefetch QPS.
- Per-query timeout.
- Cache duplication checks.
- DB load protection.

### 15.3 Prefetch Decision Gate

A prediction is prefetched only if all checks pass:

```text
EnablePrefetch == true
observed_events >= MinEventsBeforePrefetch
prediction.probability >= PredictionConfidenceThreshold
binding.confidence >= BindingConfidenceThreshold
expected_delay <= CacheTTL
template.IsCacheable == true
cache does not already contain exact key
prefetch QPS budget available
DB health okay
```

### 15.4 Timing Model

For each transition, maintain expected delay:

```go
AvgDelayNanos float64
DelayVariance float64
DelayHist [16]uint32
```

Use EWMA update:

```text
avg_delay = beta * observed_delay + (1 - beta) * avg_delay
```

Recommended:

```text
beta = 0.1
```

Prefetch only if:

```text
expected_delay <= CacheTTL
```

For scheduled future queries, v1 should avoid delayed scheduling unless necessary. Start with immediate prefetch for near-term predictions only.

---

## 16. Rows Implementation

### 16.1 Why Custom Rows Are Needed

A cache hit cannot return `*sql.Rows` unless we implement a `database/sql/driver`. For v1, return `*predictivecache.Rows`.

### 16.2 Rows Source Interface

```go
type rowsSource interface {
    Next() bool
    Scan(dest ...any) error
    Columns() ([]string, error)
    ColumnTypes() ([]ColumnTypeInfo, error)
    Close() error
    Err() error
}
```

Implementations:

```go
type liveRowsSource struct {
    rows *sql.Rows
}

type cachedRowsSource struct {
    result *CachedResult
    index int
}
```

### 16.3 Row Recording

On live DB misses, the `Rows` wrapper can record rows as the user scans them, subject to size limits.

```go
type RowRecorder struct {
    enabled bool
    maxRows int
    maxBytes int64

    columns []string
    rows [][]driver.Value
    bytes int64
    truncated bool
}
```

If the result stays under limits, it can be admitted to cache after `Rows.Close()` or EOF. This helps exact future repeated queries, even if not prefetched.

### 16.4 Cache Hit Scanning

For cached rows, `Scan(dest...)` must assign cached `driver.Value`s into destinations. Full compatibility with `database/sql` conversion behavior is nontrivial because `database/sql.convertAssign` is internal.

Recommended v1 strategy:

1. Store values as basic `driver.Value` types.
2. Implement common conversions: string, []byte, int64, float64, bool, time.Time, nil.
3. Support destinations that implement `sql.Scanner`.
4. Document unsupported conversions.
5. Add tests against common scan destinations.

Do not copy or fork the full internal `database/sql` conversion implementation for v1. That creates a long-term maintenance obligation against unexported standard-library behavior. The right v1 tradeoff is to support common scalar scans well, make unsupported conversions fail clearly, and reserve fully transparent conversion behavior for a future driver-wrapper API.

Future v2 driver-wrapper mode can rely more naturally on `database/sql` machinery.

---

## 17. Persistence Layer

### 17.1 Local Metadata Store

Use a local SQLite database in `LogDir` to persist:

- Templates.
- Query events, optionally sampled.
- Transition counts.
- Binding rule stats.
- Timing stats.
- Table versions.
- Metrics snapshots.

Persistence is enabled only when `LogDir` is non-empty. This corrects the earlier recommended default of `./.predictivecache`, which would create unexpected files for every wrapper instance and interfere with test isolation.

The Milestone 8 implementation stores bounded model state as a versioned transactional checkpoint plus retained metrics snapshots. It does not persist sessions, argument values, result rows, or exact-cache entries. Original executable SQL is omitted unless `PersistRawSQL` is explicitly enabled.

This SQLite DB is internal metadata, not the user's application DB.

### 17.2 Schema

```sql
CREATE TABLE templates (
    id INTEGER PRIMARY KEY,
    dialect TEXT NOT NULL,
    fingerprint_hash INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    canonical_sql TEXT NOT NULL,
    operation INTEGER NOT NULL,
    is_cacheable BOOLEAN NOT NULL,
    metadata_json TEXT NOT NULL,
    seen_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL
);

CREATE UNIQUE INDEX idx_templates_hash ON templates(fingerprint_hash);

CREATE TABLE transitions (
    context_hash INTEGER NOT NULL,
    context_json TEXT NOT NULL,
    next_template_id INTEGER NOT NULL,
    count INTEGER NOT NULL,
    last_seen_at TEXT NOT NULL,
    stats_json TEXT NOT NULL,
    PRIMARY KEY (context_hash, next_template_id)
);

CREATE TABLE binding_rules (
    rule_id INTEGER PRIMARY KEY,
    from_template_id INTEGER NOT NULL,
    to_template_id INTEGER NOT NULL,
    target_arg_position INTEGER NOT NULL,
    rule_type INTEGER NOT NULL,
    rule_json TEXT NOT NULL,
    trials INTEGER NOT NULL,
    successes INTEGER NOT NULL,
    last_seen_at TEXT NOT NULL
);

CREATE TABLE table_versions (
    table_name TEXT PRIMARY KEY,
    version INTEGER NOT NULL
);

CREATE TABLE metrics_snapshots (
    ts TEXT PRIMARY KEY,
    metrics_json TEXT NOT NULL
);
```

### 17.3 Persistence Strategy

Do not write synchronously on the query path. Use background batching.

```text
Query path -> event channel -> batch writer -> SQLite
```

Default checkpoint trigger:

```text
100 state changes or 1 second, whichever comes first
```

On shutdown, flush pending state.

---

## 18. Metrics and Observability

### 18.1 Required Metrics

```go
type StatsSnapshot struct {
    QueriesTotal uint64
    SelectsTotal uint64
    WritesTotal uint64

    CacheHits uint64
    CacheMisses uint64
    PrefetchAttempts uint64
    PrefetchHits uint64
    PrefetchWasted uint64
    PrefetchErrors uint64

    PredictionsTotal uint64
    PredictionsAccepted uint64
    PredictionsRejectedLowConfidence uint64
    PredictionsRejectedUnboundArgs uint64

    AvgDBLatency time.Duration
    AvgCacheLatency time.Duration
    EstimatedLatencySaved time.Duration

    CacheBytes int64
    CacheEntries int64
    TemplatesTotal int64
    TransitionContextsTotal int64
}
```

### 18.2 Derived Metrics

```text
cache_hit_rate = CacheHits / (CacheHits + CacheMisses)
prefetch_hit_rate = PrefetchHits / PrefetchAttempts
prefetch_waste_rate = PrefetchWasted / PrefetchAttempts
prediction_acceptance_rate = PredictionsAccepted / PredictionsTotal
latency_saved = sum(db_latency_estimate - cache_latency)
```

### 18.3 Explain API

`Explain` helps debug why a query was or was not prefetched.

```go
type ExplainResult struct {
    Template TemplateMeta
    Cacheable bool
    CacheKey CacheKey
    CacheStatus string
    PredictionCandidates []Prediction
    BindingStatus []ArgBindingExplain
    RejectionReason string
}
```

Example output:

```text
Template: SELECT id,total FROM orders WHERE user_id = ?
Cacheable: true
Best prediction: TemplateID 18, p=0.81
Binding: arg0 from previous arg0, confidence=0.93
Prefetch: accepted
```

---

## 19. Concurrency Design

### 19.1 Goroutines

At runtime, `Client` owns:

1. Event processor goroutine.
2. Metadata writer goroutine.
3. Prefetch worker pool.
4. Metrics compaction goroutine.
5. Optional template compaction goroutine.

### 19.2 Channels

```go
type Client struct {
    events chan QueryEvent
    prefetchJobs chan PrefetchJob
    shutdown chan struct{}
}
```

### 19.3 Backpressure

The query path must not block indefinitely. If the event channel is full:

- If `DropEventsOnBackpressure=true`, drop the learning event and increment metric.
- If false, block up to a small timeout.

Default: drop events under pressure.

### 19.4 Locks

Use separate locks per subsystem:

- Template registry lock.
- Predictor lock.
- Binding learner lock.
- Cache lock.
- Metrics atomic counters.

Avoid global locks in the query path.

### 19.5 Snapshots and Hot-Swap

For predictor reads, use immutable snapshots if contention becomes an issue.

```go
type PredictorSnapshot struct {
    contexts map[ContextKey]*ContextNode // immutable copy or copy-on-write
}
```

The event processor updates mutable state and periodically swaps a read-optimized snapshot using `atomic.Value`.

This is optional for v1 but useful if throughput matters.

---

## 20. End-to-End Data Flow

### 20.1 Example Query Sequence

Application executes:

```sql
SELECT id, name FROM users WHERE id = ?          args [42]
SELECT id, total FROM orders WHERE user_id = ?   args [42]
SELECT id, sku FROM order_items WHERE order_id=? args [9001]
```

### 20.2 First Time Through

1. User query is parsed.
2. Template `T1` is created.
3. No cache hit.
4. Query goes to DB.
5. Event emitted.
6. No prediction yet because insufficient history.

Second query:

1. Template `T2` is created.
2. Transition `T1 -> T2` count increments.
3. Binding learner sees `T2.arg0 == T1.arg0`, proposes rule.

Third query:

1. Template `T3` is created.
2. Transition `T2 -> T3` count increments.
3. Binding learner may or may not bind `order_id` depending on observed args/result values.

### 20.3 After Repeated Observations

After enough repetitions:

```text
P(T2 | T1) = 0.87
Binding T2.arg0 = T1.arg0 confidence = 0.94
Avg delay T1->T2 = 25ms
```

Now when `T1` occurs:

1. Predictor outputs `T2` with high probability.
2. Binder binds `T2.arg0 = 42`.
3. Prefetcher runs:

```sql
SELECT id, total FROM orders WHERE user_id = ? args [42]
```

4. Result enters cache.
5. When app asks for `T2`, cache hit occurs.

---

## 21. Complexity Analysis

### 21.1 Query Path

| Step | Complexity |
|---|---:|
| SQL parse | O(length of SQL) |
| Template lookup | O(1) average |
| Cache key build | O(number of args) |
| Cache lookup | O(1) average |
| Event enqueue | O(1) |

The model does not train on the synchronous path.

### 21.2 Predictor Update

For max order `K=3`:

```text
O(K) context updates per query
```

Each update is a hashmap increment.

### 21.3 Prediction

If `TopK` is maintained:

```text
O(K * candidate_count)
```

Typically candidate count is small because each context has limited next-template fanout.

Without `TopK`:

```text
O(out_degree(context))
```

### 21.4 Structural Fallback

Using inverted index:

```text
O(sum posting list lengths for query features + candidates * feature_count)
```

Only used for cold templates or weak contexts.

### 21.5 Memory

Let:

```text
T = number of templates
E = number of observed transition edges
C = number of contexts
R = number of binding rules
```

Memory:

```text
Template registry: O(T)
Transition predictor: O(E + C)
Binding learner: O(R)
Cache: bounded by MaxCacheBytes
Structural index: O(T * avg_feature_count)
```

For a typical service:

```text
T <= 1,000
E <= 10,000
R <= 10,000
cache <= 64MB
```

For a larger service:

```text
T <= 10,000
E <= 100,000
cache <= user configured
```

This is feasible in a Go process.

---

## 22. Failure Modes and Safeguards

### 22.1 Low-Repetition Workloads

Problem:

```text
Queries are ad-hoc and rarely repeat.
```

Behavior:

- Predictor confidence remains low.
- Prefetching rarely occurs.
- Library behaves mostly like a pass-through wrapper.

Safeguard:

```text
No high-confidence prediction -> no prefetch
```

### 22.2 Bad Parameter Binding

Problem:

```text
Predicted template is correct but bound parameter is wrong.
```

Safeguards:

- Require high binding confidence.
- Require minimum rule trials.
- Track wasted prefetches.
- Disable rules with falling confidence.

### 22.3 Write-Heavy Workloads

Problem:

```text
Writes frequently invalidate cache.
```

Behavior:

- Cache hit rate stays low.
- Metrics show high invalidation count.

Safeguard:

- Auto-disable prefetching if waste/invalidation rate exceeds threshold.

### 22.4 Large Result Sets

Problem:

```text
Prefetch consumes too much memory.
```

Safeguards:

- Max rows.
- Max bytes per entry.
- Max total cache bytes.
- Abort materialization after limit.

### 22.5 External Writes

Problem:

```text
Another service writes to DB without wrapper.
```

Safeguard:

- Document limitation.
- Allow user invalidation hooks.
- Conservative TTL.

### 22.6 Parser Failure

Problem:

```text
Parser cannot understand a query.
```

Behavior:

- Mark query as uncacheable/unpredictable.
- Still execute against DB normally.

---

## 23. Package Layout

Recommended repository structure:

```text
predictivecache/
  go.mod
  README.md
  DESIGN.md
  examples/
    ecommerce/
    analytics_dashboard/
  cmd/
    pcache-bench/
  internal/
    parser/
      parser.go
      postgres.go
      mysql.go
      sqlite.go
    registry/
      template_registry.go
    predictor/
      backoff_predictor.go
      context.go
      scoring.go
    binder/
      binding_learner.go
      binder.go
    cache/
      cache.go
      lru.go
      ristretto.go
    prefetch/
      scheduler.go
      worker.go
    store/
      sqlite_store.go
      migrations.go
    metrics/
      metrics.go
    rows/
      rows.go
      live_rows.go
      cached_rows.go
    invalidation/
      table_versions.go
  client.go
  options.go
  context.go
  types.go
```

---

## 24. Core Interfaces

### 24.1 Parser

```go
type Parser interface {
    Normalize(query string, args []any) (*TemplateMeta, error)
}
```

### 24.2 Predictor

```go
type Predictor interface {
    Observe(ev QueryEvent, session *SessionState) error
    Predict(session *SessionState) ([]Prediction, error)
    Snapshot() PredictorSnapshot
    Load(snapshot PredictorSnapshot) error
}
```

### 24.3 Binder

```go
type BindingLearner interface {
    ObserveTransition(prev QueryEvent, curr QueryEvent) error
}

type ParameterBinder interface {
    Bind(ctx context.Context, pred Prediction, session *SessionState) (*ExecutableQuery, error)
}
```

### 24.4 Cache

```go
type ResultCache interface {
    Get(key CacheKey) (*CachedResult, bool)
    Set(key CacheKey, result *CachedResult) bool
    Clear()
    Stats() CacheStats
}
```

### 24.5 Store

```go
type MetadataStore interface {
    SaveTemplate(meta *TemplateMeta) error
    SaveTransition(ctx ContextKey, next TemplateID, stat TransitionStat) error
    SaveBindingRule(rule BindingRule) error
    LoadState() (*PersistedState, error)
    Flush() error
    Close() error
}
```

---

## 25. Implementation Plan

### Phase 0: Offline Simulator and Benchmark Harness

Deliver:

- Deterministic synthetic query-event generator.
- E-commerce workload with route/session metadata and repeated query paths.
- Predictor-only simulation with no database dependency.
- Metrics for prediction accuracy@1/@3, prefetch hit rate, prefetch waste rate, cache hit-rate lift, and memory usage.
- Configurable noise, branching probability, write rate, and result size distribution.

This phase should come before the DB wrapper. It validates whether the transition model and binding rules are strong enough to justify the more complex database integration work.

### Phase 1: Minimal Wrapper + Template Registry

Deliver:

- `Client.Open` / `Client.Wrap`.
- `QueryContext`, `ExecContext`.
- Parser for one dialect.
- Template registry.
- Query event channel.
- Basic metrics.

No prefetch yet.

### Phase 2: Exact Result Cache

Deliver:

- Cache key builder.
- Bounded in-memory cache.
- Custom `Rows` wrapper.
- Cache hit/miss metrics.
- Full clear on writes.

No prediction yet.

### Phase 3: Transition Predictor

Deliver:

- Session tracking.
- Order-1/order-2/order-3 transition counts.
- Backoff scoring.
- Prediction metrics.
- Explain API.

Still no prefetch until prediction can be observed offline.

### Phase 4: Parameter Binding

Deliver:

- Binding rule learner.
- Previous-arg binding.
- Session-value binding.
- Binding confidence scoring.
- No-prefetch if unbound.

### Phase 5: Prefetch Scheduler

Deliver:

- Background prefetch worker pool.
- Prefetch timeout/QPS/concurrency limits.
- Prefetch cache insertion.
- Prefetch hit/waste metrics.

### Phase 6: Table-Version Invalidation

Deliver:

- Table version store.
- Write parser extraction.
- Cache entry version snapshots.
- Version validation on lookup.

### Phase 7: Structural Similarity Fallback

Deliver:

- SQL feature extraction.
- Weighted Jaccard similarity.
- Inverted index.
- Borrowed transition priors for cold templates.
- Metrics comparing fallback vs exact history.

---

## 26. Benchmark and Evaluation Strategy

### 26.0 Benchmark Decision

Existing SQL benchmark suites are useful, but they are not the easiest primary proof for PredictiveCache.

- BenchBase is a mature multi-DBMS JDBC benchmark suite with workloads such as TPC-C, TPC-H, Twitter, Wikipedia, SmallBank, and YCSB.
- go-tpc is a Go-based TPC workload tool with PostgreSQL-compatible database support.
- These tools are valuable for later external workload comparison, but they do not naturally exercise a Go library wrapper, app route/session metadata, conservative parameter binding, or prefetch hit-rate lift over exact caching.

Therefore v1 should use a first-party synthetic workload as the main demo and evaluation harness, then optionally add BenchBase/go-tpc trace replay after the core library works.

### 26.1 Synthetic Demo Workload

Use an e-commerce demo because query flows are intuitive:

```text
GET /users/:id
  SELECT user
  SELECT orders for user
  SELECT recommendations for user

GET /orders/:id
  SELECT order
  SELECT order_items
  SELECT shipment

GET /products/:id
  SELECT product
  SELECT reviews
  SELECT related products
```

### 26.2 Metrics to Report

```text
Baseline DB latency
Cache latency
Prediction accuracy@1
Prediction accuracy@3
Prefetch hit rate
Prefetch hit rate lift over exact cache only
Cache hit-rate lift over exact cache only
Prefetch waste rate
End-to-end p50/p95 latency improvement
Memory usage
CPU overhead
```

Primary success criteria:

```text
prefetch_hit_rate
cache_hit_rate_lift_vs_exact_cache
bounded_memory_usage
```

Demo quality matters, but the project should not optimize polished UI or README claims ahead of these metrics.

### 26.3 Experiment Modes

1. No cache.
2. Exact cache only.
3. Transition predictor + prefetch.
4. Transition predictor + structural fallback.

This proves whether prediction adds value beyond ordinary caching.

---

## 27. README Positioning

Avoid overclaiming.

Good positioning:

```text
PredictiveCache is a local Go library that learns repeated SQL template transitions and prefetches likely next SELECTs using conservative online workload modeling.
```

Avoid:

```text
AI database optimizer
LLM-powered SQL cache
semantic SQL prediction engine
```

Better resume bullet:

```text
Built a local Go predictive caching library that parses SQL into canonical templates, learns online query-transition models, safely binds predicted parameters, and prefetches bounded SELECT results with table-version invalidation and observability metrics.
```

---

## 28. Key Design Rationales

### 28.1 Template IDs Instead of Raw SQL

Raw SQL contains literal values and formatting variation. Template IDs provide stable prediction tokens.

### 28.2 Exact Cache Keys Instead of Fingerprint Keys

Fingerprints collapse queries that may return different results. Cache keys must include normalized args.

### 28.3 Transition Counts Instead of Neural Nets

Transition counts update online, handle new templates naturally, require no retraining, and are fast.

### 28.4 Conservative Binding Instead of Parameter Prediction

Predicting literal values directly is unreliable. Binding rules learned from observed transitions are safer and explainable.

### 28.5 Table-Version Invalidation Instead of Blind TTL Only

TTL alone can serve stale data after writes. Table versions are lightweight and safer when writes go through the wrapper.

### 28.6 Structural Similarity as Fallback Only

Structural overlap can help cold-start templates, but actual observed transitions should dominate.

---

## 29. Research Context

This design is informed by database workload modeling and query recommendation research, but intentionally chooses a simpler architecture suitable for an embeddable Go library.

Relevant research areas:

1. SQL query vector representations for workload analytics.
2. Sequence-aware query recommendation.
3. RNN/Q-learning approaches to next-query prediction.
4. SQL embedding systems for query similarity/retrieval.
5. Traditional caching and prefetching systems.

Important takeaway: learned SQL embeddings and neural sequence models can work in research settings, but they introduce complexity that conflicts with the local, lightweight, dynamically extensible cache-library requirement. For v1, an online transition model is the safer engineering choice.

References to review:

- Query2Vec: An Evaluation of NLP Techniques for Generalized Workload Analytics — https://arxiv.org/abs/1801.05613
- Database-Agnostic Workload Management — https://arxiv.org/abs/1808.08355
- Workload-Aware Query Recommendation Using Deep Learning — EDBT 2023 paper
- Evaluation of Machine Learning Algorithms in Predicting the Next SQL Query from the Future — ACM TODS / ASU publication
- DataSwift-style SQL embedding retrieval approaches for query optimization hints
- PostgreSQL `pg_stat_statements` documentation for normalized query IDs and their limitations — https://www.postgresql.org/docs/current/pgstatstatements.html
- `pg_query_go` for Postgres parse, normalize, and fingerprint support through the actual PostgreSQL parser — https://github.com/pganalyze/pg_query_go
- `pgx` for pure-Go Postgres connectivity and optional `database/sql` adapter support — https://github.com/jackc/pgx
- Go `database/sql` documentation for `Rows`, `Tx`, and connection/transaction semantics — https://pkg.go.dev/database/sql
- BenchBase for external multi-DBMS benchmark references — https://github.com/cmu-db/benchbase
- go-tpc for Go-based TPC workload references with PostgreSQL-compatible support — https://github.com/pingcap/go-tpc

---

## 30. Final Recommendation

Build PredictiveCache v1 as:

```text
Go library
+ DB-like Client API
+ SQL template registry
+ exact result cache
+ variable-order backoff transition predictor
+ conservative parameter binding rule learner
+ bounded background prefetch scheduler
+ table-version invalidation
+ metrics and Explain API
+ optional structural similarity fallback for cold templates
```

Do not build v1 around:

```text
LLM embeddings
GRU/LSTM/Transformer sequence model
SQL generation
fingerprint-only cache keys
unbounded result caching
```

This final design is feasible, scalable, lightweight, and technically defensible. It is also strong as a resume project because the difficult parts are real systems problems: parsing, canonicalization, online workload modeling, concurrency, cache invalidation, safe prefetching, and observability.
