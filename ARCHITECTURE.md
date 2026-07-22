# PredictiveCache Architecture

PredictiveCache is a local Go library that wraps SQL access, learns repeated query-template transitions, and prefetches likely next `SELECT` results into a bounded in-memory cache. The v1 implementation is PostgreSQL-first, uses `database/sql` with `pgx`, parses PostgreSQL with `pg_query_go` when cgo is available, and exposes a custom `predictivecache.Rows` API.

This document describes the implemented v1 architecture. Future work such as a transparent `database/sql/driver` wrapper, full transaction-aware caching, and previous-result-column binding is intentionally shown as out of scope.

## System Context

```mermaid
C4Context
    title System Context
    Person(app, "Go Application", "Service code issuing SQL queries")
    System_Boundary(local, "Application Process") {
        System(pcache, "PredictiveCache", "Local Go predictive SQL result cache")
    }
    SystemDb(pg, "PostgreSQL", "Application database")
    SystemDb(sqlite, "SQLite Metadata Store", "Optional local checkpoint store")
    System_Ext(metrics, "Observability Sink", "Application reads Stats/Explain output")

    Rel(app, pcache, "Calls QueryContext, QueryRowContext, ExecContext")
    Rel(pcache, pg, "Executes foreground queries and background prefetches")
    Rel(pcache, sqlite, "Batched checkpoint/load when WithLogDir is enabled")
    Rel(app, metrics, "Exports or inspects metrics")
```

If a Markdown renderer does not support the C4 Mermaid extension, the same context is:

```text
Go application
  -> PredictiveCache client in the same process
      -> PostgreSQL through database/sql + pgx
      -> optional local SQLite checkpoint
      -> Stats and Explain snapshots for observability
```

## Component Architecture

```mermaid
flowchart TB
    app[Application code]
    ctx[Request context\nsession / route / tenant / bind values]
    client[Client API\nOpen / Wrap / QueryContext / ExecContext]
    parser[PostgreSQL parser\npg_query_go or conservative fallback]
    registry[Template registry\ncanonical SQL -> TemplateID]
    key[Cache key builder\nTemplateID + args + table versions]
    cache[Bounded result cache\nTTL / max bytes / max rows]
    rows[Rows wrapper\nlive rows or cached rows]
    db[(PostgreSQL)]

    channel[Bounded async event channel]
    processor[Event processor]
    predictor[Variable-order transition predictor\norder 1-3 with route/tenant conditioning]
    binder[Binding learner and binder\nprevious arg / context value / recent value]
    structural[Structural fallback index\nweighted SQL feature similarity]
    prefetch[Prefetch scheduler\nqueue / workers / timeout / QPS / dedupe]
    versions[Table version store]
    stats[Metrics and Explain snapshots]
    persist[(Optional SQLite checkpoint)]

    app --> ctx --> client
    client --> parser --> registry --> key
    key --> cache
    cache -- hit --> rows
    cache -- miss --> db --> rows
    client --> channel --> processor
    processor --> predictor
    processor --> binder
    processor --> structural
    processor --> stats
    processor --> persist
    processor --> prefetch
    prefetch --> db
    prefetch --> cache
    client -- writes --> versions
    versions --> key
    versions --> cache
```

## Package Map

| Area | Main files/packages | Responsibility |
|---|---|---|
| Public API | `client.go`, `rows.go`, `options.go`, `context.go` | Client construction, query methods, row wrapper, context helpers, options |
| Cache | `cache.go`, `table_versions.go` | Exact and prefetched result storage, TTL/size bounds, table-version validation |
| Parser | `internal/parser` | PostgreSQL normalization, operation classification, fingerprints, dependency extraction, structural features |
| Registry | `internal/registry` | Stable template IDs and template metadata |
| Predictor | `internal/predictor` | Variable-order backoff transition model |
| Binder | `internal/binder`, `binding.go` | Binding rule learning and executable predicted SQL plans |
| Prefetch | `prefetch.go` | Background worker queue, duplicate suppression, timeout/QPS limits, materialization |
| Persistence | `persistence.go`, `internal/persistence` | Optional SQLite checkpoint save/load |
| Evaluation | `internal/sim`, `internal/workload`, `internal/benchbase/twitter`, `cmd/pcache-bench*` | Synthetic and PostgreSQL benchmark harnesses |

## Foreground Query Flow

This is the synchronous application path. It must stay correct and bounded even when parsing, persistence, prediction, or prefetch fails.

```mermaid
sequenceDiagram
    autonumber
    participant App as Application
    participant Client as PredictiveCache Client
    participant Parser as Parser + Registry
    participant Cache as Result Cache
    participant DB as PostgreSQL
    participant Events as Event Channel
    participant Rows as Rows Wrapper

    App->>Client: QueryContext(ctx, sql, args...)
    Client->>Parser: Normalize and register template
    alt SELECT and cacheable
        Client->>Cache: Lookup exact key(template, args, table versions)
        alt cache hit and versions valid
            Cache-->>Client: Materialized rows
            Client-->>App: cached Rows
            Client-->>Events: non-blocking query event
        else cache miss or stale
            Client->>DB: Execute SQL
            DB-->>Client: sql.Rows
            Client-->>App: live Rows
            Rows-->>Cache: Admit after EOF/Close if within limits
            Client-->>Events: non-blocking query event
        end
    else write, utility, or uncacheable
        Client->>DB: Execute pass-through
        Client->>Cache: Invalidate affected table versions or full cache
        Client-->>Events: non-blocking query event
        Client-->>App: result
    end
```

Foreground guarantees:

- Unsupported SQL executes normally and is marked uncacheable/unpredictable.
- A cache key is never just a fingerprint; it includes normalized arguments and table-version state.
- Live rows are admitted only after successful scan to EOF or close, subject to row and byte limits.
- Writes made through PredictiveCache invalidate affected cached reads before future cache use.
- The event channel is non-blocking; if it fills, the query still proceeds and a dropped-event metric is recorded.

## Async Learning And Prefetch Flow

Training and prefetch scheduling are off the synchronous query path. This keeps application queries from blocking on model updates or disk checkpoints.

```mermaid
sequenceDiagram
    autonumber
    participant Events as Event Channel
    participant Proc as Event Processor
    participant Predictor as Transition Predictor
    participant Binder as Binding Learner
    participant Struct as Structural Index
    participant Scheduler as Prefetch Scheduler
    participant DB as PostgreSQL
    participant Cache as Result Cache
    participant Stats as Metrics
    participant Store as SQLite Checkpoint

    Events->>Proc: Query observation
    Proc->>Stats: Record query/cache/prediction metrics
    Proc->>Predictor: Evaluate previous prediction accuracy
    Proc->>Binder: Observe previous -> current argument relation
    Proc->>Predictor: Update transition counts
    Proc->>Struct: Index structural SQL features when available
    Proc->>Store: Mark checkpoint dirty when persistence is enabled
    Proc->>Predictor: Predict next template candidates
    Proc->>Binder: Bind predicted template args
    alt prediction and binding pass thresholds
        Proc->>Scheduler: Enqueue prefetch job
        Scheduler->>Scheduler: Deduplicate and rate-limit
        Scheduler->>DB: Execute predicted SELECT
        DB-->>Scheduler: rows
        Scheduler->>Cache: Store prefetched result if versions still match
        Scheduler->>Stats: completed / error / timeout / stale
    else rejected
        Proc->>Stats: low confidence / unbound / duplicate / queue full
    end
```

The prefetch path is conservative by design:

- Prefetch is disabled by default.
- A predicted query must be a known cacheable `SELECT`.
- Every argument must bind through an accepted binding plan.
- Background workers are bounded by queue size, concurrency, timeout, and QPS.
- In-flight duplicate prefetches for the same cache key are suppressed.
- If a write changes relevant table versions while a prefetch is running, the prefetched result is rejected as stale.

## Data Flow Diagram

```mermaid
flowchart LR
    sql[Raw SQL + args]
    norm[Canonical template\nfingerprint / op / tables / features]
    id[TemplateID]
    args[Normalized args]
    version[Table version snapshot]
    cacheKey[Exact cache key]
    result[Rows materialization]
    event[Query event]
    history[Session history]
    transition[Transition counts]
    bindRules[Binding rules]
    prediction[Prediction candidates]
    bindPlan[Executable bind plan]
    prefetchRows[Prefetched rows]
    metrics[Metrics + Explain]

    sql --> norm --> id
    sql --> args
    id --> cacheKey
    args --> cacheKey
    version --> cacheKey
    cacheKey --> result
    id --> event
    args --> event
    event --> history --> transition --> prediction
    event --> bindRules --> bindPlan
    prediction --> bindPlan --> prefetchRows --> result
    event --> metrics
    prediction --> metrics
    bindPlan --> metrics
```

## Result Cache And Invalidation Model

```mermaid
stateDiagram-v2
    [*] --> Missing
    Missing --> LiveQuery: cache miss
    LiveQuery --> ExactCached: successful EOF/Close and within limits
    Missing --> PrefetchQueued: accepted prediction
    PrefetchQueued --> Prefetching: worker starts
    Prefetching --> Prefetched: SELECT succeeds and versions match
    Prefetching --> Rejected: timeout / error / oversized / stale
    Prefetched --> PrefetchHit: application reads same key
    Prefetched --> Wasted: expired / evicted / invalidated before use
    ExactCached --> CacheHit: application reads same key
    ExactCached --> Stale: dependent table version changes
    Prefetched --> Stale: dependent table version changes
    Stale --> Missing: lazy removal on lookup or eviction
    CacheHit --> ExactCached
    PrefetchHit --> ExactCached
```

Invalidation rules:

- Parser-extracted read dependencies are stored with cache entries.
- Parser-extracted write targets increment table versions.
- Schema-qualified dependencies also use conservative unqualified safety keys.
- External writes are not observed automatically; applications must call `InvalidateTables` or `InvalidateAll`.
- In no-cgo fallback or unparseable successful writes, invalidation is conservative and may clear the full cache.

## Predictor And Binder Flow

```mermaid
flowchart TB
    current[Current query event]
    session[Session history\nlast 1-3 TemplateIDs]
    route[Route and tenant condition]
    observed{Observed transition context?}
    backoff[Backoff predictor\norder 3 -> order 2 -> order 1 -> global]
    features[SQL structural features]
    neighbors[Similar known templates]
    borrowed[Borrowed transition priors\ncold-start penalty]
    candidates[Ranked template candidates]
    binder[Binding planner]
    contextValue[Explicit WithBindValue]
    previousArg[Learned previous-arg rule]
    recentValue[Recent same-name session value]
    executable{All args bound and confidence high?}
    enqueue[Prefetch enqueue]
    reject[Reject with reason metric]

    current --> session
    session --> observed
    route --> observed
    observed -- yes --> backoff
    observed -- no --> features --> neighbors --> borrowed
    borrowed --> candidates
    backoff --> candidates
    candidates --> binder
    contextValue --> binder
    previousArg --> binder
    recentValue --> binder
    binder --> executable
    executable -- yes --> enqueue
    executable -- no --> reject
```

Binding precedence:

1. Explicit request-scoped semantic values from `WithBindValue`.
2. Confident learned previous-argument rules.
3. Recent same-name session values.

The binder does not invent values. Previous-result-column binding is intentionally not in the v1 prefetch path.

## Persistence Flow

Persistence is opt-in through `WithLogDir`.

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client startup
    participant Store as SQLite metadata DB
    participant Memory as In-memory state
    participant Proc as Event processor
    participant Close as Client Close

    Client->>Store: Open checkpoint if WithLogDir set
    Store-->>Client: Validate checkpoint version and payloads
    alt valid checkpoint
        Client->>Memory: Restore templates, transitions, binding stats, table versions, metrics, structural features
    else missing/corrupt/invalid
        Client->>Memory: Start empty model
        Client->>Store: Quarantine corrupt DB or replace invalid checkpoint
    end
    Proc->>Store: Background batched checkpoint after interval or batch size
    Close->>Proc: Drain events and prefetch workers
    Close->>Store: Final transactional checkpoint
```

Persistence intentionally excludes:

- Result rows.
- Exact cache entries.
- Session histories.
- Query argument values.
- Original executable SQL unless `WithPersistRawSQL(true)` is set.

## Runtime And Concurrency View

```mermaid
flowchart LR
    subgraph AppGoroutines[Application goroutines]
        q1[QueryContext / QueryRowContext]
        e1[ExecContext]
        s1[Stats / Explain]
    end

    subgraph ClientInternals[PredictiveCache goroutines]
        eventLoop[Single event processor]
        prefetchWorkers[Prefetch worker pool]
        checkpoint[Persistence checkpoint loop]
    end

    subgraph SharedState[Shared bounded state]
        cache[Result cache mutex]
        sessions[Session state map]
        model[Predictor / binder / structural index]
        counters[Atomic and locked stats]
    end

    q1 --> cache
    q1 --> eventLoop
    e1 --> cache
    e1 --> eventLoop
    s1 --> counters
    eventLoop --> sessions
    eventLoop --> model
    eventLoop --> prefetchWorkers
    eventLoop --> checkpoint
    prefetchWorkers --> cache
    checkpoint --> model
```

Concurrency boundaries:

- Application calls may run concurrently.
- The event processor serializes model updates, session-history advancement, and prediction feedback.
- Prefetch workers run concurrently but use in-flight key deduplication.
- Cache and stats are protected by internal synchronization.
- Disk checkpoints are batched and never written synchronously from the foreground query path.

## Deployment View

```mermaid
flowchart TB
    subgraph Process[Single Go service process]
        app[Application handlers/jobs]
        pcache[PredictiveCache library]
        mem[(In-memory cache + model)]
    end
    pg[(PostgreSQL)]
    disk[(Optional local LogDir\nSQLite checkpoint)]

    app --> pcache
    pcache --> mem
    pcache --> pg
    pcache --> disk
```

Operational notes:

- No sidecar, daemon, model server, cloud API, or GPU runtime is required.
- PostgreSQL connection uses the application's `database/sql` handle or `Open`.
- Cache and model memory are bounded through options.
- Metadata persistence is local to the process host and should be treated like application state.

## Readiness Decision Matrix

| Workload shape | Recommended mode | Reason |
|---|---|---|
| Repeated exact SQL+args and small hot key set | Regular exact cache or PredictiveCache exact mode | A plain exact cache is simpler and often faster. |
| Repeated multi-query request flow with bindable args and enough inter-query time | Predictive prefetch enabled | Prefetch can lift hit rate before the next query arrives. |
| Large user/key cardinality but stable request route sequence | Predictive prefetch enabled after benchmark tuning | Exact reuse is low; transition learning is useful. |
| One-query transactions or ad-hoc query mix | Predictive prefetch disabled | There is little useful next-query structure. |
| Next query depends on IDs returned by previous result rows | Exact cache only for v1 | Previous-result-column binding is future work. |
| Very tight local-DB query chains with sub-millisecond DB calls | Predictive prefetch disabled or retuned | Background prefetch may land too late and increase DB work. |
| External writers update tables outside PredictiveCache | Use explicit invalidation hooks | The library cannot observe external writes automatically. |

## Failure Modes And Guardrails

| Failure mode | Guardrail |
|---|---|
| Parser failure | Execute normally, mark query uncacheable/unpredictable. |
| Event backlog | Drop event and record metric; do not block foreground query. |
| Low prediction confidence | Reject prefetch and record low-confidence metric. |
| Missing or weak argument binding | Reject prefetch and record unbound/low-confidence metric. |
| Queue full or duplicate prefetch | Reject or suppress and record metric. |
| Prefetch races with write | Compare generation/table versions before cache insert; reject stale result. |
| Oversized result | Do not cache; record cache rejection/error metric. |
| Corrupt persistence DB | Quarantine or ignore checkpoint and start from empty model. |

## Out Of Scope For V1

- Transparent `database/sql/driver` wrapper.
- Full transaction-aware global cache semantics.
- Automatic invalidation for writes performed by other processes.
- Previous-result-column binding.
- Arbitrary SQL generation.
- Heavy neural or external model inference.
- Universal performance claims across all workloads.
