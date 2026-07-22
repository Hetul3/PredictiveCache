# PredictiveCache Milestones

This document turns the engineering specification into an execution plan. The source of truth for design details is `predictivecache_engineering_spec.md`; this file defines implementation order, acceptance gates, and what each milestone should produce.

## Guiding Decisions

- Build Postgres first.
- Use `pgx` for Postgres connectivity.
- Use `pg_query_go` for Postgres parsing and fingerprinting when cgo is acceptable.
- Keep the v1 API as a DB-like client returning `predictivecache.Rows`.
- Treat a transparent `database/sql/driver` wrapper as v2 work.
- Prioritize proof over polish: prefetch hit rate, cache hit-rate lift over exact caching, bounded memory usage, and a clear demo.
- Start with a first-party synthetic benchmark before integrating real database behavior.
- Do not serve global cache hits or run background prefetches inside explicit transactions in v1.

## Success Criteria

The project is successful when it can show, in a repeatable benchmark:

- Higher cache hit rate than exact caching alone.
- Useful prefetch hit rate with acceptable waste rate.
- Bounded memory use under configured limits.
- Low overhead on the synchronous query path.
- Clear metrics explaining why predictions were accepted or rejected.

Initial target metrics for the demo:

- `cache_hit_rate_lift_vs_exact_cache > 0`
- `prefetch_hit_rate >= 50%` on the deterministic warm workload
- `prefetch_waste_rate <= 30%` on the deterministic warm workload
- cache memory remains under the configured budget
- predictor inference stays cheap enough to run per query

These targets may be tightened after the simulator exists.

## Milestone 0: Offline Simulator and Benchmark Harness

Goal: prove the predictor and binding approach before building database integration.

Create:

- A Go module scaffold.
- Core event, template, prediction, binding, and metrics types.
- A deterministic synthetic e-commerce workload generator.
- A predictor-only simulator with no database dependency.
- A benchmark command that compares:
  - no cache
  - exact cache only
  - transition predictor plus prefetch
  - transition predictor plus structural fallback, once available

Workload shape:

- `GET /users/:id`
  - select user
  - select orders for user
  - select recommendations for user
- `GET /orders/:id`
  - select order
  - select order items
  - select shipment
- `GET /products/:id`
  - select product
  - select reviews
  - select related products

Configurable workload parameters:

- request count
- session count
- branch probability
- route mix
- repeated-user skew
- write rate
- result size distribution
- noise/ad-hoc query rate

Acceptance gate:

- Simulator is deterministic with a fixed seed.
- Tests cover transition learning, prediction ranking, binding decisions, and metrics.
- Benchmark output includes prediction accuracy@1/@3, prefetch hit rate, prefetch waste rate, cache hit-rate lift, and memory usage.
- The benchmark demonstrates positive cache hit-rate lift on the warm deterministic workload.

## Milestone 1: Minimal Client, Parser, and Template Registry

Goal: observe real query flow and create stable template IDs.

Create:

- `Client.Open` and `Client.Wrap`.
- `QueryContext`, `QueryRowContext`, `ExecContext`, `Close`, `Stats`, and `Explain` stubs where appropriate.
- Postgres parser implementation.
- Template registry with monotonic `TemplateID`s.
- Query event channel and async event processor.
- Basic metrics.

Parser policy:

- Prefer `pg_query_go` for Postgres normalization and fingerprinting.
- Keep parser dependencies isolated so a pure-Go fallback can exist later.
- Unsupported SQL must execute normally but be marked uncacheable/unpredictable.

Current implementation note:

- The default cgo build uses `pg_query_go/v6` and PostgreSQL's actual parser for parsing, normalization, statement classification, and fingerprints.
- Representative grammar tests cover recursive CTEs, lateral joins, windows, filters, JSON, arrays, casts, set operations, locking, upserts, update-from, delete-using, MERGE, and utility statements.
- The real PostgreSQL integration suite executes advanced syntax against PostgreSQL 15 in addition to parser-only coverage.
- `CGO_ENABLED=0` retains a conservative stdlib fallback for common DML. It does not claim full PostgreSQL grammar support.
- Utility statements are parsed and tracked as uncacheable templates but do not train the transition predictor.
- `pgx` v5.6.0 is pinned for `database/sql` integration while preserving the Go 1.22 module baseline.
- `postgres_integration_test.go` verifies Milestones 1–4 against a real disposable PostgreSQL 15 cluster.
- `scripts/test-postgres-integration.sh` creates, tests, and removes that cluster without touching an existing Postgres service.

Acceptance gate:

- SELECT and write queries produce correct operation metadata.
- Equivalent queries with different literal values map to the same template.
- Distinct query structures map to distinct templates.
- Query execution still works when parsing fails.
- The synchronous path does not block on persistence, training, or prefetch.

## Milestone 2: Exact Result Cache and Rows Wrapper

Goal: implement normal exact caching before predictive prefetching.

Create:

- Cache key builder using dialect, template ID, normalized args, and table-version hash.
- Bounded in-memory cache with TTL, max bytes, max entry bytes, and max rows.
- `Rows` wrapper with live and cached sources.
- Row recording for live misses, subject to limits.
- Common `Scan` conversions plus `sql.Scanner` support.
- Cache hit/miss metrics.
- Safe full-clear invalidation on writes as the initial mode.

Acceptance gate:

- Same template with different args never shares a cache entry.
- Cached rows scan into common destination types.
- Oversized results are not cached.
- Non-deterministic or unsupported SELECTs are not cached.
- Writes invalidate existing cache state.

Current implementation note:

- Exact cache is implemented as a mutex-protected in-memory map with TTL, max total bytes, max entry bytes, and max row count.
- Public cache options include `WithCacheTTL`, `WithMaxCacheBytes`, `WithMaxCacheEntryBytes`, and `WithMaxCacheRows`.
- Live rows are recorded as callers scan them and admitted only after EOF without scan errors.
- Cached rows support common scalar destinations and `sql.Scanner`.
- Writes currently clear the entire exact cache. Table-version invalidation remains Milestone 6.

## Milestone 3: Transition Predictor

Goal: learn query-template sequences online.

Create:

- Session tracking using context-provided route, session, and tenant keys.
- Order-1, order-2, and order-3 transition counts.
- Backoff scoring with smoothing.
- Optional lazy recency decay.
- Prediction metrics.
- Explain output showing context used and score breakdown.

Acceptance gate:

- Predictor updates do not run on the synchronous query path.
- Repeated sequences produce high-confidence predictions.
- Sparse contexts back off cleanly.
- Route-conditioned predictions outperform global predictions in the simulator.
- Tests cover cold, sparse, warm, and branching contexts.

Current implementation note:

- `WithSessionID`, `WithRoute`, and `WithTenant` attach workload context without coupling to a web framework.
- The async event processor owns session-history advancement and transition learning.
- The predictor uses order-1, order-2, and order-3 contexts, route/tenant conditioning, smoothing, and global backoff.
- Session histories are bounded through `WithMaxSessions`; least-recently-seen sessions are evicted when the limit is reached.
- Public prediction controls include `WithMaxContextOrder`, `WithPredictionAlpha`, and `WithMaxPredictionCandidates`.
- `Stats` reports prediction volume, evaluated predictions, accuracy@1/@3, session count, and transition-context count.
- `Explain` reports hypothetical next-template candidates, source, confidence, context order, and context history without mutating model state.
- Lazy recency decay remains optional and is deferred until workload benchmarks show that stale transitions materially reduce accuracy.

## Milestone 4: Parameter Binding

Goal: prefetch only when executable query arguments can be bound safely.

Create:

- Binding rule learner.
- Previous-arg binding.
- Session/context value binding through `WithBindValue`.
- Recent semantic value binding based on observed args.
- Beta-posterior confidence scoring.
- Rejection reason metrics for unbound args and low confidence.

Do not include previous-result-column binding in the MVP prefetch path. Add it only after row recording is stable and metrics show it would unlock many rejected predictions.

Acceptance gate:

- No predicted query is executable unless all args are bound.
- Binding rules require minimum trials and confidence.
- Bad rules lose confidence and stop being selected.
- Tests cover correct binding, ambiguous binding, missing values, and low-confidence rejection.

Current implementation note:

- Query observations carry normalized argument names and values through the asynchronous event processor.
- Learned previous-argument rules use Beta-posterior confidence and minimum trial requirements.
- `WithBindValue` supplies explicit request-scoped semantic values without mutating parent contexts.
- Binding precedence is explicit context value, confident learned previous-argument rule, then recent same-name session value.
- Every predicted argument must bind, and aggregate plan confidence must meet the configured threshold.
- Public controls include `WithBindingMinTrials`, `WithBindingConfidenceThreshold`, and `WithMaxBindingRules`.
- `Explain` reports an aligned binding candidate for each predicted template, including Postgres-ready SQL, executable status, argument source, confidence, source position, and rejection reason.
- `Stats` reports binding attempts, accepted plans, unbound rejections, low-confidence rejections, and bounded rule count without exposing argument values.
- Previous-result-column binding remains deferred until metrics show it would materially reduce otherwise-unbound predictions.

## Milestone 5: Prefetch Scheduler

Goal: execute safe predictions in the background and measure whether they help.

Create:

- Prefetch job queue.
- Worker pool with concurrency, timeout, and QPS limits.
- Cache duplication checks before prefetch.
- Prefetch result materialization with row/byte limits.
- Prefetch hit, waste, error, accepted, and rejected metrics.

Acceptance gate:

- Prefetch never blocks the application query path.
- Prefetch obeys concurrency, timeout, and QPS limits.
- Prefetch only runs for cacheable SELECTs with high prediction and binding confidence.
- Prefetched results are distinguishable from ordinary exact-cache entries.
- Simulator and integration tests show cache hit-rate lift over exact caching alone.

Current implementation note:

- Predictive prefetch is opt-in through `WithPrefetchEnabled`; conservative production defaults require 500 observed events and 0.70 prediction confidence.
- The scheduler uses a bounded non-blocking queue, exact-key in-flight deduplication, configurable workers, a global QPS limiter, and per-query timeouts.
- Prefetch materialization obeys the same row and entry-byte limits as exact caching.
- Prefetched entries track first use as a prefetch hit and expiry, eviction, or invalidation before use as waste.
- Full-cache writes increment a generation token so an already-running prefetch cannot reinsert stale data.
- Metrics distinguish candidates, accepted jobs, attempts, hits, waste, errors, timeouts, and low-confidence, unbound, duplicate, queue-full, or stale rejections.
- Unit and race tests cover scheduler behavior, and the real PostgreSQL integration suite proves that a learned transition executes in the background and serves the next application query from cache.
- The Go-native BenchBase-derived Twitter benchmark compares raw pgx, wrapper-only overhead, exact caching, and predictive caching across independently seeded real PostgreSQL trials.
- The standard independent Twitter transaction mix is retained as a negative/control workload, while a parameter-bindable Twitter session flow measures the repeated request paths PredictiveCache targets.

## Milestone 6: Table-Version Invalidation

Goal: replace full-clear invalidation with table-aware correctness.

Create:

- Table version store.
- Write-table extraction from parsed queries.
- Cache entry table-version snapshots.
- Version validation on cache lookup.
- Optional reverse index from table name to cache keys for eager deletion.

Correctness rule:

- A cache entry may remain in memory after a write, but it must be treated as a miss if any referenced table version changed.
- Do not attempt to patch cached SELECT results in place after writes.

Acceptance gate:

- Writes to `users` invalidate cached reads of `users` but not unrelated tables.
- Joins track all referenced tables.
- External writes remain documented as unsupported unless the user provides invalidation hooks.

Current implementation note:

- The cgo PostgreSQL parser extracts physical read dependencies across joins, subqueries, set operations, and scoped CTEs, while excluding CTE aliases.
- `INSERT`, `UPDATE`, `DELETE`, `MERGE`, and data-modifying CTEs identify their modified target tables.
- Cache entries store immutable table-version snapshots and are rejected as stale when any dependency changes.
- Schema-qualified dependencies also carry an unqualified safety key, preferring conservative over-invalidation when qualified and unqualified SQL are mixed.
- Foreground misses and background prefetches capture versions before database execution and cannot insert results after a related concurrent write.
- Unrelated-table writes preserve valid exact and prefetched cache entries.
- `InvalidateTables` and `InvalidateAll` provide explicit hooks for external writes.
- Successful unparseable or utility `ExecContext` calls and no-cgo builds use conservative full-cache invalidation.
- Metrics report table-version invalidations, full-cache invalidations, stale misses, and completed prefetches.
- The optional reverse index remains deferred; stale entries are removed lazily on lookup or through normal eviction/expiry.

## Milestone 7: Structural Similarity Fallback

Goal: improve cold-start behavior without pretending to have semantic embeddings.

Create:

- SQL structural feature extraction.
- Weighted Jaccard similarity.
- Inverted feature index.
- Borrowed transition priors with a cold-start penalty.
- Metrics comparing fallback predictions against exact-history predictions.

Acceptance gate:

- Structural fallback never dominates strong observed transition history.
- Similarity scores are explainable through feature overlap.
- Fallback improves cold-start metrics in the simulator without unacceptable waste.

Current implementation note:

- The PostgreSQL AST extractor records weighted operation, table, selected-column, predicate, join, shape, and clause features.
- Candidate lookup uses a configurable, memory-bounded inverted feature index with template and per-template feature limits, followed by exact weighted Jaccard ranking.
- Cold templates borrow route-aware order-1 transition distributions from similar observed templates and apply a configurable confidence penalty.
- Any observed transition context for the current template takes precedence over structural fallback.
- Borrowed predictions still use the ordinary conservative binder; binding rules are not transferred between structurally similar templates.
- `Explain` reports neighbor similarity, shared features, borrowed source template, and structural prediction metadata.
- Structural fallback is enabled by default when `pg_query_go` features are available. It disables itself in no-cgo builds.
- The deterministic `structural-cold` simulator scenario reports exact-history and structural modes separately.
- With 24 cold holdout templates, the recorded run improved cache hit rate from 30.2% to 39.9%, improved prefetch hit rate from 73.5% to 79.2%, and reduced waste from 26.5% to 20.8%.
- Unit, race, no-cgo, and real PostgreSQL integration tests cover extraction, ranking, bounded memory, priority, binding, metrics, and background execution.

## Milestone 8: Persistence and Restart Behavior

Goal: persist learned metadata locally without slowing the query path.

Create:

- Local metadata store in `LogDir`.
- Background batched writes.
- Load templates, transition counts, binding rules, table versions, and metrics snapshots on startup.
- Shutdown flush behavior.

Acceptance gate:

- Learned templates and rules survive restart.
- Query path never writes synchronously to disk.
- Corrupt or missing metadata causes graceful fallback to empty state.

Current implementation note:

- Persistence is opt-in through `WithLogDir`; the library does not create files by default.
- A pinned `modernc.org/sqlite` driver provides transactional SQLite storage without adding a cgo requirement.
- Bounded model state is saved as a versioned checkpoint in SQLite every 100 changes or one second by default.
- Startup validates the complete registry, predictor, binder, table-version, and metrics checkpoint before replacing empty in-memory state.
- Templates retain stable IDs, transitions and binding confidence survive restart, and the structural index is rebuilt from persisted features.
- Sessions, argument values, result rows, and exact-cache entries are never persisted.
- Original executable SQL is excluded by default. `WithPersistRawSQL(true)` opts into retaining it for immediate post-restart prefetch execution.
- Malformed SQLite files are quarantined. Invalid checkpoint payloads are ignored and replaced by a clean checkpoint without preventing client startup.
- `Close` drains query events and prefetch workers before performing the final transactional checkpoint.

## Milestone 9: Demo, Documentation, and External Benchmark Trace Replay

Goal: make the project easy to evaluate.

Create:

- README with positioning, quickstart, demo command, architecture diagram, and metrics example.
- Example e-commerce app or command.
- Repeatable benchmark output for cold and warm runs.
- Optional BenchBase/go-tpc trace replay adapter after the core demo works.

Acceptance gate:

- A new engineer can run the demo from the README.
- Metrics clearly show exact cache vs predictive cache behavior.
- Claims avoid "AI database optimizer", "LLM-powered", and unsupported semantic-cache language.

Current implementation note:

- The README now includes project positioning, prerequisites, quickstart commands, the real PostgreSQL demo command, deterministic warm and cold benchmark commands, an architecture diagram, basic API use, invalidation guidance, and a metrics example.
- `cmd/pcache-bench` prints `CACHE_LIFT_VS_EXACT` directly so the main success criterion does not need to be inferred from separate rows.
- The synthetic e-commerce command serves as the repeatable application-flow example and shows exact cache, predictive cache, and predictive plus structural behavior with a fixed seed.
- The structural cold-start command records structural fallback lift, prefetch hit rate, waste rate, structural acceptance, accuracy, and memory use.
- `BENCHMARKS.md` documents the three evaluation layers, BenchBase Twitter provenance, the reason the project uses a Go-native adapter instead of the Java/JDBC harness, and why go-tpc/TPC-style workloads are not the primary fit for this library's next-query prefetch workflow.
- The documented language keeps PredictiveCache scoped to local, explainable online workload modeling and avoids unsupported AI/LLM/semantic-cache claims.

## Definition of Done for Every Milestone

- Tests are added before or alongside implementation.
- All changed packages pass `go test ./...`.
- Public behavior is documented.
- Metrics or explain output exist for new decision points.
- Work is small enough to review as an incremental change.
- Any deviation from the engineering spec is documented with rationale.
