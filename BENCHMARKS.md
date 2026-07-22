# Benchmarking PredictiveCache

PredictiveCache uses three evaluation layers:

- `ecommerce`: a first-party deterministic synthetic request-flow benchmark.
- `structural-cold`: a first-party deterministic cold-start benchmark for structural fallback.
- `twitter_mix` and `twitter_session_flow`: Go-native PostgreSQL benchmarks derived from BenchBase Twitter definitions.

The first-party benchmarks are the fastest way to verify cache hit-rate lift and prefetch quality after code changes. The BenchBase-derived benchmark is used to measure real PostgreSQL behavior through the public wrapper API.

## BenchBase-Derived PostgreSQL Benchmark

The Go-native PostgreSQL benchmark is derived from Carnegie Mellon Database Group's [BenchBase Twitter benchmark](https://github.com/cmu-db/benchbase/tree/main/src/main/java/com/oltpbenchmark/benchmarks/twitter).

It reproduces:

- The baseline scale of 500 users and 20,000 tweets.
- The `GetTweet`, `GetTweetsFromFollowing`, `GetFollowers`, `GetUserTweets`, and `InsertTweet` procedure shapes.
- The standard transaction weights of `1/1/7/90/1`.
- The limits of 10 tweets per user and 20 follower IDs.
- Concurrent worker sessions and independently seeded trials.

This project does not execute BenchBase's Java/JDBC harness. The workload is implemented in Go so every application query can run through the public PredictiveCache wrapper.

Primary upstream definitions:

- [Twitter configuration](https://github.com/cmu-db/benchbase/blob/main/config/postgres/sample_twitter_config.xml)
- [TwitterWorker transaction mapping](https://github.com/cmu-db/benchbase/blob/main/src/main/java/com/oltpbenchmark/benchmarks/twitter/TwitterWorker.java)
- [TwitterConstants](https://github.com/cmu-db/benchbase/blob/main/src/main/java/com/oltpbenchmark/benchmarks/twitter/TwitterConstants.java)
- [Twitter procedures](https://github.com/cmu-db/benchbase/tree/main/src/main/java/com/oltpbenchmark/benchmarks/twitter/procedures)

BenchBase also includes workloads such as TPC-C, TPC-H, TATP, SmallBank, Wikipedia, Voter, YCSB, and others. The current project keeps Twitter as the external reference because it has a compact social-feed schema, read-heavy procedure mix, and repeated user-scoped request shapes. TPC-C and TPC-H are useful database benchmarks, but they are less direct for evaluating this library's application-level next-query prefetch behavior.

`go-tpc` was also checked as an external option. It is useful for TPC-C/TPC-H style database benchmarking and supports PostgreSQL-compatible databases, but it does not directly exercise an embeddable Go cache wrapper around each application query. For this milestone, adapting BenchBase Twitter procedure shapes into the existing Go harness is the lower-maintenance path.

## Workloads

`twitter_mix` preserves the standard BenchBase operation mix. Operations and user IDs are independently selected, so it is a control for wrapper overhead, exact caching, invalidation, and speculative waste. It is not expected to favor next-query prediction.

`twitter_session_flow` uses three parameter-bindable SQL statements from the same Twitter workload:

```text
GetUserTweets(user)
GetFollowerIDs(user)
GetFollowingIDs(user)
```

This represents an application request path where the same user parameter is reused. It measures the workload PredictiveCache is designed for without inventing new tables or query categories.

The original two-stage BenchBase follower procedures are retained in `twitter_mix`. Their second query depends on IDs returned by the first query. PredictiveCache cannot prefetch that second query until previous-result-column binding is implemented.

## Compared Modes

- `raw_db`: direct `database/sql` with pgx.
- `wrapper_no_cache`: PredictiveCache parsing and learning with cache admission disabled.
- `library_lru_cache`: application-level exact caching through `github.com/hashicorp/golang-lru/v2`, keyed by SQL plus args. Writes conservatively purge the LRU cache.
- `exact_cache`: bounded exact result caching without predictive prefetch.
- `predictive_cache`: exact cache plus the Milestone 5 predictor, binder, and scheduler.

Every mode receives the same generated trace and a freshly recreated PostgreSQL fixture. Warmup precedes measurement. Cache hit rate, latency, database-query count, and throughput are measurement-only. Prefetch hit and waste rates cover warmup plus measurement so warmup-created entries consumed during measurement have a valid denominator.

## Run

The script creates and removes a temporary local PostgreSQL cluster. Docker and Colima are not used.

```sh
./scripts/run-benchbase-twitter.sh
```

Example customized run:

```sh
./scripts/run-benchbase-twitter.sh \
  -trials 5 \
  -workers 8 \
  -warmup 200 \
  -requests 500 \
  -think-time 2ms \
  -cache-mb 64 \
  -users 500 \
  -prefetch-workers 4
```

The transaction counts for `twitter_mix` are rounded to complete 100-operation weight blocks.

## June 22, 2026 Baseline

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 2ms
```

Mean results:

| Workload | Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Twitter mix | Exact | 1433.1 | 266.8 us | 999.3 us | 68.7% | - | - | 413.7 |
| Twitter mix | Predictive | 1411.3 | 309.6 us | 1100.3 us | 68.8% | 80.1% | 19.9% | 421.3 |
| Session flow | Exact | 529.7 | 239.1 us | 718.8 us | 82.6% | - | - | 626.3 |
| Session flow | Predictive | 536.3 | 226.0 us | 666.9 us | 93.8% | 95.8% | 4.2% | 639.7 |

Interpretation:

- Table-version invalidation allows exact cache entries unrelated to Twitter writes to survive, raising the standard mix's exact-cache hit rate substantially.
- Predictive prefetch should remain disabled for the standard Twitter mix. Despite a high measured prefetch-use rate, it added only 0.1 percentage points of application cache hit rate, reduced throughput, and increased PostgreSQL work by 1.8% versus exact caching.
- The repeated session flow gained 11.2 percentage points of cache hit rate and improved both p50 and p95 call latency.
- Useful prefetch moves database work earlier; it does not necessarily eliminate that work. The session flow issued 2.1% more PostgreSQL queries than exact caching.
- The wrapper adds measurable overhead on local sub-millisecond queries. Benefits should be evaluated against realistic database latency and request think time.

These results are local measurements, not universal performance claims.

## June 25, 2026 Regular Cache Comparison Sweep

This sweep compares PredictiveCache with a regular imported Go cache library. The regular baseline uses `github.com/hashicorp/golang-lru/v2`, a fixed-size thread-safe LRU cache, as an application-level exact cache. It does not parse SQL, learn transitions, prefetch, or perform table-aware invalidation.

Cache hit-rate graph, three-trial means:

```text
Scenario                         LRU exact      Predictive     Use Predictive?
Flow, 500 users, 5ms gap         ################# 82.6%  ################### 94.2%  Maybe
Flow, 5000 users, 5ms gap        #### 17.5%             ############## 72.4%       Yes
Flow, 5000 users, 2ms gap        #### 17.5%             ###### 27.5%              No
Twitter mix, 500 users, 2ms gap  ## 11.5%               ############## 68.8%      No
Flow, 500 users, tiny LRU        ## 7.6%                ################### 94.2%  Yes, if exact cache is capacity-bound
```

### Low-Cardinality Flow

This is the case where a regular exact cache should do well because user IDs repeat frequently.

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -workloads flow \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 5ms \
  -users 500 \
  -prefetch-workers 8 \
  -library-cache-items 100000
```

Mean result:

| Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries | Cache lift vs exact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LRU exact | 234.8 | 3.5 us | 398.9 us | 82.6% | - | - | 626.0 | - |
| PredictiveCache exact | 220.2 | 288.2 us | 1056.8 us | 82.6% | - | - | 627.0 | - |
| PredictiveCache predictive | 219.1 | 285.7 us | 1011.3 us | 94.2% | 100.0% | 0.0% | 625.0 | +11.6 pp |

Interpretation:

- A regular LRU cache is excellent when exact SQL+args repeat often.
- PredictiveCache increases hit rate, but this local benchmark does not show a latency win over a plain LRU because exact hits are already cheap.
- This is a borderline case: use the simpler exact cache unless the extra hit-rate matters more than wrapper overhead.

### High-Cardinality Flow With Enough Inter-Query Gap

This is the current best real-PostgreSQL use case. Each request performs three bindable queries for the same user, but the larger user pool prevents exact caching from winning through repeated IDs.

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -workloads flow \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 5ms \
  -users 5000 \
  -prefetch-workers 8 \
  -library-cache-items 100000
```

Mean result:

| Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries | Cache lift vs exact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LRU exact | 222.2 | 256.5 us | 1414.4 us | 17.5% | - | - | 2969.0 | - |
| PredictiveCache exact | 208.8 | 504.6 us | 2003.8 us | 17.5% | - | - | 2969.0 | - |
| PredictiveCache predictive | 225.7 | 324.0 us | 1100.7 us | 72.4% | 99.8% | 0.2% | 2973.3 | +54.9 pp |

Interpretation:

- PredictiveCache materially improves hit rate over both exact caches.
- It reduces p95 latency versus the regular LRU baseline because downstream request queries are often already prefetched.
- PostgreSQL query count is approximately the same as exact caching because useful prefetch moves work earlier rather than eliminating it.

### High-Cardinality Flow With Too Little Inter-Query Gap

The same high-cardinality workload at `-think-time 2ms` is not a good predictive-cache result.

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -workloads flow \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 2ms \
  -users 5000 \
  -prefetch-workers 8 \
  -library-cache-items 100000
```

Mean result:

| Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries | PostgreSQL query lift vs exact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LRU exact | 529.0 | 142.7 us | 741.3 us | 17.5% | - | - | 2969.0 | - |
| PredictiveCache exact | 492.1 | 330.4 us | 992.4 us | 17.5% | - | - | 2969.0 | - |
| PredictiveCache predictive | 563.0 | 247.5 us | 525.2 us | 27.5% | 27.0% | 73.0% | 4642.7 | -56.4% |

Interpretation:

- PredictiveCache raises hit rate and lowers p95, but the cost is too high: 73.0% prefetch waste and 56.4% more PostgreSQL queries than exact caching.
- The model still accepts bindable predictions, but many prefetches complete too late for the immediately following call against a fast local PostgreSQL instance.
- This is a timing limitation of the current asynchronous design, not a result that should be marketed as a win.

### Standard Twitter Mix Control

The standard Twitter mix remains a negative/control workload. It has mostly one-statement transactions and result-dependent second-stage procedures, so predictive prefetch has little useful work to do.

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -workloads mix \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 2ms \
  -users 500 \
  -prefetch-workers 2 \
  -library-cache-items 100000
```

Mean result:

| Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries | Cache lift vs exact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LRU exact | 1436.5 | 146.8 us | 847.0 us | 11.5% | - | - | 1148.0 | - |
| PredictiveCache exact | 1403.3 | 280.7 us | 752.6 us | 68.7% | - | - | 413.3 | - |
| PredictiveCache predictive | 1411.9 | 299.0 us | 801.2 us | 68.8% | 74.2% | 25.8% | 419.3 | +0.1 pp |

Interpretation:

- Predictive prefetch should remain disabled for this workload.
- PredictiveCache exact caching beats the plain LRU hit rate because table-aware invalidation avoids purging entries for unrelated writes.
- Predictive prefetch adds database work without meaningful cache-hit lift.

### Small Regular LRU Capacity

This sweep constrains only the imported LRU baseline to 100 entries. It is not a direct apples-to-apples memory limit against PredictiveCache; it shows what happens when a regular exact cache is undersized for the working set.

Command:

```sh
./scripts/run-benchbase-twitter.sh \
  -workloads flow \
  -trials 3 \
  -workers 4 \
  -warmup 100 \
  -requests 300 \
  -think-time 5ms \
  -users 500 \
  -prefetch-workers 8 \
  -library-cache-items 100
```

Mean result:

| Mode | tx/s | p50 | p95 | Cache hit | Prefetch hit | Waste | PostgreSQL queries |
|---|---:|---:|---:|---:|---:|---:|---:|
| LRU exact, 100 entries | 215.6 | 297.0 us | 2117.7 us | 7.6% | - | - | 3327.0 |
| PredictiveCache exact | 216.0 | 318.5 us | 1161.8 us | 82.6% | - | - | 625.0 |
| PredictiveCache predictive | 214.9 | 315.8 us | 1124.2 us | 94.2% | 100.0% | 0.0% | 625.7 |

Interpretation:

- A regular exact cache works only if it can retain the hot exact-key working set.
- PredictiveCache still needs adequate memory, but its measured configuration here was not capacity-bound.

## Synthetic E-Commerce Warm Scenario

This scenario is first-party and deterministic. It exercises repeated application request paths where the next SELECT usually reuses the current request parameter.

Command:

```sh
go run ./cmd/pcache-bench -requests 1200 -seed 7 -write-percent 0 -noise-percent 0
```

June 25, 2026 result:

| Mode | Selects | Cache hit | Cache lift vs exact | Prefetch hit | Waste | Accuracy@1 | Memory |
|---|---:|---:|---:|---:|---:|---:|---:|
| No cache | 3600 | 0.0% | 0.0 pp | - | - | 99.6% | 11 KiB |
| Exact cache | 3600 | 3.1% | 0.0 pp | - | - | 99.6% | 8318 KiB |
| Predictive | 3600 | 66.8% | 63.7 pp | 100.0% | 0.0% | 99.6% | 8318 KiB |
| Predictive plus structural fallback | 3600 | 66.8% | 63.7 pp | 100.0% | 0.0% | 99.6% | 8318 KiB |

Interpretation:

- Exact caching alone has low hit rate because IDs are spread across a large pool.
- Predictive prefetch succeeds because the request flow is repeated and bindable.
- Structural fallback is neutral here because the templates are already warm; it should not override observed transition history.

## Structural Cold-Start Scenario

Milestone 7 adds a deterministic synthetic holdout that compares exact-history prediction with structural fallback. It trains one source-to-target flow, trains a more frequent unrelated distractor flow, then presents unique unseen source templates that structurally resemble the trained source. Arguments use the normal recent-value binder.

Command:

```sh
go run ./cmd/pcache-bench -scenario structural-cold -cold-templates 24
```

June 25, 2026 result:

| Mode | Cache hit | Cache lift vs exact | Prefetch hit | Waste | Accuracy@1 | Structural accepted | Structural accuracy@1 | Memory |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Exact-history predictive | 30.2% | 30.2 pp | 73.5% | 26.5% | 79.7% | 0 | - | 144 KiB |
| Predictive plus structural fallback | 39.9% | 39.9 pp | 79.2% | 20.8% | 99.2% | 24 | 100.0% | 153 KiB |

The scenario is intentionally synthetic and tests cold-start discrimination, not PostgreSQL execution cost. The real PostgreSQL integration suite separately verifies that a structurally borrowed transition executes in the background and serves the next application query from cache.
