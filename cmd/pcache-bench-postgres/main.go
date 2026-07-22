package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Hetul3/PredictiveCache/internal/benchbase/twitter"
)

func main() {
	var (
		trials            int
		seed              int64
		workers           int
		warmup            int
		measure           int
		thinkTime         time.Duration
		cacheMB           int
		workloadSelector  string
		userCount         int
		tweetsPerUser     int
		zipfS             float64
		zipfV             float64
		prefetchWorkers   int
		prefetchMaxQPS    int
		prefetchTimeout   time.Duration
		libraryCacheItems int
	)
	flag.IntVar(&trials, "trials", 3, "number of independent workload seeds")
	flag.Int64Var(&seed, "seed", 1, "first trial seed")
	flag.IntVar(&workers, "workers", 4, "concurrent benchmark sessions")
	flag.IntVar(&warmup, "warmup", 100, "warmup transactions per worker")
	flag.IntVar(&measure, "requests", 300, "measured transactions per worker")
	flag.DurationVar(&thinkTime, "think-time", 2*time.Millisecond, "delay between application SQL calls")
	flag.IntVar(&cacheMB, "cache-mb", 64, "result-cache budget in MiB")
	flag.StringVar(&workloadSelector, "workloads", "mix,flow", "comma-separated workloads: mix,flow")
	flag.IntVar(&userCount, "users", 500, "number of users in the generated Twitter fixture")
	flag.IntVar(&tweetsPerUser, "tweets-per-user", 40, "number of fixture tweets per user")
	flag.Float64Var(&zipfS, "zipf-s", 0, "optional Zipf skew parameter for generated user IDs; values <= 1 disable skew")
	flag.Float64Var(&zipfV, "zipf-v", 1, "Zipf v parameter when -zipf-s is greater than 1")
	flag.IntVar(&prefetchWorkers, "prefetch-workers", 2, "predictive prefetch worker count")
	flag.IntVar(&prefetchMaxQPS, "prefetch-qps", 1000, "predictive prefetch global QPS limit")
	flag.DurationVar(&prefetchTimeout, "prefetch-timeout", 500*time.Millisecond, "predictive prefetch query timeout")
	flag.IntVar(&libraryCacheItems, "library-cache-items", 100000, "entry capacity for the imported Go LRU cache baseline")
	flag.Parse()

	dsn := os.Getenv("PCACHE_BENCH_DATABASE_URL")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "PCACHE_BENCH_DATABASE_URL is required; use ./scripts/run-benchbase-twitter.sh")
		os.Exit(2)
	}
	if trials <= 0 {
		fatalf("trials must be positive")
	}

	db, err := sql.Open("pgx", dsn)
	must(err)
	defer db.Close()
	db.SetMaxOpenConns(workers + 8)
	db.SetMaxIdleConns(workers + 8)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	must(db.PingContext(ctx))

	kinds, err := parseWorkloads(workloadSelector)
	must(err)
	modes := []twitter.Mode{
		twitter.ModeRawDB,
		twitter.ModeWrapperNoCache,
		twitter.ModeLibraryLRU,
		twitter.ModeExactCache,
		twitter.ModePredictive,
	}
	runCfg := twitter.DefaultRunConfig()
	runCfg.CacheBytes = int64(cacheMB) * 1024 * 1024
	runCfg.ThinkTime = thinkTime
	runCfg.PrefetchWorkers = prefetchWorkers
	runCfg.PrefetchMaxQPS = prefetchMaxQPS
	runCfg.PrefetchTimeout = prefetchTimeout
	runCfg.LibraryCacheItems = libraryCacheItems

	var results []twitter.Result
	for trial := 0; trial < trials; trial++ {
		for _, kind := range kinds {
			workloadCfg := twitter.DefaultConfig()
			workloadCfg.Kind = kind
			workloadCfg.Seed = seed + int64(trial)
			workloadCfg.Workers = workers
			workloadCfg.WarmupPerWorker = warmup
			workloadCfg.MeasurePerWorker = measure
			workloadCfg.UserCount = userCount
			workloadCfg.TweetsPerUser = tweetsPerUser
			workloadCfg.ZipfS = zipfS
			workloadCfg.ZipfV = zipfV
			workload := twitter.Generate(workloadCfg)

			for _, mode := range modes {
				fmt.Fprintf(os.Stderr, "running workload=%s seed=%d mode=%s\n", kind, workload.Seed, mode)
				must(twitter.ResetFixture(ctx, db, workloadCfg))
				result, err := twitter.RunPostgres(ctx, db, workload, mode, runCfg)
				must(err)
				results = append(results, result)
			}
		}
	}
	twitter.CompareResults(results)
	printTrials(results)
	fmt.Println()
	printSummary(results)
}

func parseWorkloads(value string) ([]twitter.WorkloadKind, error) {
	var kinds []twitter.WorkloadKind
	seen := make(map[twitter.WorkloadKind]bool)
	for _, item := range strings.Split(value, ",") {
		var kind twitter.WorkloadKind
		switch strings.TrimSpace(item) {
		case "mix":
			kind = twitter.WorkloadMix
		case "flow":
			kind = twitter.WorkloadSessionFlow
		case "":
			continue
		default:
			return nil, fmt.Errorf("unsupported workload %q", item)
		}
		if !seen[kind] {
			kinds = append(kinds, kind)
			seen[kind] = true
		}
	}
	if len(kinds) == 0 {
		return nil, fmt.Errorf("at least one workload is required")
	}
	return kinds, nil
}

func printTrials(results []twitter.Result) {
	writer := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "WORKLOAD\tSEED\tMODE\tTX/S\tP50_US\tP95_US\tCACHE_HIT\tPF_ACCEPT/TRY\tPREFETCH_HIT\tWASTE\tUNBOUND\tLOW_CONF\tPG_QUERIES\tDB_REDUCTION\tLIFT_VS_EXACT\tCACHE_KB")
	for _, result := range results {
		fmt.Fprintf(
			writer,
			"%s\t%d\t%s\t%.1f\t%.1f\t%.1f\t%.3f\t%d/%d\t%.3f\t%.3f\t%d\t%d\t%d\t%.3f\t%.3f\t%d\n",
			result.Workload,
			result.Seed,
			result.Mode,
			result.TransactionsPerSecond,
			microseconds(result.CallLatencyP50),
			microseconds(result.CallLatencyP95),
			result.CacheHitRate,
			result.PrefetchAccepted,
			result.PrefetchAttempts,
			result.PrefetchHitRate,
			result.PrefetchWasteRate,
			result.PrefetchRejectedUnbound,
			result.PrefetchRejectedLowConf,
			result.PostgresQueries,
			result.DatabaseQueryReduction,
			result.CacheHitRateLiftVsExact,
			result.CacheBytesBeforeFlush/1024,
		)
	}
	writer.Flush()
}

type aggregate struct {
	count             int
	txPerSecond       float64
	p50               float64
	p95               float64
	cacheHit          float64
	prefetchHit       float64
	waste             float64
	postgresQueries   float64
	dbReduction       float64
	cacheLift         float64
	postgresQueryLift float64
}

func printSummary(results []twitter.Result) {
	aggregates := make(map[string]*aggregate)
	for _, result := range results {
		key := fmt.Sprintf("%s/%s", result.Workload, result.Mode)
		current := aggregates[key]
		if current == nil {
			current = &aggregate{}
			aggregates[key] = current
		}
		current.count++
		current.txPerSecond += result.TransactionsPerSecond
		current.p50 += microseconds(result.CallLatencyP50)
		current.p95 += microseconds(result.CallLatencyP95)
		current.cacheHit += result.CacheHitRate
		current.prefetchHit += result.PrefetchHitRate
		current.waste += result.PrefetchWasteRate
		current.postgresQueries += float64(result.PostgresQueries)
		current.dbReduction += result.DatabaseQueryReduction
		current.cacheLift += result.CacheHitRateLiftVsExact
		current.postgresQueryLift += result.PostgresQueryLiftVsExact
	}
	keys := make([]string, 0, len(aggregates))
	for key := range aggregates {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	writer := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "MEAN_WORKLOAD/MODE\tTX/S\tP50_US\tP95_US\tCACHE_HIT\tPREFETCH_HIT\tWASTE\tPG_QUERIES\tDB_REDUCTION\tCACHE_LIFT\tPG_QUERY_LIFT")
	for _, key := range keys {
		value := aggregates[key]
		n := float64(value.count)
		fmt.Fprintf(
			writer,
			"%s\t%.1f\t%.1f\t%.1f\t%.3f\t%.3f\t%.3f\t%.1f\t%.3f\t%.3f\t%.3f\n",
			key,
			value.txPerSecond/n,
			value.p50/n,
			value.p95/n,
			value.cacheHit/n,
			value.prefetchHit/n,
			value.waste/n,
			value.postgresQueries/n,
			value.dbReduction/n,
			value.cacheLift/n,
			value.postgresQueryLift/n,
		)
	}
	writer.Flush()
}

func microseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Microsecond)
}

func must(err error) {
	if err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "benchmark failed: "+format+"\n", args...)
	os.Exit(1)
}
