package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"text/tabwriter"

	"github.com/Hetul3/PredictiveCache/internal/sim"
	"github.com/Hetul3/PredictiveCache/internal/workload"
)

func main() {
	var cfg workload.Config
	var cacheMB int
	var scenario string
	var coldTemplates int
	flag.Int64Var(&cfg.Seed, "seed", 1, "deterministic workload seed")
	flag.IntVar(&cfg.Requests, "requests", 1000, "number of synthetic requests")
	flag.IntVar(&cfg.Sessions, "sessions", 100, "number of synthetic sessions")
	flag.IntVar(&cfg.UserPool, "user-pool", 10000, "number of distinct user IDs")
	flag.IntVar(&cfg.OrderPool, "order-pool", 10000, "number of distinct order IDs")
	flag.IntVar(&cfg.ProductPool, "product-pool", 2000, "number of distinct product IDs")
	flag.IntVar(&cfg.WritePercent, "write-percent", 2, "percentage of write requests")
	flag.IntVar(&cfg.NoisePercent, "noise-percent", 5, "percentage of uncacheable noise requests")
	flag.IntVar(&cacheMB, "cache-mb", 64, "simulated cache budget in MiB")
	flag.StringVar(&scenario, "scenario", "ecommerce", "benchmark scenario: ecommerce or structural-cold")
	flag.IntVar(&coldTemplates, "cold-templates", 24, "unseen templates in the structural-cold scenario")
	flag.Parse()

	var w workload.Workload
	switch scenario {
	case "ecommerce":
		w = workload.GenerateECommerce(cfg)
	case "structural-cold":
		w = workload.GenerateStructuralColdStart(coldTemplates)
	default:
		fmt.Fprintf(os.Stderr, "unknown scenario %q\n", scenario)
		os.Exit(2)
	}
	simCfg := sim.DefaultConfig(sim.ModePredictive)
	simCfg.MaxCacheBytes = int64(cacheMB) * 1024 * 1024
	results, err := sim.Compare(w, simCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}
	printResults(results)
}

func printResults(results []sim.Result) {
	writeResults(os.Stdout, results)
}

func writeResults(out io.Writer, results []sim.Result) {
	writer := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "MODE\tSELECTS\tCACHE_HIT_RATE\tCACHE_LIFT_VS_EXACT\tPREFETCH_HIT_RATE\tPREFETCH_WASTE_RATE\tACC@1\tACC@3\tSTRUCTURAL_ACCEPTED\tSTRUCTURAL_ACC@1\tMEMORY_KB")
	for _, result := range results {
		fmt.Fprintf(
			writer,
			"%s\t%d\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%d\t%.3f\t%d\n",
			result.Mode,
			result.Selects,
			result.CacheHitRate,
			result.CacheHitRateLiftVsBase,
			result.PrefetchHitRate,
			result.PrefetchWasteRate,
			result.PredictionAccuracyAt1,
			result.PredictionAccuracyAt3,
			result.StructuralFallbackAccepted,
			result.StructuralFallbackAccuracyAt1,
			result.MemoryBytes/1024,
		)
	}
	writer.Flush()
}
