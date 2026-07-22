package twitter

import (
	"reflect"
	"testing"
)

func TestGenerateMixUsesBenchBaseTwitterWeights(t *testing.T) {
	workload := Generate(Config{
		Kind:             WorkloadMix,
		Seed:             11,
		Workers:          2,
		WarmupPerWorker:  100,
		MeasurePerWorker: 200,
		UserCount:        1000,
		TweetsPerUser:    10,
	})

	counts := make(map[Operation]int)
	for _, worker := range workload.Workers {
		for _, transaction := range append(worker.Warmup, worker.Measure...) {
			if len(transaction.Steps) != 1 {
				t.Fatalf("mix transaction has %d steps, want 1", len(transaction.Steps))
			}
			counts[transaction.Steps[0].Operation]++
		}
	}

	// Six 100-transaction blocks across warmup and measurement.
	want := map[Operation]int{
		OpGetTweet:               6,
		OpGetTweetsFromFollowing: 6,
		OpGetFollowers:           42,
		OpGetUserTweets:          540,
		OpInsertTweet:            6,
	}
	if !reflect.DeepEqual(counts, want) {
		t.Fatalf("operation counts = %#v, want %#v", counts, want)
	}
}

func TestGenerateIsDeterministicForSeedAndVariesAcrossSeeds(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Workers = 2
	cfg.WarmupPerWorker = 10
	cfg.MeasurePerWorker = 20
	cfg.Seed = 17

	first := Generate(cfg)
	second := Generate(cfg)
	if !reflect.DeepEqual(first, second) {
		t.Fatal("same seed produced different workloads")
	}

	cfg.Seed++
	third := Generate(cfg)
	if reflect.DeepEqual(first, third) {
		t.Fatal("different seeds produced identical workloads")
	}
}

func TestGenerateSessionFlowUsesSameUserAcrossBindableSequence(t *testing.T) {
	workload := Generate(Config{
		Kind:             WorkloadSessionFlow,
		Seed:             23,
		Workers:          1,
		WarmupPerWorker:  2,
		MeasurePerWorker: 3,
		UserCount:        100,
		TweetsPerUser:    5,
	})

	for _, transaction := range append(workload.Workers[0].Warmup, workload.Workers[0].Measure...) {
		if len(transaction.Steps) != 3 {
			t.Fatalf("flow transaction has %d steps, want 3", len(transaction.Steps))
		}
		wantOperations := []Operation{OpGetUserTweets, OpGetFollowerIDs, OpGetFollowingIDs}
		for i, step := range transaction.Steps {
			if step.Operation != wantOperations[i] {
				t.Fatalf("step %d operation = %q, want %q", i, step.Operation, wantOperations[i])
			}
			if step.UserID != transaction.UserID {
				t.Fatalf("step %d user = %d, want transaction user %d", i, step.UserID, transaction.UserID)
			}
		}
	}
}

func TestNormalizeConfigRoundsMixCountsToCompleteWeightBlocks(t *testing.T) {
	cfg := normalizeConfig(Config{
		Kind:             WorkloadMix,
		Workers:          1,
		WarmupPerWorker:  149,
		MeasurePerWorker: 251,
	})
	if cfg.WarmupPerWorker != 100 {
		t.Fatalf("warmup count = %d, want 100", cfg.WarmupPerWorker)
	}
	if cfg.MeasurePerWorker != 300 {
		t.Fatalf("measurement count = %d, want 300", cfg.MeasurePerWorker)
	}
}
