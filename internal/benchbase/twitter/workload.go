// Package twitter generates reproducible workloads derived from the BenchBase
// Twitter benchmark's transaction weights and SQL procedures.
package twitter

import (
	"fmt"
	"math/rand"
)

type WorkloadKind string

const (
	WorkloadMix         WorkloadKind = "twitter_mix"
	WorkloadSessionFlow WorkloadKind = "twitter_session_flow"
)

type Operation string

const (
	OpGetTweet               Operation = "get_tweet"
	OpGetTweetsFromFollowing Operation = "get_tweets_from_following"
	OpGetFollowers           Operation = "get_followers"
	OpGetUserTweets          Operation = "get_user_tweets"
	OpInsertTweet            Operation = "insert_tweet"
	OpGetFollowerIDs         Operation = "get_follower_ids"
	OpGetFollowingIDs        Operation = "get_following_ids"
)

type Config struct {
	Kind             WorkloadKind
	Seed             int64
	Workers          int
	WarmupPerWorker  int
	MeasurePerWorker int
	UserCount        int
	TweetsPerUser    int
	ZipfS            float64
	ZipfV            float64
}

type Workload struct {
	Kind    WorkloadKind
	Seed    int64
	Workers []WorkerWorkload
}

type WorkerWorkload struct {
	SessionID string
	Warmup    []Transaction
	Measure   []Transaction
}

type Transaction struct {
	Route  string
	UserID int64
	Steps  []Step
}

type Step struct {
	Operation Operation
	UserID    int64
	TweetID   int64
	Text      string
}

func DefaultConfig() Config {
	return Config{
		Kind:             WorkloadMix,
		Seed:             1,
		Workers:          4,
		WarmupPerWorker:  100,
		MeasurePerWorker: 300,
		UserCount:        500,
		TweetsPerUser:    40,
		ZipfS:            0,
		ZipfV:            1,
	}
}

func Generate(cfg Config) Workload {
	cfg = normalizeConfig(cfg)
	workload := Workload{
		Kind:    cfg.Kind,
		Seed:    cfg.Seed,
		Workers: make([]WorkerWorkload, cfg.Workers),
	}
	for worker := 0; worker < cfg.Workers; worker++ {
		rng := rand.New(rand.NewSource(cfg.Seed + int64(worker)*7919))
		nextUser := func() int64 {
			return int64(rng.Intn(cfg.UserCount)) + 1
		}
		if cfg.ZipfS > 1 {
			userIDs := rand.NewZipf(rng, cfg.ZipfS, cfg.ZipfV, uint64(cfg.UserCount-1))
			nextUser = func() int64 {
				return int64(userIDs.Uint64()) + 1
			}
		}
		nextTweet := func(userID int64) int64 {
			offset := int64(rng.Intn(cfg.TweetsPerUser) + 1)
			return (userID-1)*int64(cfg.TweetsPerUser) + offset
		}
		sessionID := fmt.Sprintf("twitter-worker-%02d", worker)
		workload.Workers[worker] = WorkerWorkload{
			SessionID: sessionID,
			Warmup:    generatePhase(cfg.Kind, cfg.WarmupPerWorker, rng, nextUser, nextTweet),
			Measure:   generatePhase(cfg.Kind, cfg.MeasurePerWorker, rng, nextUser, nextTweet),
		}
	}
	return workload
}

func normalizeConfig(cfg Config) Config {
	defaults := DefaultConfig()
	if cfg.Kind == "" {
		cfg.Kind = defaults.Kind
	}
	if cfg.Seed == 0 {
		cfg.Seed = defaults.Seed
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaults.Workers
	}
	if cfg.WarmupPerWorker <= 0 {
		cfg.WarmupPerWorker = defaults.WarmupPerWorker
	}
	if cfg.MeasurePerWorker <= 0 {
		cfg.MeasurePerWorker = defaults.MeasurePerWorker
	}
	if cfg.Kind == WorkloadMix {
		cfg.WarmupPerWorker = roundWeightBlock(cfg.WarmupPerWorker)
		cfg.MeasurePerWorker = roundWeightBlock(cfg.MeasurePerWorker)
	}
	if cfg.UserCount < 2 {
		cfg.UserCount = defaults.UserCount
	}
	if cfg.TweetsPerUser <= 0 {
		cfg.TweetsPerUser = defaults.TweetsPerUser
	}
	if cfg.ZipfS > 0 && cfg.ZipfS <= 1 {
		cfg.ZipfS = 0
	}
	if cfg.ZipfS > 1 && cfg.ZipfV < 1 {
		cfg.ZipfV = defaults.ZipfV
	}
	return cfg
}

func roundWeightBlock(count int) int {
	rounded := ((count + 50) / 100) * 100
	if rounded < 100 {
		return 100
	}
	return rounded
}

func generatePhase(kind WorkloadKind, count int, rng *rand.Rand, nextUser func() int64, nextTweet func(int64) int64) []Transaction {
	if kind == WorkloadSessionFlow {
		transactions := make([]Transaction, count)
		for i := range transactions {
			userID := nextUser()
			transactions[i] = Transaction{
				Route:  "GET /twitter/users/:id/activity",
				UserID: userID,
				Steps: []Step{
					{Operation: OpGetUserTweets, UserID: userID},
					{Operation: OpGetFollowerIDs, UserID: userID},
					{Operation: OpGetFollowingIDs, UserID: userID},
				},
			}
		}
		return transactions
	}

	operations := make([]Operation, 0, count)
	for len(operations) < count {
		operations = append(operations,
			OpGetTweet,
			OpGetTweetsFromFollowing,
		)
		for i := 0; i < 7; i++ {
			operations = append(operations, OpGetFollowers)
		}
		for i := 0; i < 90; i++ {
			operations = append(operations, OpGetUserTweets)
		}
		operations = append(operations, OpInsertTweet)
	}
	rng.Shuffle(len(operations), func(i, j int) {
		operations[i], operations[j] = operations[j], operations[i]
	})

	transactions := make([]Transaction, len(operations))
	for i, operation := range operations {
		userID := nextUser()
		step := Step{
			Operation: operation,
			UserID:    userID,
			TweetID:   nextTweet(userID),
			Text:      fmt.Sprintf("benchbase trial tweet %d", i),
		}
		transactions[i] = Transaction{
			Route:  "BENCHBASE Twitter/" + string(operation),
			UserID: userID,
			Steps:  []Step{step},
		}
	}
	return transactions
}
