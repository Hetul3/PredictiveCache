package predictivecache

import (
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
	"github.com/Hetul3/PredictiveCache/internal/parser"
)

// Dialect identifies the SQL dialect parsed by a Client.
type Dialect string

const (
	// DialectPostgres selects PostgreSQL parsing and normalization.
	DialectPostgres Dialect = "postgres"
)

// Option configures a Client.
type Option func(*options)

type options struct {
	dialect                      Dialect
	eventChannelSize             int
	parser                       normalizer
	cacheTTL                     time.Duration
	maxCacheBytes                int64
	maxEntryBytes                int64
	maxCacheRows                 int
	maxContextOrder              int
	predictorAlpha               float64
	maxPredictions               int
	maxSessions                  int
	bindingMinTrials             int
	bindingConfidence            float64
	maxBindingRules              int
	prefetchEnabled              bool
	minPrefetchEvents            int
	predictionConfidence         float64
	prefetchQueueSize            int
	prefetchConcurrency          int
	prefetchTimeout              time.Duration
	prefetchMaxQPS               int
	structuralEnabled            bool
	structuralMinSimilarity      float64
	structuralPenalty            float64
	structuralPrefetchConfidence float64
	maxStructuralNeighbors       int
	maxStructuralTemplates       int
	maxStructuralFeatures        int
	logDir                       string
	persistenceInterval          time.Duration
	persistenceBatchSize         int
	persistRawSQL                bool
}

type normalizer interface {
	Normalize(query string, args []any) (core.Template, error)
}

func defaultOptions(dialect Dialect) options {
	if dialect == "" {
		dialect = DialectPostgres
	}
	return options{
		dialect:                      dialect,
		eventChannelSize:             8192,
		parser:                       parser.NewPostgresParser(),
		cacheTTL:                     5 * time.Second,
		maxCacheBytes:                64 * 1024 * 1024,
		maxEntryBytes:                1024 * 1024,
		maxCacheRows:                 1000,
		maxContextOrder:              3,
		predictorAlpha:               5,
		maxPredictions:               3,
		maxSessions:                  10000,
		bindingMinTrials:             5,
		bindingConfidence:            0.85,
		maxBindingRules:              10000,
		prefetchEnabled:              false,
		minPrefetchEvents:            500,
		predictionConfidence:         0.70,
		prefetchQueueSize:            128,
		prefetchConcurrency:          2,
		prefetchTimeout:              500 * time.Millisecond,
		prefetchMaxQPS:               20,
		structuralEnabled:            true,
		structuralMinSimilarity:      0.55,
		structuralPenalty:            0.40,
		structuralPrefetchConfidence: 0.20,
		maxStructuralNeighbors:       3,
		maxStructuralTemplates:       10000,
		maxStructuralFeatures:        128,
		persistenceInterval:          time.Second,
		persistenceBatchSize:         100,
	}
}

// WithEventChannelSize sets the bounded asynchronous learning-event queue.
func WithEventChannelSize(size int) Option {
	return func(opts *options) {
		if size > 0 {
			opts.eventChannelSize = size
		}
	}
}

// WithCacheTTL sets how long exact and prefetched result entries remain valid.
func WithCacheTTL(ttl time.Duration) Option {
	return func(opts *options) {
		if ttl > 0 {
			opts.cacheTTL = ttl
		}
	}
}

// WithMaxCacheBytes sets the approximate total in-memory result-cache budget.
func WithMaxCacheBytes(bytes int64) Option {
	return func(opts *options) {
		if bytes > 0 {
			opts.maxCacheBytes = bytes
		}
	}
}

// WithMaxCacheEntryBytes sets the largest result that may enter the cache.
func WithMaxCacheEntryBytes(bytes int64) Option {
	return func(opts *options) {
		if bytes > 0 {
			opts.maxEntryBytes = bytes
		}
	}
}

// WithMaxCacheRows sets the largest row count that may enter the cache.
func WithMaxCacheRows(rows int) Option {
	return func(opts *options) {
		if rows > 0 {
			opts.maxCacheRows = rows
		}
	}
}

// WithMaxContextOrder sets the predictor history depth from one through three.
func WithMaxContextOrder(order int) Option {
	return func(opts *options) {
		if order > 0 && order <= 3 {
			opts.maxContextOrder = order
		}
	}
}

// WithPredictionAlpha sets the backoff smoothing strength.
func WithPredictionAlpha(alpha float64) Option {
	return func(opts *options) {
		if alpha > 0 {
			opts.predictorAlpha = alpha
		}
	}
}

// WithMaxPredictionCandidates limits candidates evaluated after each event.
func WithMaxPredictionCandidates(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxPredictions = limit
		}
	}
}

// WithMaxSessions limits retained in-memory request histories.
func WithMaxSessions(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxSessions = limit
		}
	}
}

// WithBindingMinTrials sets the observations required before a learned
// argument-binding rule may execute a prefetch.
func WithBindingMinTrials(trials int) Option {
	return func(opts *options) {
		if trials > 0 {
			opts.bindingMinTrials = trials
		}
	}
}

// WithBindingConfidenceThreshold sets the minimum executable binding-plan
// confidence in the range (0, 1].
func WithBindingConfidenceThreshold(threshold float64) Option {
	return func(opts *options) {
		if threshold > 0 && threshold <= 1 {
			opts.bindingConfidence = threshold
		}
	}
}

// WithMaxBindingRules limits learned argument-binding rules.
func WithMaxBindingRules(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxBindingRules = limit
		}
	}
}

// WithPrefetchEnabled enables or disables predictive background queries.
// Prefetch is disabled by default.
func WithPrefetchEnabled(enabled bool) Option {
	return func(opts *options) {
		opts.prefetchEnabled = enabled
	}
}

// WithMinEventsBeforePrefetch sets the warm-up event count.
func WithMinEventsBeforePrefetch(events int) Option {
	return func(opts *options) {
		if events >= 0 {
			opts.minPrefetchEvents = events
		}
	}
}

// WithPredictionConfidenceThreshold sets the minimum transition confidence
// required for ordinary predictive prefetch.
func WithPredictionConfidenceThreshold(threshold float64) Option {
	return func(opts *options) {
		if threshold > 0 && threshold <= 1 {
			opts.predictionConfidence = threshold
		}
	}
}

// WithPrefetchQueueSize sets the bounded background job queue size.
func WithPrefetchQueueSize(size int) Option {
	return func(opts *options) {
		if size > 0 {
			opts.prefetchQueueSize = size
		}
	}
}

// WithPrefetchConcurrency sets the number of background query workers.
func WithPrefetchConcurrency(concurrency int) Option {
	return func(opts *options) {
		if concurrency > 0 {
			opts.prefetchConcurrency = concurrency
		}
	}
}

// WithPrefetchTimeout sets the deadline applied to each background query.
func WithPrefetchTimeout(timeout time.Duration) Option {
	return func(opts *options) {
		if timeout > 0 {
			opts.prefetchTimeout = timeout
		}
	}
}

// WithPrefetchMaxQPS limits total background query starts per second.
func WithPrefetchMaxQPS(qps int) Option {
	return func(opts *options) {
		if qps > 0 {
			opts.prefetchMaxQPS = qps
		}
	}
}

// WithStructuralFallbackEnabled controls bounded structural cold-start
// prediction. It is unavailable in no-cgo builds.
func WithStructuralFallbackEnabled(enabled bool) Option {
	return func(opts *options) {
		opts.structuralEnabled = enabled
	}
}

// WithStructuralMinSimilarity sets the minimum weighted Jaccard similarity
// for a structural neighbor.
func WithStructuralMinSimilarity(similarity float64) Option {
	return func(opts *options) {
		if similarity > 0 && similarity <= 1 {
			opts.structuralMinSimilarity = similarity
		}
	}
}

// WithStructuralColdStartPenalty downweights borrowed transition confidence.
func WithStructuralColdStartPenalty(penalty float64) Option {
	return func(opts *options) {
		if penalty > 0 && penalty <= 1 {
			opts.structuralPenalty = penalty
		}
	}
}

// WithStructuralPrefetchConfidence sets the minimum confidence for a
// structurally borrowed prefetch candidate.
func WithStructuralPrefetchConfidence(threshold float64) Option {
	return func(opts *options) {
		if threshold > 0 && threshold <= 1 {
			opts.structuralPrefetchConfidence = threshold
		}
	}
}

// WithMaxStructuralNeighbors limits neighbors considered per cold template.
func WithMaxStructuralNeighbors(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxStructuralNeighbors = limit
		}
	}
}

// WithMaxStructuralTemplates limits templates retained by the structural index.
func WithMaxStructuralTemplates(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxStructuralTemplates = limit
		}
	}
}

// WithMaxStructuralFeaturesPerTemplate limits indexed features per template.
func WithMaxStructuralFeaturesPerTemplate(limit int) Option {
	return func(opts *options) {
		if limit > 0 {
			opts.maxStructuralFeatures = limit
		}
	}
}

// WithLogDir enables local metadata persistence in the provided directory.
func WithLogDir(dir string) Option {
	return func(opts *options) {
		opts.logDir = dir
	}
}

// WithPersistenceInterval sets the maximum interval between dirty-state
// checkpoints when persistence is enabled.
func WithPersistenceInterval(interval time.Duration) Option {
	return func(opts *options) {
		if interval > 0 {
			opts.persistenceInterval = interval
		}
	}
}

// WithPersistenceBatchSize sets how many state changes trigger an early
// checkpoint when persistence is enabled.
func WithPersistenceBatchSize(size int) Option {
	return func(opts *options) {
		if size > 0 {
			opts.persistenceBatchSize = size
		}
	}
}

// WithPersistRawSQL permits persistence of original executable SQL text.
// It is disabled by default because SQL literals may contain application data.
func WithPersistRawSQL(enabled bool) Option {
	return func(opts *options) {
		opts.persistRawSQL = enabled
	}
}
