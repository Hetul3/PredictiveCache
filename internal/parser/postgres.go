package parser

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

var (
	ErrUnsupportedSQL     = errors.New("unsupported sql")
	ErrMultipleStatements = errors.New("multiple SQL statements are not supported")

	placeholderArgRE  = regexp.MustCompile(`(?i)([a-z_][a-z0-9_\.]*|"[^"]+")\s*=\s*\$(\d+)`)
	questionMarkArgRE = regexp.MustCompile(`(?i)([a-z_][a-z0-9_\.]*|"[^"]+")\s*=\s*\?`)
)

type PostgresParser struct{}

func NewPostgresParser() *PostgresParser {
	return &PostgresParser{}
}

func (p *PostgresParser) Normalize(query string, args []any) (core.Template, error) {
	return normalizePostgres(query, args)
}

func templateMetadata(canonical string, executable string, fingerprint string, fingerprintHash uint64, operation core.Operation, args []any) core.Template {
	return core.Template{
		Name:               canonical,
		CanonicalSQL:       canonical,
		ExecutableSQL:      executable,
		ExecutableSQLReady: true,
		Fingerprint:        fingerprint,
		FingerprintHash:    fingerprintHash,
		Operation:          operation,
		Cacheable:          operation == core.OpSelect && !containsNondeterministicFunction(canonical),
		ArgNames:           extractArgNames(canonical, len(args)),
	}
}

func containsNondeterministicFunction(query string) bool {
	lower := strings.ToLower(query)
	for _, fn := range []string{
		"now(",
		"clock_timestamp(",
		"statement_timestamp(",
		"transaction_timestamp(",
		"random(",
		"gen_random_uuid(",
		"uuid_generate_",
		"current_timestamp",
		"current_time",
	} {
		if strings.Contains(lower, fn) {
			return true
		}
	}
	return false
}

func extractArgNames(canonical string, fallbackCount int) []string {
	matches := placeholderArgRE.FindAllStringSubmatch(canonical, -1)
	maxPosition := fallbackCount
	for _, match := range matches {
		position, err := strconv.Atoi(match[2])
		if err == nil && position > maxPosition {
			maxPosition = position
		}
	}
	if maxPosition == 0 {
		return nil
	}

	names := make([]string, maxPosition)
	for i := range names {
		names[i] = "arg"
	}
	for _, match := range matches {
		position, err := strconv.Atoi(match[2])
		if err != nil || position <= 0 || position > len(names) {
			continue
		}
		column := strings.Trim(match[1], `"`)
		if dot := strings.LastIndex(column, "."); dot >= 0 {
			column = column[dot+1:]
		}
		names[position-1] = column
	}
	if len(matches) == 0 {
		questionMatches := questionMarkArgRE.FindAllStringSubmatch(canonical, -1)
		for i, match := range questionMatches {
			if i >= len(names) {
				break
			}
			column := strings.Trim(match[1], `"`)
			if dot := strings.LastIndex(column, "."); dot >= 0 {
				column = column[dot+1:]
			}
			names[i] = column
		}
	}
	return names
}
