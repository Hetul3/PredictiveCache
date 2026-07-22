//go:build !cgo

package parser

import (
	"hash/fnv"
	"regexp"
	"strings"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

var (
	fallbackSpaceRE       = regexp.MustCompile(`\s+`)
	fallbackPlaceholderRE = regexp.MustCompile(`\$\d+`)
	fallbackNumberRE      = regexp.MustCompile(`\b\d+(?:\.\d+)?\b`)
	fallbackStringRE      = regexp.MustCompile(`'([^']|'')*'`)
)

func normalizePostgres(query string, args []any) (core.Template, error) {
	executable := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	canonical := fallbackCanonicalize(query)
	if canonical == "" || strings.Contains(canonical, ";") {
		return core.Template{}, ErrUnsupportedSQL
	}

	var operation core.Operation
	switch {
	case strings.HasPrefix(canonical, "select "), strings.HasPrefix(canonical, "with "):
		operation = core.OpSelect
	case strings.HasPrefix(canonical, "insert "),
		strings.HasPrefix(canonical, "update "),
		strings.HasPrefix(canonical, "delete "),
		strings.HasPrefix(canonical, "merge "):
		operation = core.OpWrite
	default:
		return core.Template{}, ErrUnsupportedSQL
	}

	hash := fnv.New64a()
	_, _ = hash.Write([]byte(canonical))
	return templateMetadata(canonical, executable, canonical, hash.Sum64(), operation, args), nil
}

func fallbackCanonicalize(query string) string {
	query = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if query == "" {
		return ""
	}
	query = strings.ToLower(query)
	query = fallbackStringRE.ReplaceAllString(query, "?")
	query = fallbackPlaceholderRE.ReplaceAllString(query, "?")
	query = fallbackNumberRE.ReplaceAllString(query, "?")
	query = fallbackSpaceRE.ReplaceAllString(query, " ")
	return strings.TrimSpace(query)
}

func TableDependenciesSupported() bool {
	return false
}

func StructuralFeaturesSupported() bool {
	return false
}
