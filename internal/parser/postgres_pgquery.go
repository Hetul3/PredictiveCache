//go:build cgo

package parser

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func normalizePostgres(query string, args []any) (core.Template, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return core.Template{}, ErrUnsupportedSQL
	}

	tree, err := pg_query.Parse(query)
	if err != nil {
		return core.Template{}, err
	}
	if len(tree.Stmts) != 1 {
		return core.Template{}, ErrMultipleStatements
	}

	root := tree.Stmts[0].Stmt
	operation := classifyPostgresNode(root)
	readTables, writeTables := extractPostgresTables(root, operation)
	if len(writeTables) > 0 {
		operation = core.OpWrite
		readTables = nil
	}
	var canonical string
	if operation == core.OpUtility {
		canonical, err = pg_query.NormalizeUtility(query)
	} else {
		canonical, err = pg_query.Normalize(query)
	}
	if err != nil {
		return core.Template{}, err
	}
	fingerprint, err := pg_query.Fingerprint(query)
	if err != nil {
		return core.Template{}, err
	}
	fingerprintHash, err := pg_query.FingerprintToUInt64(query)
	if err != nil {
		return core.Template{}, err
	}
	meta := templateMetadata(canonical, query, fingerprint, fingerprintHash, operation, args)
	meta.ReadTables = readTables
	meta.WriteTables = writeTables
	meta.TableDependenciesKnown = true
	meta.StructuralFeatures = extractPostgresStructuralFeatures(root, operation, readTables, writeTables)
	meta.StructuralFeaturesKnown = true
	return meta, nil
}

func classifyPostgresNode(node *pg_query.Node) core.Operation {
	switch {
	case node.GetSelectStmt() != nil:
		return core.OpSelect
	case node.GetInsertStmt() != nil,
		node.GetUpdateStmt() != nil,
		node.GetDeleteStmt() != nil,
		node.GetMergeStmt() != nil:
		return core.OpWrite
	default:
		return core.OpUtility
	}
}

func TableDependenciesSupported() bool {
	return true
}

func StructuralFeaturesSupported() bool {
	return true
}
