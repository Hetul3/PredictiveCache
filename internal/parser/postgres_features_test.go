//go:build cgo

package parser

import "testing"

func TestPostgresParserExtractsExplainableStructuralFeatures(t *testing.T) {
	parser := NewPostgresParser()
	meta, err := parser.Normalize(`
		SELECT u.id, o.total
		FROM users u
		JOIN orders o ON o.user_id = u.id
		WHERE u.tenant_id = $1 AND o.status = $2
		ORDER BY o.created_at DESC
		LIMIT 10
	`, []any{7, "paid"})
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}

	for _, feature := range []string{
		"op:select",
		"main_table:users",
		"table:orders",
		"select_col:u.id",
		"select_col:o.total",
		"predicate_col:u.tenant_id",
		"predicate_col:o.status",
		"join:o.user_id=u.id",
		"has_join:true",
		"has_where:true",
		"has_order_by:true",
		"has_limit:true",
	} {
		if meta.StructuralFeatures[feature] <= 0 {
			t.Fatalf("missing structural feature %q in %v", feature, meta.StructuralFeatures)
		}
	}
	if !meta.StructuralFeaturesKnown {
		t.Fatal("cgo parser should mark structural features as known")
	}
}
