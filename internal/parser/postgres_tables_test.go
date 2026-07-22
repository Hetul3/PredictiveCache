//go:build cgo

package parser

import (
	"reflect"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestPostgresParserExtractsReadTablesAcrossJoinsAndSubqueries(t *testing.T) {
	parser := NewPostgresParser()
	meta, err := parser.Normalize(`
		SELECT u.id
		FROM public.users u
		JOIN orders o ON o.user_id = u.id
		WHERE EXISTS (
			SELECT 1 FROM audit.events e WHERE e.user_id = u.id
		)
	`, nil)
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}

	want := []string{"audit.events", "orders", "public.users"}
	if !reflect.DeepEqual(meta.ReadTables, want) {
		t.Fatalf("ReadTables = %v, want %v", meta.ReadTables, want)
	}
	if !meta.TableDependenciesKnown {
		t.Fatal("cgo Postgres parser should mark table dependencies as known")
	}
}

func TestPostgresParserTracksPhysicalTablesButNotCTEAliases(t *testing.T) {
	parser := NewPostgresParser()
	meta, err := parser.Normalize(`
		WITH recent AS (
			SELECT id, user_id FROM orders WHERE created_at > $1
		),
		enriched AS (
			SELECT r.id FROM recent r JOIN users u ON u.id = r.user_id
		)
		SELECT * FROM enriched
	`, []any{"2026-01-01"})
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}

	want := []string{"orders", "users"}
	if !reflect.DeepEqual(meta.ReadTables, want) {
		t.Fatalf("ReadTables = %v, want %v", meta.ReadTables, want)
	}
}

func TestPostgresParserExtractsOnlyModifiedWriteTarget(t *testing.T) {
	parser := NewPostgresParser()
	tests := []struct {
		name  string
		query string
		want  []string
	}{
		{
			name:  "insert",
			query: `INSERT INTO public.users (id) SELECT id FROM staging_users`,
			want:  []string{"public.users"},
		},
		{
			name:  "update from",
			query: `UPDATE public.orders o SET status = s.status FROM staging_orders s WHERE o.id = s.id`,
			want:  []string{"public.orders"},
		},
		{
			name:  "delete using",
			query: `DELETE FROM sessions s USING users u WHERE s.user_id = u.id`,
			want:  []string{"sessions"},
		},
		{
			name:  "merge",
			query: `MERGE INTO inventory i USING incoming_inventory n ON i.sku = n.sku WHEN MATCHED THEN UPDATE SET quantity = n.quantity`,
			want:  []string{"inventory"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta, err := parser.Normalize(tt.query, nil)
			if err != nil {
				t.Fatalf("Normalize returned error: %v", err)
			}
			if !reflect.DeepEqual(meta.WriteTables, tt.want) {
				t.Fatalf("WriteTables = %v, want %v", meta.WriteTables, tt.want)
			}
		})
	}
}

func TestPostgresParserClassifiesDataModifyingCTEAndExtractsWriteTable(t *testing.T) {
	parser := NewPostgresParser()
	meta, err := parser.Normalize(`
		WITH changed AS (
			UPDATE users SET name = $1 WHERE id = $2 RETURNING id
		)
		SELECT id FROM changed
	`, []any{"Ada", 42})
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}
	if meta.Operation != core.OpWrite {
		t.Fatalf("Operation = %v, want OpWrite", meta.Operation)
	}
	if !reflect.DeepEqual(meta.WriteTables, []string{"users"}) {
		t.Fatalf("WriteTables = %v, want [users]", meta.WriteTables)
	}
}
