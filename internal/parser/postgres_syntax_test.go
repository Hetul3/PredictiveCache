//go:build cgo

package parser

import (
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestPostgresParserCoversRepresentativePostgresGrammar(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		operation core.Operation
		cacheable bool
	}{
		{
			name: "recursive cte",
			query: `WITH RECURSIVE tree AS (
				SELECT id, parent_id FROM nodes WHERE id = $1
				UNION ALL
				SELECT n.id, n.parent_id FROM nodes n JOIN tree t ON n.parent_id = t.id
			) SELECT * FROM tree ORDER BY id`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "lateral join and array aggregation",
			query: `SELECT u.id, recent.items
				FROM users u
				LEFT JOIN LATERAL (
					SELECT array_agg(o.id ORDER BY o.created_at DESC) AS items
					FROM orders o WHERE o.user_id = u.id LIMIT 5
				) recent ON true
				WHERE u.tenant_id = $1`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "window filter and distinct on",
			query: `SELECT DISTINCT ON (account_id)
				account_id,
				first_value(total) OVER (PARTITION BY account_id ORDER BY created_at DESC) AS latest_total,
				count(*) FILTER (WHERE status = 'paid') OVER (PARTITION BY account_id) AS paid_count
				FROM invoices
				ORDER BY account_id, created_at DESC`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "json arrays casts and operators",
			query: `SELECT payload ->> 'name', tags @> ARRAY[$1]::text[]
				FROM documents
				WHERE payload @> $2::jsonb AND id = ANY($3::bigint[])`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "set operation",
			query: `(SELECT id FROM active_users WHERE tenant_id = $1)
				UNION
				(SELECT id FROM archived_users WHERE tenant_id = $1)
				EXCEPT
				(SELECT user_id FROM blocked_users)`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "locking clause",
			query: `SELECT id FROM jobs
				WHERE status = 'ready'
				ORDER BY priority DESC
				FOR UPDATE SKIP LOCKED
				LIMIT $1`,
			operation: core.OpSelect, cacheable: true,
		},
		{
			name: "insert on conflict returning",
			query: `INSERT INTO counters (tenant_id, key, value)
				VALUES ($1, $2, 1)
				ON CONFLICT (tenant_id, key)
				DO UPDATE SET value = counters.value + 1
				RETURNING value`,
			operation: core.OpWrite,
		},
		{
			name: "update from returning",
			query: `UPDATE orders o
				SET status = s.status
				FROM staging_orders s
				WHERE o.id = s.id AND o.tenant_id = $1
				RETURNING o.id, o.status`,
			operation: core.OpWrite,
		},
		{
			name: "delete using returning",
			query: `DELETE FROM sessions s
				USING users u
				WHERE s.user_id = u.id AND u.disabled = true
				RETURNING s.id`,
			operation: core.OpWrite,
		},
		{
			name: "merge",
			query: `MERGE INTO inventory i
				USING incoming_inventory n ON i.sku = n.sku
				WHEN MATCHED THEN UPDATE SET quantity = n.quantity
				WHEN NOT MATCHED THEN INSERT (sku, quantity) VALUES (n.sku, n.quantity)`,
			operation: core.OpWrite,
		},
		{
			name: "explain utility",
			query: `EXPLAIN (ANALYZE false, FORMAT JSON)
				SELECT * FROM users WHERE id = $1`,
			operation: core.OpUtility,
		},
		{
			name: "create index utility",
			query: `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_tenant_created
				ON orders (tenant_id, created_at DESC)
				WHERE status = 'open'`,
			operation: core.OpUtility,
		},
		{
			name:      "copy utility",
			query:     `COPY orders (id, tenant_id, total) FROM STDIN WITH (FORMAT csv, HEADER true)`,
			operation: core.OpUtility,
		},
	}

	parser := NewPostgresParser()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta, err := parser.Normalize(tt.query, nil)
			if err != nil {
				t.Fatalf("Normalize returned error: %v", err)
			}
			if meta.Operation != tt.operation {
				t.Fatalf("operation = %v, want %v", meta.Operation, tt.operation)
			}
			if meta.Cacheable != tt.cacheable {
				t.Fatalf("cacheable = %v, want %v", meta.Cacheable, tt.cacheable)
			}
			if meta.CanonicalSQL == "" {
				t.Fatal("canonical SQL is empty")
			}
			if meta.Fingerprint == "" || meta.FingerprintHash == 0 {
				t.Fatalf("missing fingerprint: %q / %d", meta.Fingerprint, meta.FingerprintHash)
			}
		})
	}
}

func TestPostgresParserPreservesQuotedIdentifierSemantics(t *testing.T) {
	parser := NewPostgresParser()
	meta, err := parser.Normalize(`SELECT "CaseSensitive" FROM "MyTable" WHERE "ID" = 42`, nil)
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}
	if meta.CanonicalSQL == "" {
		t.Fatal("canonical SQL is empty")
	}
	if meta.ArgNames[0] != "ID" {
		t.Fatalf("arg name = %q, want ID", meta.ArgNames[0])
	}
}

func TestPostgresParserAcceptsUtilitySQLButMarksItUncacheable(t *testing.T) {
	parser := NewPostgresParser()

	meta, err := parser.Normalize("explain analyze select * from users", nil)
	if err != nil {
		t.Fatalf("valid utility SQL returned error: %v", err)
	}
	if meta.Operation != core.OpUtility {
		t.Fatalf("operation = %v, want OpUtility", meta.Operation)
	}
	if meta.Cacheable {
		t.Fatal("utility SQL must not be cacheable")
	}
}

func TestPostgresParserDetectsNondeterministicSelects(t *testing.T) {
	parser := NewPostgresParser()
	for _, query := range []string{
		`SELECT now()`,
		`SELECT clock_timestamp()`,
		`SELECT random()`,
		`SELECT gen_random_uuid()`,
		`SELECT CURRENT_TIMESTAMP`,
	} {
		meta, err := parser.Normalize(query, nil)
		if err != nil {
			t.Fatalf("Normalize(%q) returned error: %v", query, err)
		}
		if meta.Cacheable {
			t.Fatalf("nondeterministic query %q must not be cacheable", query)
		}
	}
}
