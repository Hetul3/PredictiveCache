package parser

import (
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestPostgresParserNormalizesEquivalentSelectsWithDifferentLiterals(t *testing.T) {
	p := NewPostgresParser()

	first, err := p.Normalize("select id, name from users where id = 42", nil)
	if err != nil {
		t.Fatalf("Normalize first query returned error: %v", err)
	}
	second, err := p.Normalize("SELECT id, name FROM users WHERE id = 7", nil)
	if err != nil {
		t.Fatalf("Normalize second query returned error: %v", err)
	}

	if first.Operation != core.OpSelect {
		t.Fatalf("operation = %v, want OpSelect", first.Operation)
	}
	if !first.Cacheable {
		t.Fatal("simple SELECT should be cacheable")
	}
	if first.FingerprintHash != second.FingerprintHash {
		t.Fatalf("fingerprint hash mismatch: %d != %d", first.FingerprintHash, second.FingerprintHash)
	}
	if first.Fingerprint != second.Fingerprint {
		t.Fatalf("fingerprint mismatch: %q != %q", first.Fingerprint, second.Fingerprint)
	}
}

func TestPostgresParserDistinguishesDifferentSelectStructures(t *testing.T) {
	p := NewPostgresParser()

	userByID, err := p.Normalize("select id, name from users where id = $1", []any{42})
	if err != nil {
		t.Fatalf("Normalize user query returned error: %v", err)
	}
	ordersByUser, err := p.Normalize("select id, total from orders where user_id = $1", []any{42})
	if err != nil {
		t.Fatalf("Normalize orders query returned error: %v", err)
	}

	if userByID.FingerprintHash == ordersByUser.FingerprintHash {
		t.Fatalf("different query structures produced same hash %d", userByID.FingerprintHash)
	}
	if userByID.CanonicalSQL == ordersByUser.CanonicalSQL {
		t.Fatalf("different query structures produced same canonical SQL %q", userByID.CanonicalSQL)
	}
}

func TestPostgresParserPreservesExecutableSQLWithLiteralLimit(t *testing.T) {
	p := NewPostgresParser()
	query := "select id from tweets where uid = $1 order by id desc limit 10"

	meta, err := p.Normalize(query, []any{42})
	if err != nil {
		t.Fatalf("Normalize returned error: %v", err)
	}
	if meta.ExecutableSQL != query {
		t.Fatalf("ExecutableSQL = %q, want %q", meta.ExecutableSQL, query)
	}
	if meta.CanonicalSQL == meta.ExecutableSQL {
		t.Fatal("canonical SQL should still normalize the fixed LIMIT literal")
	}
}

func TestPostgresParserClassifiesWritesAsUncacheable(t *testing.T) {
	p := NewPostgresParser()

	meta, err := p.Normalize("update users set name = $1 where id = $2", []any{"Ada", 42})
	if err != nil {
		t.Fatalf("Normalize write returned error: %v", err)
	}

	if meta.Operation != core.OpWrite {
		t.Fatalf("operation = %v, want OpWrite", meta.Operation)
	}
	if meta.Cacheable {
		t.Fatal("write query must not be cacheable")
	}
}

func TestPostgresParserReturnsErrorForUnsupportedSQL(t *testing.T) {
	p := NewPostgresParser()

	if _, err := p.Normalize("nonsense invalid syntax", nil); err == nil {
		t.Fatal("invalid SQL should return a parser error")
	}
}

func TestPostgresParserRejectsMultipleStatements(t *testing.T) {
	p := NewPostgresParser()

	if _, err := p.Normalize("select 1; select 2", nil); err == nil {
		t.Fatal("multiple statements should be rejected")
	}
}
