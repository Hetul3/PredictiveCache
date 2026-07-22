//go:build !cgo

package predictivecache

import "testing"

func TestStructuralFallbackDisablesItselfWithoutParserFeatures(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithStructuralFallbackEnabled(true))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	if client.structuralEnabled {
		t.Fatal("structural fallback must remain disabled when parser features are unavailable")
	}
}
