package registry

import (
	"reflect"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestRegistryReusesIDForSameFingerprint(t *testing.T) {
	r := New()

	first := core.Template{
		CanonicalSQL:    "SELECT id FROM users WHERE id = ?",
		FingerprintHash: 123,
		Operation:       core.OpSelect,
		Cacheable:       true,
	}
	second := first

	firstID, created, err := r.GetOrCreate(first)
	if err != nil {
		t.Fatalf("GetOrCreate first returned error: %v", err)
	}
	if !created {
		t.Fatal("first template should be created")
	}
	secondID, created, err := r.GetOrCreate(second)
	if err != nil {
		t.Fatalf("GetOrCreate second returned error: %v", err)
	}
	if created {
		t.Fatal("second equivalent template should reuse existing ID")
	}
	if firstID != secondID {
		t.Fatalf("reused ID mismatch: %d != %d", firstID, secondID)
	}
	if r.Count() != 1 {
		t.Fatalf("registry count = %d, want 1", r.Count())
	}
}

func TestRegistrySnapshotRestorePreservesStableIDsAndFeatures(t *testing.T) {
	source := New()
	template := core.Template{
		CanonicalSQL: "SELECT id FROM users WHERE id = $1", FingerprintHash: 123,
		ArgNames: []string{"id"}, ReadTables: []string{"users"},
		StructuralFeatures: core.FeatureMap{"op:select": 4}, StructuralFeaturesKnown: true,
	}
	id, _, err := source.GetOrCreate(template)
	if err != nil {
		t.Fatalf("GetOrCreate returned error: %v", err)
	}
	restored := New()
	if err := restored.Restore(source.Snapshot()); err != nil {
		t.Fatalf("Restore returned error: %v", err)
	}
	gotID, created, err := restored.GetOrCreate(template)
	if err != nil {
		t.Fatalf("restored GetOrCreate returned error: %v", err)
	}
	if created || gotID != id {
		t.Fatalf("restored ID = %d created=%v, want %d reused", gotID, created, id)
	}
	got, ok := restored.Get(id)
	if !ok || !reflect.DeepEqual(got.StructuralFeatures, template.StructuralFeatures) {
		t.Fatalf("restored template = %+v", got)
	}
}

func TestRegistryAllocatesMonotonicIDsForDifferentFingerprints(t *testing.T) {
	r := New()

	firstID, _, err := r.GetOrCreate(core.Template{CanonicalSQL: "SELECT id FROM users WHERE id = ?", FingerprintHash: 10})
	if err != nil {
		t.Fatalf("GetOrCreate first returned error: %v", err)
	}
	secondID, _, err := r.GetOrCreate(core.Template{CanonicalSQL: "SELECT id FROM orders WHERE user_id = ?", FingerprintHash: 20})
	if err != nil {
		t.Fatalf("GetOrCreate second returned error: %v", err)
	}

	if firstID == 0 || secondID == 0 {
		t.Fatalf("template IDs must be non-zero: %d, %d", firstID, secondID)
	}
	if secondID <= firstID {
		t.Fatalf("IDs should increase monotonically: first=%d second=%d", firstID, secondID)
	}
}
