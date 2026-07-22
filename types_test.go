package predictivecache

import (
	"reflect"
	"testing"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestPublicTemplateCopiesAllMetadataWithoutSharingMutableState(t *testing.T) {
	internal := core.Template{
		ID:                      7,
		Name:                    "user_by_id",
		CanonicalSQL:            "select id from users where id = $1",
		ExecutableSQL:           "select id from users where id = $1",
		ExecutableSQLReady:      true,
		Fingerprint:             "fingerprint",
		FingerprintHash:         41,
		Operation:               core.OpSelect,
		Cacheable:               true,
		ArgNames:                []string{"users.id"},
		ReadTables:              []string{"users"},
		WriteTables:             []string{"audit"},
		TableDependenciesKnown:  true,
		StructuralFeatures:      core.FeatureMap{"table:users": 5},
		StructuralFeaturesKnown: true,
		ResultBytes:             64,
		DBLatency:               3 * time.Millisecond,
		ExpectedRows:            1,
		EstimatedCost:           2 * time.Millisecond,
	}

	public := publicTemplate(internal)

	if public.ID != 7 || public.Operation != OpSelect || public.CanonicalSQL != internal.CanonicalSQL {
		t.Fatalf("public template lost identity: %+v", public)
	}
	if !reflect.DeepEqual(public.ArgNames, internal.ArgNames) ||
		!reflect.DeepEqual(public.ReadTables, internal.ReadTables) ||
		!reflect.DeepEqual(public.WriteTables, internal.WriteTables) {
		t.Fatalf("public template lost dependency metadata: %+v", public)
	}
	if public.StructuralFeatures["table:users"] != 5 {
		t.Fatalf("public structural features = %+v", public.StructuralFeatures)
	}

	public.ArgNames[0] = "changed"
	public.ReadTables[0] = "changed"
	public.StructuralFeatures["table:users"] = 0
	if internal.ArgNames[0] != "users.id" ||
		internal.ReadTables[0] != "users" ||
		internal.StructuralFeatures["table:users"] != 5 {
		t.Fatal("public template shares mutable state with internal metadata")
	}
}

func TestPublicPredictionDetailsAreCopied(t *testing.T) {
	internal := []core.Prediction{{
		TemplateID:           8,
		Probability:          0.75,
		Confidence:           0.60,
		ContextOrder:         2,
		Source:               "structural_fallback",
		BorrowedFrom:         3,
		StructuralSimilarity: 0.80,
		StructuralOverlap:    []string{"table:users"},
	}}
	neighbors := []core.StructuralNeighbor{{
		TemplateID: 3,
		Similarity: 0.80,
		Overlap:    []string{"table:users"},
	}}

	predictions := publicPredictions(internal)
	publicNeighbors := publicStructuralNeighbors(neighbors)

	if predictions[0].TemplateID != 8 || predictions[0].BorrowedFrom != 3 ||
		predictions[0].StructuralOverlap[0] != "table:users" {
		t.Fatalf("public prediction = %+v", predictions[0])
	}
	if publicNeighbors[0].TemplateID != 3 || publicNeighbors[0].Similarity != 0.80 {
		t.Fatalf("public neighbor = %+v", publicNeighbors[0])
	}

	predictions[0].StructuralOverlap[0] = "changed"
	publicNeighbors[0].Overlap[0] = "changed"
	if internal[0].StructuralOverlap[0] != "table:users" ||
		neighbors[0].Overlap[0] != "table:users" {
		t.Fatal("public prediction details share mutable internal slices")
	}
}
