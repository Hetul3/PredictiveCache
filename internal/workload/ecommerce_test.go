package workload

import (
	"reflect"
	"testing"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func TestGenerateECommerceIsDeterministic(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Requests = 25
	first := GenerateECommerce(cfg)
	second := GenerateECommerce(cfg)

	if !reflect.DeepEqual(first.Events, second.Events) {
		t.Fatal("same seed produced different events")
	}
	if len(first.Events) == 0 {
		t.Fatal("expected generated events")
	}
}

func TestGenerateECommerceHasExpectedTemplates(t *testing.T) {
	w := GenerateECommerce(DefaultConfig())
	for _, id := range []int{
		int(TemplateSelectUser),
		int(TemplateSelectOrdersByUser),
		int(TemplateSelectOrder),
		int(TemplateSelectProduct),
	} {
		if _, ok := w.Templates[core.TemplateID(id)]; ok {
			continue
		}
		t.Fatalf("missing template %d", id)
	}
}

func TestGenerateStructuralColdStartIsDeterministicAndContainsHoldouts(t *testing.T) {
	first := GenerateStructuralColdStart(12)
	second := GenerateStructuralColdStart(12)
	if !reflect.DeepEqual(first, second) {
		t.Fatal("structural cold-start workload is not deterministic")
	}
	if len(first.Templates) != 16 {
		t.Fatalf("templates = %d, want four trained plus twelve cold templates", len(first.Templates))
	}
	for id, tmpl := range first.Templates {
		if !tmpl.StructuralFeaturesKnown || len(tmpl.StructuralFeatures) == 0 {
			t.Fatalf("template %d is missing structural features", id)
		}
	}
}
