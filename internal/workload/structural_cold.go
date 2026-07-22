package workload

import (
	"fmt"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

// GenerateStructuralColdStart creates a deterministic holdout workload where
// unseen sources resemble a trained source and global counts favor a distractor.
func GenerateStructuralColdStart(coldTemplates int) Workload {
	if coldTemplates <= 0 {
		coldTemplates = 24
	}
	const (
		knownSource     core.TemplateID = 1
		target          core.TemplateID = 2
		distractor      core.TemplateID = 3
		distractorNext  core.TemplateID = 4
		firstColdSource core.TemplateID = 100
	)
	templates := map[core.TemplateID]core.Template{
		knownSource: structuralTemplate(knownSource, "known_source", core.FeatureMap{
			"op:select": 4, "main_table:users": 5, "predicate_col:users.id": 4, "has_where:true": 1,
		}),
		target: structuralTemplate(target, "target", core.FeatureMap{
			"op:select": 4, "main_table:orders": 5, "predicate_col:orders.user_id": 4, "has_where:true": 1,
		}),
		distractor: structuralTemplate(distractor, "distractor", core.FeatureMap{
			"op:select": 4, "main_table:products": 5, "predicate_col:products.id": 4, "has_where:true": 1,
		}),
		distractorNext: structuralTemplate(distractorNext, "distractor_next", core.FeatureMap{
			"op:select": 4, "main_table:inventory": 5, "predicate_col:inventory.product_id": 4, "has_where:true": 1,
		}),
	}
	var events []core.QueryEvent
	var eventID uint64
	appendFlow := func(session string, from, to core.TemplateID, value int) {
		for _, templateID := range []core.TemplateID{from, to} {
			eventID++
			tmpl := templates[templateID]
			events = append(events, core.QueryEvent{
				EventID: eventID, RequestID: fmt.Sprintf("request-%d", eventID),
				SessionID: session, Route: "GET /cold/:id", TemplateID: templateID,
				Operation: core.OpSelect, Cacheable: true,
				Args:        []core.ArgValue{{Position: 0, Name: "user_id", Value: fmt.Sprint(value)}},
				ResultBytes: tmpl.ResultBytes, DBLatency: tmpl.DBLatency,
			})
		}
	}
	for i := 0; i < 20; i++ {
		appendFlow(fmt.Sprintf("known-%d", i), knownSource, target, i+1)
	}
	for i := 0; i < 80; i++ {
		appendFlow(fmt.Sprintf("distractor-%d", i), distractor, distractorNext, i+1000)
	}
	for i := 0; i < coldTemplates; i++ {
		id := firstColdSource + core.TemplateID(i)
		templates[id] = structuralTemplate(id, fmt.Sprintf("cold_%d", i), core.FeatureMap{
			"op:select": 4, "main_table:users": 5, "predicate_col:users.id": 4,
			"has_where:true": 1, fmt.Sprintf("cold_variant:%d", i): 0.1,
		})
		appendFlow(fmt.Sprintf("cold-%d", i), id, target, i+10000)
	}
	return Workload{Templates: templates, Events: events}
}

func structuralTemplate(id core.TemplateID, name string, features core.FeatureMap) core.Template {
	return core.Template{
		ID: id, Name: name, Operation: core.OpSelect, Cacheable: true,
		ArgNames: []string{"user_id"}, StructuralFeatures: features, StructuralFeaturesKnown: true,
		ResultBytes: 512, DBLatency: 10 * time.Millisecond,
	}
}
