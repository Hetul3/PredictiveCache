package predictivecache

import (
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

// TemplateID identifies a normalized SQL template within a client.
type TemplateID uint64

// Operation describes the parsed class of a SQL statement.
type Operation uint8

const (
	// OpSelect identifies a read statement.
	OpSelect Operation = iota + 1
	// OpWrite identifies a data-changing statement.
	OpWrite
	// OpUtility identifies a statement that is neither a cacheable read nor a
	// recognized data-changing operation.
	OpUtility
)

// FeatureMap contains weighted, inspectable PostgreSQL structural features.
type FeatureMap map[string]float64

// Template contains normalized SQL metadata used for caching and prediction.
type Template struct {
	ID                      TemplateID
	Name                    string
	CanonicalSQL            string
	ExecutableSQL           string
	ExecutableSQLReady      bool
	Fingerprint             string
	FingerprintHash         uint64
	Operation               Operation
	Cacheable               bool
	ArgNames                []string
	ReadTables              []string
	WriteTables             []string
	TableDependenciesKnown  bool
	StructuralFeatures      FeatureMap
	StructuralFeaturesKnown bool
	ResultBytes             int
	DBLatency               time.Duration
	ExpectedRows            int
	EstimatedCost           time.Duration
}

// Prediction describes a likely next query template and its score.
type Prediction struct {
	TemplateID           TemplateID
	Probability          float64
	Confidence           float64
	ContextOrder         int
	Source               string
	BorrowedFrom         TemplateID
	StructuralSimilarity float64
	StructuralOverlap    []string
}

// StructuralNeighbor explains a structurally similar template considered
// during cold-start prediction.
type StructuralNeighbor struct {
	TemplateID TemplateID
	Similarity float64
	Overlap    []string
}

func publicTemplate(template core.Template) Template {
	features := make(FeatureMap, len(template.StructuralFeatures))
	for key, weight := range template.StructuralFeatures {
		features[key] = weight
	}
	return Template{
		ID:                      TemplateID(template.ID),
		Name:                    template.Name,
		CanonicalSQL:            template.CanonicalSQL,
		ExecutableSQL:           template.ExecutableSQL,
		ExecutableSQLReady:      template.ExecutableSQLReady,
		Fingerprint:             template.Fingerprint,
		FingerprintHash:         template.FingerprintHash,
		Operation:               Operation(template.Operation),
		Cacheable:               template.Cacheable,
		ArgNames:                append([]string(nil), template.ArgNames...),
		ReadTables:              append([]string(nil), template.ReadTables...),
		WriteTables:             append([]string(nil), template.WriteTables...),
		TableDependenciesKnown:  template.TableDependenciesKnown,
		StructuralFeatures:      features,
		StructuralFeaturesKnown: template.StructuralFeaturesKnown,
		ResultBytes:             template.ResultBytes,
		DBLatency:               template.DBLatency,
		ExpectedRows:            template.ExpectedRows,
		EstimatedCost:           template.EstimatedCost,
	}
}

func publicPredictions(predictions []core.Prediction) []Prediction {
	result := make([]Prediction, len(predictions))
	for i, prediction := range predictions {
		result[i] = Prediction{
			TemplateID:           TemplateID(prediction.TemplateID),
			Probability:          prediction.Probability,
			Confidence:           prediction.Confidence,
			ContextOrder:         prediction.ContextOrder,
			Source:               prediction.Source,
			BorrowedFrom:         TemplateID(prediction.BorrowedFrom),
			StructuralSimilarity: prediction.StructuralSimilarity,
			StructuralOverlap:    append([]string(nil), prediction.StructuralOverlap...),
		}
	}
	return result
}

func publicTemplateIDs(ids []core.TemplateID) []TemplateID {
	result := make([]TemplateID, len(ids))
	for i, id := range ids {
		result[i] = TemplateID(id)
	}
	return result
}

func publicStructuralNeighbors(neighbors []core.StructuralNeighbor) []StructuralNeighbor {
	result := make([]StructuralNeighbor, len(neighbors))
	for i, neighbor := range neighbors {
		result[i] = StructuralNeighbor{
			TemplateID: TemplateID(neighbor.TemplateID),
			Similarity: neighbor.Similarity,
			Overlap:    append([]string(nil), neighbor.Overlap...),
		}
	}
	return result
}
