package predictivecache

import (
	"github.com/Hetul3/PredictiveCache/internal/binder"
	"github.com/Hetul3/PredictiveCache/internal/core"
)

// BindingSource identifies where a predicted argument value came from.
type BindingSource string

const (
	// BindingSourceContextValue uses an explicit WithBindValue value.
	BindingSourceContextValue BindingSource = "context_value"
	// BindingSourcePreviousArg reuses an argument from the previous query.
	BindingSourcePreviousArg BindingSource = "previous_arg"
	// BindingSourceRecentSemantic uses a recent same-name session value.
	BindingSourceRecentSemantic BindingSource = "recent_semantic_value"
)

// BoundArgument explains one argument selected for a predicted query.
type BoundArgument struct {
	Position          int
	Name              string
	Value             string
	Type              string
	rawValue          any
	Source            BindingSource
	SourceArgPosition int
	Confidence        float64
}

// BindingExplain describes whether a predicted template can be executed safely.
type BindingExplain struct {
	TemplateID      TemplateID
	Executable      bool
	Confidence      float64
	Args            []BoundArgument
	SQL             string
	RejectionReason string
}

func bindingExplainFromPlan(template core.Template, plan binder.BoundQuery, err error, minConfidence float64) BindingExplain {
	templateID := TemplateID(template.ID)
	explain := BindingExplain{TemplateID: templateID}
	if !template.ExecutableSQLReady {
		explain.RejectionReason = "executable SQL unavailable until template is observed after restart"
		return explain
	}
	if err != nil {
		explain.RejectionReason = err.Error()
		return explain
	}
	explain.Confidence = plan.Confidence
	if plan.Confidence < minConfidence {
		explain.RejectionReason = "binding confidence below threshold"
		return explain
	}
	explain.Executable = true
	explain.SQL = template.ExecutableSQL
	explain.Args = make([]BoundArgument, len(plan.BoundArgs))
	for i, arg := range plan.BoundArgs {
		explain.Args[i] = BoundArgument{
			Position:          arg.Position,
			Name:              arg.Name,
			Value:             arg.Value,
			Type:              arg.Type,
			rawValue:          arg.Raw,
			Source:            BindingSource(arg.Source),
			SourceArgPosition: arg.SourceArgPosition,
			Confidence:        arg.Confidence,
		}
	}
	return explain
}
