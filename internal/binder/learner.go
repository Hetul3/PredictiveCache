package binder

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

var ErrUnboundArgument = errors.New("unbound argument")

type Source string

const (
	SourceContextValue   Source = "context_value"
	SourcePreviousArg    Source = "previous_arg"
	SourceRecentSemantic Source = "recent_semantic_value"
)

type Config struct {
	MinTrials           int
	ConfidenceThreshold float64
	MaxRules            int
}

type Learner struct {
	mu                  sync.RWMutex
	minTrials           int
	confidenceThreshold float64
	maxRules            int
	rules               map[ruleKey]*Rule
	clock               uint64
}

type ruleKey struct {
	FromTemplate core.TemplateID
	ToTemplate   core.TemplateID
	TargetArg    int
	SourceArg    int
}

type Rule struct {
	FromTemplate core.TemplateID
	ToTemplate   core.TemplateID
	TargetArg    int
	SourceArg    int
	Trials       int
	Successes    int
	LastSeen     uint64
}

type Snapshot struct {
	Rules []Rule
	Clock uint64
}

type BindInput struct {
	Previous      core.QueryEvent
	Template      core.Template
	ContextValues map[string]string
	ContextTypes  map[string]string
	ContextRaw    map[string]any
	RecentValues  map[string]string
	RecentTypes   map[string]string
	RecentRaw     map[string]any
}

type BoundArg struct {
	Position          int
	Name              string
	Value             string
	Type              string
	Raw               any
	Source            Source
	SourceArgPosition int
	Confidence        float64
}

type BoundQuery struct {
	TemplateID  core.TemplateID
	Args        []core.ArgValue
	BoundArgs   []BoundArg
	Confidence  float64
	RuleSuccess int
}

func New(cfg Config) *Learner {
	if cfg.MinTrials <= 0 {
		cfg.MinTrials = 3
	}
	if cfg.ConfidenceThreshold <= 0 {
		cfg.ConfidenceThreshold = 0.80
	}
	if cfg.MaxRules <= 0 {
		cfg.MaxRules = 10000
	}
	return &Learner{
		minTrials:           cfg.MinTrials,
		confidenceThreshold: cfg.ConfidenceThreshold,
		maxRules:            cfg.MaxRules,
		rules:               make(map[ruleKey]*Rule),
	}
}

func (l *Learner) ObserveTransition(prev core.QueryEvent, curr core.QueryEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, target := range curr.Args {
		for _, source := range prev.Args {
			key := ruleKey{
				FromTemplate: prev.TemplateID,
				ToTemplate:   curr.TemplateID,
				TargetArg:    target.Position,
				SourceArg:    source.Position,
			}
			rule := l.rules[key]
			if rule == nil {
				l.evictRuleIfNeeded()
				rule = &Rule{
					FromTemplate: key.FromTemplate,
					ToTemplate:   key.ToTemplate,
					TargetArg:    key.TargetArg,
					SourceArg:    key.SourceArg,
				}
				l.rules[key] = rule
			}
			l.clock++
			rule.LastSeen = l.clock
			rule.Trials++
			if target.Value == source.Value {
				rule.Successes++
			}
		}
	}
}

func (l *Learner) Bind(prev core.QueryEvent, tmpl core.Template) (BoundQuery, error) {
	return l.BindPlan(BindInput{Previous: prev, Template: tmpl})
}

func (l *Learner) BindPlan(input BindInput) (BoundQuery, error) {
	args := make([]core.ArgValue, len(input.Template.ArgNames))
	boundArgs := make([]BoundArg, len(input.Template.ArgNames))
	totalConfidence := 1.0
	ruleSuccesses := 0

	for targetPos, argName := range input.Template.ArgNames {
		bound, successes, ok := l.bindArg(input, targetPos, argName)
		if !ok {
			return BoundQuery{}, fmt.Errorf("%w: %s", ErrUnboundArgument, argName)
		}
		totalConfidence *= bound.Confidence
		ruleSuccesses += successes
		boundArgs[targetPos] = bound
		args[targetPos] = core.ArgValue{
			Position: targetPos,
			Name:     argName,
			Value:    bound.Value,
			Type:     bound.Type,
			Raw:      bound.Raw,
		}
	}
	return BoundQuery{
		TemplateID:  input.Template.ID,
		Args:        args,
		BoundArgs:   boundArgs,
		Confidence:  totalConfidence,
		RuleSuccess: ruleSuccesses,
	}, nil
}

func (l *Learner) RulesLearned() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.rules)
}

func (l *Learner) Snapshot() Snapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	rules := make([]Rule, 0, len(l.rules))
	for _, rule := range l.rules {
		rules = append(rules, *rule)
	}
	sort.Slice(rules, func(i, j int) bool {
		if rules[i].FromTemplate != rules[j].FromTemplate {
			return rules[i].FromTemplate < rules[j].FromTemplate
		}
		if rules[i].ToTemplate != rules[j].ToTemplate {
			return rules[i].ToTemplate < rules[j].ToTemplate
		}
		if rules[i].TargetArg != rules[j].TargetArg {
			return rules[i].TargetArg < rules[j].TargetArg
		}
		return rules[i].SourceArg < rules[j].SourceArg
	})
	return Snapshot{Rules: rules, Clock: l.clock}
}

func (l *Learner) Restore(snapshot Snapshot) error {
	rules := make(map[ruleKey]*Rule, len(snapshot.Rules))
	clock := snapshot.Clock
	for _, persisted := range snapshot.Rules {
		if persisted.FromTemplate == 0 || persisted.ToTemplate == 0 ||
			persisted.TargetArg < 0 || persisted.SourceArg < 0 ||
			persisted.Trials < 0 || persisted.Successes < 0 ||
			persisted.Successes > persisted.Trials {
			return errors.New("invalid persisted binding rule")
		}
		key := ruleKey{
			FromTemplate: persisted.FromTemplate, ToTemplate: persisted.ToTemplate,
			TargetArg: persisted.TargetArg, SourceArg: persisted.SourceArg,
		}
		if _, exists := rules[key]; exists {
			return errors.New("duplicate persisted binding rule")
		}
		rule := persisted
		rules[key] = &rule
		if rule.LastSeen > clock {
			clock = rule.LastSeen
		}
	}
	if len(rules) > l.maxRules {
		return errors.New("persisted binding rules exceed configured limit")
	}
	l.mu.Lock()
	l.rules = rules
	l.clock = clock
	l.mu.Unlock()
	return nil
}

func (r Rule) Confidence() float64 {
	return float64(r.Successes+1) / float64(r.Trials+2)
}

func (l *Learner) bindArg(input BindInput, targetPos int, argName string) (BoundArg, int, bool) {
	if value, ok := input.ContextValues[argName]; ok {
		return BoundArg{
			Position: targetPos, Name: argName, Value: value,
			Type: input.ContextTypes[argName], Raw: input.ContextRaw[argName], Source: SourceContextValue, Confidence: 1,
		}, 0, true
	}

	if rule, ok := l.bestRule(input.Previous.TemplateID, input.Template.ID, targetPos); ok {
		if source, found := findArg(input.Previous.Args, rule.SourceArg); found {
			return BoundArg{
				Position: targetPos, Name: argName, Value: source.Value,
				Type: source.Type, Raw: source.Raw, Source: SourcePreviousArg, SourceArgPosition: rule.SourceArg, Confidence: rule.Confidence(),
			}, rule.Successes, true
		}
	}

	if value, ok := input.RecentValues[argName]; ok {
		return BoundArg{
			Position: targetPos, Name: argName, Value: value,
			Type: input.RecentTypes[argName], Raw: input.RecentRaw[argName], Source: SourceRecentSemantic, Confidence: l.confidenceThreshold,
		}, 0, true
	}
	return BoundArg{}, 0, false
}

func (l *Learner) bestRule(from core.TemplateID, to core.TemplateID, targetArg int) (Rule, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var candidates []Rule
	for key, rule := range l.rules {
		if key.FromTemplate == from && key.ToTemplate == to && key.TargetArg == targetArg {
			candidates = append(candidates, *rule)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Confidence() == candidates[j].Confidence() {
			return candidates[i].Trials > candidates[j].Trials
		}
		return candidates[i].Confidence() > candidates[j].Confidence()
	})
	for _, candidate := range candidates {
		if candidate.Trials >= l.minTrials && candidate.Confidence() >= l.confidenceThreshold {
			return candidate, true
		}
	}
	return Rule{}, false
}

func (l *Learner) evictRuleIfNeeded() {
	if len(l.rules) < l.maxRules {
		return
	}
	var oldestKey ruleKey
	var oldestSeen uint64
	first := true
	for key, rule := range l.rules {
		if first || rule.LastSeen < oldestSeen {
			oldestKey = key
			oldestSeen = rule.LastSeen
			first = false
		}
	}
	delete(l.rules, oldestKey)
}

func findArg(args []core.ArgValue, position int) (core.ArgValue, bool) {
	for _, arg := range args {
		if arg.Position == position {
			return arg, true
		}
	}
	return core.ArgValue{}, false
}
