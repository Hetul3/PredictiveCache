package core

import (
	"strconv"
	"strings"
	"time"
)

type TemplateID uint64

type Operation uint8

type FeatureMap map[string]float64

type StructuralNeighbor struct {
	TemplateID TemplateID
	Similarity float64
	Overlap    []string
}

const (
	OpSelect Operation = iota + 1
	OpWrite
	OpUtility
)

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

type ArgValue struct {
	Position int
	Name     string
	Type     string
	Value    string
	Raw      any
}

type QueryEvent struct {
	EventID     uint64
	RequestID   string
	SessionID   string
	Route       string
	TemplateID  TemplateID
	Operation   Operation
	Cacheable   bool
	Args        []ArgValue
	ResultBytes int
	DBLatency   time.Duration
}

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

type CacheKey struct {
	TemplateID TemplateID
	ArgKey     string
}

func NewCacheKey(templateID TemplateID, args []ArgValue) CacheKey {
	var encoded strings.Builder
	for _, arg := range args {
		encoded.WriteString(strconv.Itoa(arg.Position))
		encoded.WriteByte(':')
		writeLengthPrefixed(&encoded, arg.Name)
		writeLengthPrefixed(&encoded, arg.Type)
		writeLengthPrefixed(&encoded, arg.Value)
	}
	return CacheKey{TemplateID: templateID, ArgKey: encoded.String()}
}

func writeLengthPrefixed(encoded *strings.Builder, value string) {
	encoded.WriteString(strconv.Itoa(len(value)))
	encoded.WriteByte(':')
	encoded.WriteString(value)
}

func ArgsEqual(a, b []ArgValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Position != b[i].Position || a[i].Name != b[i].Name || a[i].Type != b[i].Type || a[i].Value != b[i].Value {
			return false
		}
	}
	return true
}
