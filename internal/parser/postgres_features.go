//go:build cgo

package parser

import (
	"sort"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

const (
	featureWeightOperation = 4.0
	featureWeightMainTable = 5.0
	featureWeightTable     = 3.0
	featureWeightPredicate = 4.0
	featureWeightJoin      = 4.0
	featureWeightSelect    = 1.0
	featureWeightFlag      = 1.0
	featureWeightShape     = 2.0
)

func extractPostgresStructuralFeatures(root *pg_query.Node, operation core.Operation, readTables, writeTables []string) core.FeatureMap {
	if root == nil {
		return nil
	}
	features := make(core.FeatureMap)
	features["op:"+operationFeatureName(operation)] = featureWeightOperation

	tables := readTables
	if operation == core.OpWrite {
		tables = writeTables
	}
	mainTable := firstPhysicalTable(root)
	if mainTable == "" && len(tables) > 0 {
		mainTable = tables[0]
	}
	if mainTable != "" {
		features["main_table:"+mainTable] = featureWeightMainTable
	}
	for _, table := range tables {
		if table != mainTable {
			features["table:"+table] = featureWeightTable
		}
	}

	selectStmt := root.GetSelectStmt()
	if selectStmt == nil {
		features["shape:"+operationFeatureName(operation)] = featureWeightShape
		return features
	}
	for _, targetNode := range selectStmt.GetTargetList() {
		target := targetNode.GetResTarget()
		if target == nil {
			continue
		}
		for _, column := range columnsInNode(target.GetVal()) {
			features["select_col:"+column] = featureWeightSelect
		}
	}
	addPredicateFeatures(features, selectStmt.GetWhereClause())
	walkJoinFeatures(selectStmt.ProtoReflect(), features)

	flags := []struct {
		key     string
		enabled bool
	}{
		{"has_where:true", selectStmt.GetWhereClause() != nil},
		{"has_join:true", containsMessageType(selectStmt.ProtoReflect(), "JoinExpr")},
		{"has_group_by:true", len(selectStmt.GetGroupClause()) > 0},
		{"has_order_by:true", len(selectStmt.GetSortClause()) > 0},
		{"has_limit:true", selectStmt.GetLimitCount() != nil || selectStmt.GetLimitOffset() != nil},
		{"has_distinct:true", len(selectStmt.GetDistinctClause()) > 0},
	}
	shape := []string{"select"}
	for _, flag := range flags {
		if flag.enabled {
			features[flag.key] = featureWeightFlag
			shape = append(shape, strings.TrimSuffix(strings.TrimPrefix(flag.key, "has_"), ":true"))
		}
	}
	features["shape:"+strings.Join(shape, "_")] = featureWeightShape
	return features
}

func addPredicateFeatures(features core.FeatureMap, node *pg_query.Node) {
	if node == nil {
		return
	}
	walkNodes(node.ProtoReflect(), func(message protoreflect.Message) {
		expression, ok := message.Interface().(*pg_query.A_Expr)
		if !ok {
			return
		}
		operator := nodeStrings(expression.GetName())
		for _, column := range columnsInNode(expression.GetLexpr()) {
			features["predicate_col:"+column] = featureWeightPredicate
			if operator != "" {
				features["predicate_op:"+column+":"+operator] = featureWeightPredicate
			}
		}
		for _, column := range columnsInNode(expression.GetRexpr()) {
			features["predicate_col:"+column] = featureWeightPredicate
		}
	})
}

func walkJoinFeatures(message protoreflect.Message, features core.FeatureMap) {
	walkNodes(message, func(candidate protoreflect.Message) {
		join, ok := candidate.Interface().(*pg_query.JoinExpr)
		if !ok || join.GetQuals() == nil {
			return
		}
		columns := columnsInNode(join.GetQuals())
		if len(columns) < 2 {
			return
		}
		edge := append([]string(nil), columns[:2]...)
		sort.Strings(edge)
		features["join:"+edge[0]+"="+edge[1]] = featureWeightJoin
		for _, column := range edge {
			features["predicate_col:"+column] = featureWeightPredicate
		}
	})
}

func columnsInNode(node *pg_query.Node) []string {
	if node == nil {
		return nil
	}
	seen := make(map[string]struct{})
	walkNodes(node.ProtoReflect(), func(message protoreflect.Message) {
		column, ok := message.Interface().(*pg_query.ColumnRef)
		if !ok {
			return
		}
		name := nodeStrings(column.GetFields())
		if name != "" {
			seen[name] = struct{}{}
		}
	})
	columns := make([]string, 0, len(seen))
	for column := range seen {
		columns = append(columns, column)
	}
	sort.Strings(columns)
	return columns
}

func firstPhysicalTable(root *pg_query.Node) string {
	if root == nil {
		return ""
	}
	var found string
	walkNodes(root.ProtoReflect(), func(message protoreflect.Message) {
		if found != "" {
			return
		}
		if relation, ok := message.Interface().(*pg_query.RangeVar); ok {
			found = postgresTableName(relation)
		}
	})
	return found
}

func containsMessageType(message protoreflect.Message, name string) bool {
	found := false
	walkNodes(message, func(candidate protoreflect.Message) {
		if string(candidate.Descriptor().Name()) == name {
			found = true
		}
	})
	return found
}

func walkNodes(message protoreflect.Message, visit func(protoreflect.Message)) {
	if !message.IsValid() {
		return
	}
	visit(message)
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList() && field.Kind() == protoreflect.MessageKind:
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				walkNodes(list.Get(i).Message(), visit)
			}
		case field.IsMap() && field.MapValue().Kind() == protoreflect.MessageKind:
			value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
				walkNodes(item.Message(), visit)
				return true
			})
		case field.Kind() == protoreflect.MessageKind:
			walkNodes(value.Message(), visit)
		}
		return true
	})
}

func nodeStrings(nodes []*pg_query.Node) string {
	parts := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if value := node.GetString_(); value != nil {
			parts = append(parts, value.GetSval())
		}
	}
	return strings.Join(parts, ".")
}

func operationFeatureName(operation core.Operation) string {
	switch operation {
	case core.OpSelect:
		return "select"
	case core.OpWrite:
		return "write"
	default:
		return "utility"
	}
}
