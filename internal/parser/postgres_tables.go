//go:build cgo

package parser

import (
	"sort"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

func extractPostgresTables(root *pg_query.Node, operation core.Operation) ([]string, []string) {
	if root == nil {
		return nil, nil
	}
	var readTables []string
	if operation == core.OpSelect {
		tables := make(map[string]struct{})
		walkTableReferences(root.ProtoReflect(), nil, tables)
		readTables = sortedTableNames(tables)
	}

	writeSet := make(map[string]struct{})
	walkModifiedRelations(root.ProtoReflect(), writeSet)
	writeTables := sortedTableNames(writeSet)
	if operation != core.OpWrite && len(writeTables) == 0 {
		writeTables = nil
	}
	return readTables, writeTables
}

func walkModifiedRelations(message protoreflect.Message, tables map[string]struct{}) {
	if !message.IsValid() {
		return
	}
	var relation *pg_query.RangeVar
	switch typed := message.Interface().(type) {
	case *pg_query.InsertStmt:
		relation = typed.GetRelation()
	case *pg_query.UpdateStmt:
		relation = typed.GetRelation()
	case *pg_query.DeleteStmt:
		relation = typed.GetRelation()
	case *pg_query.MergeStmt:
		relation = typed.GetRelation()
	}
	if name := postgresTableName(relation); name != "" {
		tables[name] = struct{}{}
	}
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList() && field.Kind() == protoreflect.MessageKind:
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				walkModifiedRelations(list.Get(i).Message(), tables)
			}
		case field.IsMap() && field.MapValue().Kind() == protoreflect.MessageKind:
			value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
				walkModifiedRelations(item.Message(), tables)
				return true
			})
		case field.Kind() == protoreflect.MessageKind:
			walkModifiedRelations(value.Message(), tables)
		}
		return true
	})
}

func walkTableReferences(message protoreflect.Message, cteScope map[string]struct{}, tables map[string]struct{}) {
	if !message.IsValid() {
		return
	}
	scope := cteScope
	switch typed := message.Interface().(type) {
	case *pg_query.SelectStmt:
		scope = extendCTEScope(cteScope, typed.GetWithClause())
	case *pg_query.InsertStmt:
		scope = extendCTEScope(cteScope, typed.GetWithClause())
	case *pg_query.UpdateStmt:
		scope = extendCTEScope(cteScope, typed.GetWithClause())
	case *pg_query.DeleteStmt:
		scope = extendCTEScope(cteScope, typed.GetWithClause())
	case *pg_query.MergeStmt:
		scope = extendCTEScope(cteScope, typed.GetWithClause())
	case *pg_query.RangeVar:
		if typed.GetSchemaname() == "" {
			if _, isCTE := scope[typed.GetRelname()]; isCTE {
				return
			}
		}
		if name := postgresTableName(typed); name != "" {
			tables[name] = struct{}{}
		}
		return
	}

	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList() && field.Kind() == protoreflect.MessageKind:
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				walkTableReferences(list.Get(i).Message(), scope, tables)
			}
		case field.IsMap() && field.MapValue().Kind() == protoreflect.MessageKind:
			value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
				walkTableReferences(item.Message(), scope, tables)
				return true
			})
		case field.Kind() == protoreflect.MessageKind:
			walkTableReferences(value.Message(), scope, tables)
		}
		return true
	})
}

func extendCTEScope(parent map[string]struct{}, clause *pg_query.WithClause) map[string]struct{} {
	if clause == nil || len(clause.GetCtes()) == 0 {
		return parent
	}
	scope := make(map[string]struct{}, len(parent)+len(clause.GetCtes()))
	for name := range parent {
		scope[name] = struct{}{}
	}
	for _, node := range clause.GetCtes() {
		if cte := node.GetCommonTableExpr(); cte != nil {
			scope[cte.GetCtename()] = struct{}{}
		}
	}
	return scope
}

func postgresTableName(relation *pg_query.RangeVar) string {
	if relation == nil || relation.GetRelname() == "" {
		return ""
	}
	parts := make([]string, 0, 2)
	if relation.GetSchemaname() != "" {
		parts = append(parts, relation.GetSchemaname())
	}
	parts = append(parts, relation.GetRelname())
	return strings.Join(parts, ".")
}

func sortedTableNames(tables map[string]struct{}) []string {
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
