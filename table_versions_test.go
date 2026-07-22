package predictivecache

import (
	"reflect"
	"testing"
)

func TestTableVersionStoreSnapshotsAndInvalidatesOnlyMatchingTables(t *testing.T) {
	store := newTableVersionStore()
	users := store.snapshot([]string{"users"})
	orders := store.snapshot([]string{"orders"})

	store.increment([]string{"users"})

	if store.matches(users) {
		t.Fatal("users snapshot should be stale after users increment")
	}
	if !store.matches(orders) {
		t.Fatal("orders snapshot should remain current after users increment")
	}
}

func TestTableVersionStoreSchemaQualifiedNamesIncludeSafetyAlias(t *testing.T) {
	store := newTableVersionStore()
	snapshot := store.snapshot([]string{"public.users"})
	want := map[string]uint64{"public.users": 0, "users": 0}
	if !reflect.DeepEqual(snapshot, want) {
		t.Fatalf("snapshot = %v, want %v", snapshot, want)
	}

	store.increment([]string{"users"})
	if store.matches(snapshot) {
		t.Fatal("unqualified write should invalidate schema-qualified read")
	}
}
