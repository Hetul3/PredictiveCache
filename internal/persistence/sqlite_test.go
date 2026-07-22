package persistence

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestStoreRoundTripsCheckpoint(t *testing.T) {
	store, recovered, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	defer store.Close()
	if recovered {
		t.Fatal("new store should not report recovery")
	}
	if err := store.Save(context.Background(), []byte(`{"state":1}`), []byte(`{"queries":2}`)); err != nil {
		t.Fatalf("Save returned error: %v", err)
	}
	payload, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if string(payload) != `{"state":1}` {
		t.Fatalf("payload = %q", payload)
	}
}

func TestStoreQuarantinesMalformedDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, FileName)
	if err := os.WriteFile(path, []byte("not sqlite"), 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	store, recovered, err := Open(dir)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	defer store.Close()
	if !recovered {
		t.Fatal("malformed database should report recovery")
	}
	payload, err := store.Load(context.Background())
	if err != nil || payload != nil {
		t.Fatalf("recovered Load = %q, %v; want empty state", payload, err)
	}
	matches, err := filepath.Glob(path + ".corrupt-*")
	if err != nil || len(matches) != 1 {
		t.Fatalf("quarantined files = %v, error = %v", matches, err)
	}
}
