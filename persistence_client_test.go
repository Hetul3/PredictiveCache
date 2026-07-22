package predictivecache

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
	metastore "github.com/Hetul3/PredictiveCache/internal/persistence"
)

func TestPersistenceRestoresTemplatesTransitionsBindingsVersionsAndMetrics(t *testing.T) {
	logDir := t.TempDir()
	first := newPersistenceTestClient(t, logDir, time.Hour, 10000, WithPersistRawSQL(true))
	const (
		source = "select id, name from persisted_users where id = $1"
		target = "select id, name from persisted_orders where user_id = $1"
		route  = "GET /persisted/users/:id"
	)
	for i := 0; i < 8; i++ {
		ctx := WithSessionID(context.Background(), fmt.Sprintf("persist-train-%d", i))
		ctx = WithRoute(ctx, route)
		runQuery(t, first, ctx, source, i+1)
		runQuery(t, first, ctx, target, i+1)
	}
	waitForStats(t, first, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 16 && stats.BindingRulesTotal > 0
	})
	sourceExplain, err := first.Explain(context.Background(), source, 99)
	if err != nil {
		t.Fatalf("source Explain returned error: %v", err)
	}
	targetExplain, err := first.Explain(context.Background(), target, 99)
	if err != nil {
		t.Fatalf("target Explain returned error: %v", err)
	}
	if err := first.InvalidateTables("public.persisted_users"); err != nil {
		t.Fatalf("InvalidateTables returned error: %v", err)
	}
	before := first.Stats()
	if err := first.Close(); err != nil {
		t.Fatalf("first Close returned error: %v", err)
	}

	second := newPersistenceTestClient(t, logDir, time.Hour, 10000, WithPersistRawSQL(true))
	restoredSource, err := second.Explain(WithRoute(context.Background(), route), source, 99)
	if err != nil {
		t.Fatalf("restored source Explain returned error: %v", err)
	}
	if restoredSource.Template.ID != sourceExplain.Template.ID {
		t.Fatalf("restored source ID = %d, want %d", restoredSource.Template.ID, sourceExplain.Template.ID)
	}
	if len(restoredSource.PredictionCandidates) == 0 {
		t.Fatal("expected restored transition prediction")
	}
	if restoredSource.PredictionCandidates[0].TemplateID != targetExplain.Template.ID {
		t.Fatalf("restored prediction = %d, want target %d", restoredSource.PredictionCandidates[0].TemplateID, targetExplain.Template.ID)
	}
	if len(restoredSource.BindingCandidates) == 0 || !restoredSource.BindingCandidates[0].Executable {
		t.Fatalf("restored binding is not executable: %+v", restoredSource.BindingCandidates)
	}
	if got := restoredSource.BindingCandidates[0].Args[0].Value; got != "99" {
		t.Fatalf("restored binding value = %q, want 99", got)
	}
	versions := second.cache.versions.all()
	if second.tableDependenciesSupported {
		if versions["public.persisted_users"] != 1 || versions["persisted_users"] != 1 {
			t.Fatalf("restored table versions = %v", versions)
		}
	} else if len(versions) != 0 {
		t.Fatalf("no-cgo build restored unexpected table versions = %v", versions)
	}
	after := second.Stats()
	if after.QueriesTotal < before.QueriesTotal {
		t.Fatalf("restored QueriesTotal = %d, want at least %d", after.QueriesTotal, before.QueriesTotal)
	}
	if after.PersistenceLoads == 0 {
		t.Fatal("PersistenceLoads should record the restored checkpoint")
	}
	if second.structuralEnabled && after.StructuralTemplatesTotal == 0 {
		t.Fatal("structural index should be rebuilt from persisted templates")
	}
}

func TestPersistenceFlushesInBackgroundWithoutClose(t *testing.T) {
	logDir := t.TempDir()
	client := newPersistenceTestClient(t, logDir, 20*time.Millisecond, 10000)
	runQuery(t, client, context.Background(), "select id from background_flush where id = $1", 1)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PersistenceFlushes > 0
	})

	store, _, err := metastore.Open(logDir)
	if err != nil {
		t.Fatalf("opening checkpoint store returned error: %v", err)
	}
	defer store.Close()
	payload, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("loading checkpoint returned error: %v", err)
	}
	if len(payload) == 0 {
		t.Fatal("background flush did not write a checkpoint")
	}
}

func TestPersistenceBatchThresholdFlushesBeforeTimer(t *testing.T) {
	logDir := t.TempDir()
	client := newPersistenceTestClient(t, logDir, time.Hour, 1)
	runQuery(t, client, context.Background(), "select id from batch_flush where id = $1", 1)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.PersistenceFlushes > 0
	})
}

func TestForegroundQueryDoesNotWritePersistenceSynchronously(t *testing.T) {
	logDir := t.TempDir()
	client := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	path := filepath.Join(logDir, metastore.FileName)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat before query returned error: %v", err)
	}
	runQuery(t, client, context.Background(), "select id from no_sync_disk where id = $1", 1)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal >= 1
	})
	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat after query returned error: %v", err)
	}
	if !after.ModTime().Equal(before.ModTime()) || after.Size() != before.Size() {
		t.Fatalf("metadata database changed on foreground query: before=%v/%d after=%v/%d",
			before.ModTime(), before.Size(), after.ModTime(), after.Size())
	}
}

func TestCorruptPersistencePayloadFallsBackToEmptyState(t *testing.T) {
	logDir := t.TempDir()
	client := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	runQuery(t, client, context.Background(), "select id from corrupt_payload where id = $1", 1)
	if err := client.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	db, err := sql.Open("sqlite", filepath.Join(logDir, metastore.FileName))
	if err != nil {
		t.Fatalf("sql.Open returned error: %v", err)
	}
	if _, err := db.Exec(`UPDATE metadata_state SET payload = ? WHERE id = 1`, []byte(`{"broken"`)); err != nil {
		db.Close()
		t.Fatalf("corrupting payload returned error: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("closing sqlite returned error: %v", err)
	}

	restored := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	stats := restored.Stats()
	if stats.PersistenceRecoveries == 0 || stats.PersistenceErrors == 0 {
		t.Fatalf("persistence recovery metrics = %+v", stats)
	}
	if stats.TemplatesTotal != 0 {
		t.Fatalf("TemplatesTotal = %d, want empty state after corrupt payload", stats.TemplatesTotal)
	}
}

func TestPersistenceDoesNotStoreArgumentValues(t *testing.T) {
	logDir := t.TempDir()
	client := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	const secret = "not-for-metadata"
	rows, err := client.QueryContext(context.Background(), "select id from private_values where token = $1", secret)
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	closeRows(t, rows)
	if err := client.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	store, _, err := metastore.Open(logDir)
	if err != nil {
		t.Fatalf("Open store returned error: %v", err)
	}
	defer store.Close()
	payload, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if strings.Contains(string(payload), secret) {
		t.Fatal("persisted metadata contains a query argument value")
	}
}

func TestDefaultPersistenceDoesNotRestoreExecutableRawSQL(t *testing.T) {
	logDir := t.TempDir()
	first := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	const query = "select id from raw_sql_privacy where token = $1 and status = 'private-literal'"
	rows, err := first.QueryContext(context.Background(), query, "token")
	if err != nil {
		t.Fatalf("QueryContext returned error: %v", err)
	}
	closeRows(t, rows)
	explain, err := first.Explain(context.Background(), query, "token")
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	id := explain.Template.ID
	if err := first.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	second := newPersistenceTestClient(t, logDir, time.Hour, 10000)
	restored, ok := second.registry.Get(core.TemplateID(id))
	if !ok {
		t.Fatal("restored template was missing")
	}
	if restored.ExecutableSQL != "" || restored.ExecutableSQLReady {
		t.Fatalf("raw executable SQL was restored by default: %+v", restored)
	}
}

func TestPersistenceIsOptIn(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()
	if client.persistence != nil {
		t.Fatal("persistence should be disabled without WithLogDir")
	}
}

func newPersistenceTestClient(t *testing.T, logDir string, interval time.Duration, batch int, extra ...Option) *Client {
	t.Helper()
	db := openFakeDB(t)
	resetFakeDriver()
	options := []Option{
		WithEventChannelSize(4096),
		WithMaxCacheEntryBytes(1),
		WithBindingMinTrials(3),
		WithBindingConfidenceThreshold(0.70),
		WithLogDir(logDir),
		WithPersistenceInterval(interval),
		WithPersistenceBatchSize(batch),
	}
	options = append(options, extra...)
	client, err := Wrap(
		db,
		DialectPostgres,
		options...,
	)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("Close returned error: %v", err)
		}
	})
	return client
}
