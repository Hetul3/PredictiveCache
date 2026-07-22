package predictivecache

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueryContextExecutesAndLearnsStableTemplateForEquivalentSelects(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(16))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	firstRows, err := client.QueryContext(context.Background(), "select id, name from users where id = 42")
	if err != nil {
		t.Fatalf("first QueryContext returned error: %v", err)
	}
	closeRows(t, firstRows)
	secondRows, err := client.QueryContext(context.Background(), "SELECT id, name FROM users WHERE id = 7")
	if err != nil {
		t.Fatalf("second QueryContext returned error: %v", err)
	}
	closeRows(t, secondRows)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 2
	})

	stats := client.Stats()
	if stats.SelectsTotal != 2 {
		t.Fatalf("SelectsTotal = %d, want 2", stats.SelectsTotal)
	}
	if stats.TemplatesTotal != 1 {
		t.Fatalf("TemplatesTotal = %d, want 1 for equivalent SELECTs", stats.TemplatesTotal)
	}
	if stats.ParseErrors != 0 {
		t.Fatalf("ParseErrors = %d, want 0", stats.ParseErrors)
	}
}

func TestQueryContextLearnsDistinctTemplatesForDifferentSelectStructures(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(16))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	rows, err := client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("user query returned error: %v", err)
	}
	closeRows(t, rows)
	rows, err = client.QueryContext(context.Background(), "select id, total from orders where user_id = $1", 42)
	if err != nil {
		t.Fatalf("orders query returned error: %v", err)
	}
	closeRows(t, rows)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 2
	})

	if got := client.Stats().TemplatesTotal; got != 2 {
		t.Fatalf("TemplatesTotal = %d, want 2 for distinct SELECT structures", got)
	}
}

func TestExecContextClassifiesWritesAndTracksWriteMetrics(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(16))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	result, err := client.ExecContext(context.Background(), "update users set name = $1 where id = $2", "Ada", 42)
	if err != nil {
		t.Fatalf("ExecContext returned error: %v", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		t.Fatalf("RowsAffected returned error: %v", err)
	}
	if affected != 1 {
		t.Fatalf("RowsAffected = %d, want 1", affected)
	}
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 1
	})

	stats := client.Stats()
	if stats.WritesTotal != 1 {
		t.Fatalf("WritesTotal = %d, want 1", stats.WritesTotal)
	}
	if stats.TemplatesTotal != 1 {
		t.Fatalf("TemplatesTotal = %d, want 1", stats.TemplatesTotal)
	}
}

func TestInvalidSQLPassesThroughWithoutLearningTemplate(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres, WithEventChannelSize(16))
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	rows, err := client.QueryContext(context.Background(), "nonsense invalid syntax")
	if err != nil {
		t.Fatalf("invalid QueryContext should pass through to fake driver, got error: %v", err)
	}
	closeRows(t, rows)
	waitForStats(t, client, func(stats StatsSnapshot) bool {
		return stats.QueriesTotal == 1
	})

	stats := client.Stats()
	if stats.ParseErrors != 1 {
		t.Fatalf("ParseErrors = %d, want 1", stats.ParseErrors)
	}
	if stats.TemplatesTotal != 0 {
		t.Fatalf("TemplatesTotal = %d, want 0 when parsing fails", stats.TemplatesTotal)
	}
}

func TestExplainReturnsTemplateAndCacheabilityForSupportedQuery(t *testing.T) {
	db := openFakeDB(t)
	client, err := Wrap(db, DialectPostgres)
	if err != nil {
		t.Fatalf("Wrap returned error: %v", err)
	}
	defer client.Close()

	explain, err := client.Explain(context.Background(), "select id, name from users where id = $1", 42)
	if err != nil {
		t.Fatalf("Explain returned error: %v", err)
	}
	if !explain.Cacheable {
		t.Fatal("Explain should mark simple SELECT as cacheable")
	}
	if explain.Template.ID == 0 {
		t.Fatal("Explain should allocate a stable template ID")
	}
	if explain.Template.CanonicalSQL == "" {
		t.Fatal("Explain should include canonical SQL")
	}
}

func closeRows(t *testing.T, rows *Rows) {
	t.Helper()
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatalf("Scan returned error: %v", err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Rows.Err returned error: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close returned error: %v", err)
	}
}

func waitForStats(t *testing.T, client *Client, ok func(StatsSnapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ok(client.Stats()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for stats, last=%+v", client.Stats())
}

var registerFakeOnce sync.Once

func openFakeDB(t *testing.T) *sql.DB {
	t.Helper()
	registerFakeOnce.Do(func() {
		sql.Register("predictivecache_fake", fakeDriver{})
	})
	db, err := sql.Open("predictivecache_fake", "")
	if err != nil {
		t.Fatalf("sql.Open fake returned error: %v", err)
	}
	t.Cleanup(func() {
		db.Close()
	})
	return db
}

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return fakeConn{}, nil
}

type fakeConn struct{}

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("prepare not supported") }
func (fakeConn) Close() error                        { return nil }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("tx not supported") }

func (fakeConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	fakeQueries.Add(1)
	if strings.Contains(query, "force_error") {
		return nil, errors.New("forced query error")
	}
	if err := fakeErrorForQuery(query); err != nil {
		return nil, err
	}
	delay := fakeDelayForQuery(query)
	if delay > 0 {
		active := fakeActiveQueries.Add(1)
		updateFakeMaxConcurrency(active)
		defer fakeActiveQueries.Add(-1)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	key := "default"
	if len(args) > 0 {
		key = fmt.Sprint(args[0].Value)
	}
	fakeRowsMu.Lock()
	rows := fakeRowsByArg[key]
	for fragment, candidate := range fakeRowsByQuery {
		if strings.Contains(query, fragment) {
			rows = candidate
			break
		}
	}
	if rows == nil {
		rows = fakeRowsByArg["default"]
	}
	cloned := cloneDriverRows(rows)
	fakeRowsMu.Unlock()
	return &fakeRows{rows: cloned}, nil
}

func (fakeConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return fakeResult(1), nil
}

func (fakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

type fakeRows struct {
	index int
	rows  [][]driver.Value
}

func (r *fakeRows) Columns() []string {
	return []string{"id", "name"}
}

func (r *fakeRows) Close() error {
	return nil
}

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.index >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}

type fakeResult int64

func (r fakeResult) LastInsertId() (int64, error) {
	return 0, nil
}

func (r fakeResult) RowsAffected() (int64, error) {
	return int64(r), nil
}

var fakeQueries atomic.Int64

var (
	fakeRowsMu      sync.Mutex
	fakeRowsByArg   = map[string][][]driver.Value{}
	fakeRowsByQuery = map[string][][]driver.Value{}
	fakeQueryDelays = map[string]time.Duration{}
	fakeQueryErrors = map[string]error{}
)

var (
	fakeActiveQueries atomic.Int64
	fakeMaxActive     atomic.Int64
)

func resetFakeDriver() {
	fakeQueries.Store(0)
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	fakeRowsByArg = map[string][][]driver.Value{
		"default": {{int64(1), "Ada"}},
	}
	fakeRowsByQuery = map[string][][]driver.Value{}
	fakeQueryDelays = map[string]time.Duration{}
	fakeQueryErrors = map[string]error{}
	fakeActiveQueries.Store(0)
	fakeMaxActive.Store(0)
}

func fakeQueryCount() int64 {
	return fakeQueries.Load()
}

func resetFakeQueryCount() {
	fakeQueries.Store(0)
}

func setFakeQueryDelay(queryFragment string, delay time.Duration) {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	fakeQueryDelays[queryFragment] = delay
}

func setFakeQueryError(queryFragment string, err error) {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	fakeQueryErrors[queryFragment] = err
}

func fakeDelayForQuery(query string) time.Duration {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	for fragment, delay := range fakeQueryDelays {
		if strings.Contains(query, fragment) {
			return delay
		}
	}
	return 0
}

func fakeErrorForQuery(query string) error {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	for fragment, err := range fakeQueryErrors {
		if strings.Contains(query, fragment) {
			return err
		}
	}
	return nil
}

func resetFakeConcurrency() {
	fakeActiveQueries.Store(0)
	fakeMaxActive.Store(0)
}

func fakeMaxConcurrency() int64 {
	return fakeMaxActive.Load()
}

func updateFakeMaxConcurrency(active int64) {
	for {
		current := fakeMaxActive.Load()
		if active <= current || fakeMaxActive.CompareAndSwap(current, active) {
			return
		}
	}
}

func setFakeRowsForArg(arg any, rows [][]any) {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	fakeRowsByArg[fmt.Sprint(arg)] = toDriverRows(rows)
}

func setFakeRowsForQuery(queryFragment string, rows [][]any) {
	fakeRowsMu.Lock()
	defer fakeRowsMu.Unlock()
	fakeRowsByQuery[queryFragment] = toDriverRows(rows)
}

func toDriverRows(rows [][]any) [][]driver.Value {
	out := make([][]driver.Value, len(rows))
	for i := range rows {
		out[i] = make([]driver.Value, len(rows[i]))
		for j := range rows[i] {
			out[i][j] = driver.Value(rows[i][j])
		}
	}
	return out
}

func cloneDriverRows(rows [][]driver.Value) [][]driver.Value {
	out := make([][]driver.Value, len(rows))
	for i := range rows {
		out[i] = append([]driver.Value(nil), rows[i]...)
	}
	return out
}

func TestOpenReturnsClientForRegisteredDriver(t *testing.T) {
	openFakeDB(t)
	client, err := Open("predictivecache_fake", "", WithEventChannelSize(8))
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	defer client.Close()

	if client == nil {
		t.Fatal("Open returned nil client")
	}
}

func ExampleClient_QueryContext() {
	registerFakeOnce.Do(func() {
		sql.Register("predictivecache_fake", fakeDriver{})
	})
	db, _ := sql.Open("predictivecache_fake", "")
	resetFakeDriver()
	client, _ := Wrap(db, DialectPostgres)
	defer client.Close()

	rows, _ := client.QueryContext(context.Background(), "select id, name from users where id = $1", 42)
	defer rows.Close()

	for rows.Next() {
		var id int64
		var name string
		rows.Scan(&id, &name)
		fmt.Println(id, name)
	}

	// Output:
	// 1 Ada
}

func TestFakeDriverCanReturnRowsByFirstArgument(t *testing.T) {
	resetFakeDriver()
	setFakeRowsForArg("99", [][]any{{int64(99), "Test"}})

	db := openFakeDB(t)
	rows, err := db.QueryContext(context.Background(), "select id, name from users where id = $1", 99)
	if err != nil {
		t.Fatalf("fake query returned error: %v", err)
	}
	defer rows.Close()

	if !rows.Next() {
		t.Fatal("expected fake row")
	}
	var id int64
	var name string
	if err := rows.Scan(&id, &name); err != nil {
		t.Fatalf("Scan returned error: %v", err)
	}
	if got := strconv.FormatInt(id, 10); got != "99" {
		t.Fatalf("id = %s, want 99", got)
	}
	if name != "Test" {
		t.Fatalf("name = %q, want Test", name)
	}
}
