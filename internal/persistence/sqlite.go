package persistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

const (
	FileName      = "metadata.sqlite"
	schemaVersion = 1
)

type Store struct {
	db   *sql.DB
	path string
}

func Open(logDir string) (*Store, bool, error) {
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return nil, false, fmt.Errorf("create persistence directory: %w", err)
	}
	path := filepath.Join(logDir, FileName)
	store, err := open(path)
	if err == nil {
		return store, false, nil
	}
	if _, statErr := os.Stat(path); statErr != nil {
		return nil, false, err
	}
	if quarantineErr := quarantine(path); quarantineErr != nil {
		return nil, false, errors.Join(err, quarantineErr)
	}
	store, reopenErr := open(path)
	if reopenErr != nil {
		return nil, false, errors.Join(err, reopenErr)
	}
	return store, true, nil
}

func open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	store := &Store{db: db, path: path}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := store.initialize(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) initialize(ctx context.Context) error {
	statements := []string{
		`PRAGMA journal_mode=WAL`,
		`PRAGMA synchronous=NORMAL`,
		`PRAGMA busy_timeout=5000`,
		`CREATE TABLE IF NOT EXISTS metadata_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			schema_version INTEGER NOT NULL,
			payload BLOB NOT NULL,
			updated_at_unix_nano INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS metrics_snapshots (
			ts_unix_nano INTEGER PRIMARY KEY,
			metrics_json BLOB NOT NULL
		)`,
	}
	for _, statement := range statements {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("initialize persistence store: %w", err)
		}
	}
	return nil
}

func (s *Store) Load(ctx context.Context) ([]byte, error) {
	var version int
	var payload []byte
	err := s.db.QueryRowContext(
		ctx,
		`SELECT schema_version, payload FROM metadata_state WHERE id = 1`,
	).Scan(&version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load persistence state: %w", err)
	}
	if version != schemaVersion {
		return nil, fmt.Errorf("unsupported persistence schema version %d", version)
	}
	return append([]byte(nil), payload...), nil
}

func (s *Store) Save(ctx context.Context, payload, metrics []byte) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin persistence checkpoint: %w", err)
	}
	defer tx.Rollback()
	now := time.Now().UnixNano()
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO metadata_state (id, schema_version, payload, updated_at_unix_nano)
		 VALUES (1, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   schema_version = excluded.schema_version,
		   payload = excluded.payload,
		   updated_at_unix_nano = excluded.updated_at_unix_nano`,
		schemaVersion,
		payload,
		now,
	); err != nil {
		return fmt.Errorf("save persistence state: %w", err)
	}
	if len(metrics) > 0 {
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO metrics_snapshots (ts_unix_nano, metrics_json) VALUES (?, ?)`,
			now,
			metrics,
		); err != nil {
			return fmt.Errorf("save metrics snapshot: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM metrics_snapshots WHERE ts_unix_nano NOT IN (
				SELECT ts_unix_nano FROM metrics_snapshots ORDER BY ts_unix_nano DESC LIMIT 100
			)`,
		); err != nil {
			return fmt.Errorf("trim metrics snapshots: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit persistence checkpoint: %w", err)
	}
	return nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

func quarantine(path string) error {
	suffix := fmt.Sprintf(".corrupt-%d", time.Now().UnixNano())
	for _, candidate := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := os.Rename(candidate, candidate+suffix); err != nil {
			return fmt.Errorf("quarantine corrupt persistence file %q: %w", candidate, err)
		}
	}
	return nil
}
