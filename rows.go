package predictivecache

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"time"
)

// Rows represents either live database rows or a materialized cache entry.
// Callers should close Rows when iteration stops before Next returns false.
type Rows struct {
	source rowsSource
}

type rowsSource interface {
	Next() bool
	Scan(dest ...any) error
	Columns() ([]string, error)
	ColumnTypes() ([]*sql.ColumnType, error)
	Close() error
	Err() error
	FromCache() bool
}

// Next prepares the next row for Scan.
func (r *Rows) Next() bool {
	return r != nil && r.source.Next()
}

// Scan copies the current row into dest.
func (r *Rows) Scan(dest ...any) error {
	return r.source.Scan(dest...)
}

// Columns returns the result column names.
func (r *Rows) Columns() ([]string, error) {
	return r.source.Columns()
}

// ColumnTypes returns the result column metadata available from database/sql.
func (r *Rows) ColumnTypes() ([]*sql.ColumnType, error) {
	return r.source.ColumnTypes()
}

// Close releases live database resources and completes cache admission.
func (r *Rows) Close() error {
	if r == nil || r.source == nil {
		return nil
	}
	return r.source.Close()
}

// Err reports the last iteration or scan error.
func (r *Rows) Err() error {
	if r == nil || r.source == nil {
		return nil
	}
	return r.source.Err()
}

// FromCache reports whether the rows were served from the result cache.
func (r *Rows) FromCache() bool {
	return r != nil && r.source != nil && r.source.FromCache()
}

type liveRowsSource struct {
	rows         *sql.Rows
	recorder     *rowRecorder
	onSuccess    func(columns []string, rows [][]driver.Value)
	onClose      func()
	exhausted    bool
	awaitingScan bool
	finished     bool
}

func (s *liveRowsSource) Next() bool {
	if s.awaitingScan && s.recorder != nil {
		s.recorder.disabled = true
	}
	next := s.rows.Next()
	s.awaitingScan = next
	if !next && s.rows.Err() == nil {
		s.exhausted = true
		s.admit()
	}
	if !next {
		s.finish()
	}
	return next
}

func (s *liveRowsSource) Scan(dest ...any) error {
	err := s.rows.Scan(dest...)
	if err != nil {
		if s.recorder != nil {
			s.recorder.disabled = true
		}
		return err
	}
	if s.recorder != nil {
		s.recorder.record(dest)
	}
	s.awaitingScan = false
	return nil
}

func (s *liveRowsSource) Columns() ([]string, error) {
	return s.rows.Columns()
}

func (s *liveRowsSource) ColumnTypes() ([]*sql.ColumnType, error) {
	return s.rows.ColumnTypes()
}

func (s *liveRowsSource) Close() error {
	err := s.rows.Close()
	if err == nil && s.exhausted {
		s.admit()
	}
	s.finish()
	return err
}

func (s *liveRowsSource) Err() error {
	return s.rows.Err()
}

func (s *liveRowsSource) FromCache() bool {
	return false
}

func (s *liveRowsSource) admit() {
	if s.recorder == nil || s.onSuccess == nil || !s.recorder.ready() {
		return
	}
	columns, rows := s.recorder.result()
	s.onSuccess(columns, rows)
	s.onSuccess = nil
}

func (s *liveRowsSource) finish() {
	if s.finished {
		return
	}
	s.finished = true
	if s.onClose != nil {
		s.onClose()
		s.onClose = nil
	}
}

type cachedRowsSource struct {
	result cachedResult
	index  int
}

func (s *cachedRowsSource) Next() bool {
	return s.index < len(s.result.rows)
}

func (s *cachedRowsSource) Scan(dest ...any) error {
	if s.index >= len(s.result.rows) {
		return sql.ErrNoRows
	}
	row := s.result.rows[s.index]
	if len(dest) != len(row) {
		return fmt.Errorf("scan destination count %d does not match row value count %d", len(dest), len(row))
	}
	for i := range dest {
		if err := assignValue(dest[i], row[i]); err != nil {
			return err
		}
	}
	s.index++
	return nil
}

func (s *cachedRowsSource) Columns() ([]string, error) {
	return append([]string(nil), s.result.columns...), nil
}

func (s *cachedRowsSource) ColumnTypes() ([]*sql.ColumnType, error) {
	return nil, nil
}

func (s *cachedRowsSource) Close() error {
	s.index = len(s.result.rows)
	return nil
}

func (s *cachedRowsSource) Err() error {
	return nil
}

func (s *cachedRowsSource) FromCache() bool {
	return true
}

type rowRecorder struct {
	columns  []string
	rows     [][]driver.Value
	maxRows  int
	disabled bool
}

func newRowRecorder(columns []string, maxRows int) *rowRecorder {
	return &rowRecorder{columns: append([]string(nil), columns...), maxRows: maxRows}
}

func (r *rowRecorder) record(dest []any) {
	if r.disabled {
		return
	}
	if len(r.rows) >= r.maxRows {
		r.disabled = true
		return
	}
	row := make([]driver.Value, len(dest))
	for i, value := range dest {
		copied, ok := copyScannedValue(value)
		if !ok {
			r.disabled = true
			return
		}
		row[i] = copied
	}
	r.rows = append(r.rows, row)
}

func (r *rowRecorder) ready() bool {
	return !r.disabled
}

func (r *rowRecorder) result() ([]string, [][]driver.Value) {
	return append([]string(nil), r.columns...), cloneRows(r.rows)
}

func copyScannedValue(value any) (driver.Value, bool) {
	switch v := value.(type) {
	case *string:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *[]byte:
		if v == nil {
			return nil, false
		}
		return append([]byte(nil), (*v)...), true
	case *int:
		if v == nil {
			return nil, false
		}
		return int64(*v), true
	case *int64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *float64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *bool:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *time.Time:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *any:
		if v == nil {
			return nil, false
		}
		return cloneDriverValue(driver.Value(*v)), true
	default:
		return nil, false
	}
}

func assignValue(dest any, value driver.Value) error {
	if scanner, ok := dest.(sql.Scanner); ok {
		return scanner.Scan(value)
	}
	switch d := dest.(type) {
	case *string:
		*d = fmt.Sprint(value)
	case *[]byte:
		switch v := value.(type) {
		case []byte:
			*d = append((*d)[:0], v...)
		default:
			*d = []byte(fmt.Sprint(value))
		}
	case *int:
		i, err := toInt64(value)
		if err != nil {
			return err
		}
		*d = int(i)
	case *int64:
		i, err := toInt64(value)
		if err != nil {
			return err
		}
		*d = i
	case *float64:
		f, err := toFloat64(value)
		if err != nil {
			return err
		}
		*d = f
	case *bool:
		b, ok := value.(bool)
		if !ok {
			return fmt.Errorf("cannot assign %T to *bool", value)
		}
		*d = b
	case *time.Time:
		t, ok := value.(time.Time)
		if !ok {
			return fmt.Errorf("cannot assign %T to *time.Time", value)
		}
		*d = t
	case *any:
		*d = cloneDriverValue(value)
	default:
		return fmt.Errorf("unsupported scan destination %T", dest)
	}
	return nil
}

func toInt64(value driver.Value) (int64, error) {
	switch v := value.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	case []byte:
		return strconv.ParseInt(string(v), 10, 64)
	default:
		return 0, fmt.Errorf("cannot assign %T to integer", value)
	}
}

func toFloat64(value driver.Value) (float64, error) {
	switch v := value.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case string:
		return strconv.ParseFloat(v, 64)
	case []byte:
		return strconv.ParseFloat(string(v), 64)
	default:
		return 0, fmt.Errorf("cannot assign %T to float64", value)
	}
}

// Row is the result of QueryRowContext.
type Row struct {
	rows *Rows
	err  error
}

// Scan copies the first row into dest or returns sql.ErrNoRows.
func (r *Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	return r.rows.Scan(dest...)
}
