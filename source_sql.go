package recon

import (
	"context"
	"database/sql"
	"io"
)

// RowMapper converts a live *sql.Rows cursor into a Record. The implementation
// is responsible for calling rows.Scan; the engine calls Next in a loop and
// owns the rows lifecycle via Close.
type RowMapper func(rows *sql.Rows) (Record, error)

// SQLSource wraps a *sql.Rows cursor. The caller supplies the query and a
// RowMapper; the engine drains the cursor during Reconcile.
type SQLSource struct {
	rows   *sql.Rows
	mapper RowMapper
}

func NewSQLSource(rows *sql.Rows, mapper RowMapper) *SQLSource {
	return &SQLSource{rows: rows, mapper: mapper}
}

func (s *SQLSource) Next(_ context.Context) (Record, error) {
	if !s.rows.Next() {
		if err := s.rows.Err(); err != nil {
			return Record{}, err
		}
		return Record{}, io.EOF
	}
	return s.mapper(s.rows)
}

func (s *SQLSource) Close() error { return s.rows.Close() }
