package recon

import (
	"context"
	"io"
)

// SliceSource is an in-memory Source backed by a []Record. Primarily used for
// tests and small datasets.
type SliceSource struct {
	records []Record
	pos     int
}

func NewSliceSource(records []Record) *SliceSource {
	return &SliceSource{records: records}
}

func (s *SliceSource) Next(_ context.Context) (Record, error) {
	if s.pos >= len(s.records) {
		return Record{}, io.EOF
	}
	r := s.records[s.pos]
	s.pos++
	return r, nil
}

func (s *SliceSource) Close() error { return nil }
