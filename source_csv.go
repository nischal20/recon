package recon

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"time"
)

// CSVColumnMap maps CSV header names to Record fields.
type CSVColumnMap struct {
	ID            string   // column name for Record.ID
	Units         string   // column name for Amount.Units (int64, minor units)
	Scale         string   // column name for Amount.Scale; omit when FixedScale is set
	FixedScale    uint8    // used when all rows share one scale and Scale column is absent
	Currency      string   // column name for Amount.Currency; omit when FixedCurrency is set
	FixedCurrency string   // ISO 4217 code applied to every row when all rows share one currency
	Date          string   // column name for Record.Date
	DateLayout    string   // time.Parse layout; defaults to time.RFC3339
	Attrs         []string // additional columns copied into Record.Attrs verbatim
}

// CSVSource streams records from any io.Reader that contains RFC-4180 CSV.
// Callers typically pass an S3-object body or an os.File; Close is forwarded
// to the reader if it also implements io.Closer.
type CSVSource struct {
	r      *csv.Reader
	colMap CSVColumnMap
	header map[string]int
	closer io.Closer
}

func NewCSVSource(r io.Reader, colMap CSVColumnMap) (*CSVSource, error) {
	cr := csv.NewReader(r)
	rawHeader, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("recon/csv: read header: %w", err)
	}
	idx := make(map[string]int, len(rawHeader))
	for i, h := range rawHeader {
		idx[h] = i
	}
	cs := &CSVSource{r: cr, colMap: colMap, header: idx}
	if c, ok := r.(io.Closer); ok {
		cs.closer = c
	}
	return cs, nil
}

func (s *CSVSource) Next(_ context.Context) (Record, error) {
	row, err := s.r.Read()
	if err != nil {
		return Record{}, err // io.EOF propagates naturally
	}
	col := func(name string) string {
		i, ok := s.header[name]
		if !ok || i >= len(row) {
			return ""
		}
		return row[i]
	}

	units, err := strconv.ParseInt(col(s.colMap.Units), 10, 64)
	if err != nil {
		return Record{}, fmt.Errorf("recon/csv: parse units %q: %w", col(s.colMap.Units), err)
	}

	scale := s.colMap.FixedScale
	if s.colMap.Scale != "" {
		v, err := strconv.ParseUint(col(s.colMap.Scale), 10, 8)
		if err != nil {
			return Record{}, fmt.Errorf("recon/csv: parse scale %q: %w", col(s.colMap.Scale), err)
		}
		scale = uint8(v)
	}

	currency := s.colMap.FixedCurrency
	if s.colMap.Currency != "" {
		currency = col(s.colMap.Currency)
	}

	layout := s.colMap.DateLayout
	if layout == "" {
		layout = time.RFC3339
	}
	date, err := time.Parse(layout, col(s.colMap.Date))
	if err != nil {
		return Record{}, fmt.Errorf("recon/csv: parse date %q: %w", col(s.colMap.Date), err)
	}

	attrs := make(map[string]string, len(s.colMap.Attrs))
	for _, a := range s.colMap.Attrs {
		attrs[a] = col(a)
	}

	return Record{
		ID:     col(s.colMap.ID),
		Amount: Amount{Units: units, Scale: scale, Currency: currency},
		Date:   date,
		Attrs:  attrs,
	}, nil
}

func (s *CSVSource) Close() error {
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}
