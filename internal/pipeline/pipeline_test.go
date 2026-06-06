package pipeline_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/nischalpatel/recon/internal/core"
	"github.com/nischalpatel/recon/internal/pipeline"
)

// --- helpers ---

func amt(units int64, scale uint8, currency string) core.Amount {
	return core.Amount{Units: units, Scale: scale, Currency: currency}
}

func rec(id string, a core.Amount, date time.Time, ref string) core.Record {
	return core.Record{
		ID:     id,
		Amount: a,
		Date:   date,
		Attrs:  map[string]string{"ref": ref},
	}
}

var baseDate = time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)

func keyRef(r core.Record) core.Key { return core.Key(r.Attrs["ref"]) }

// sliceSrc returns a Source backed by a []Record.
type sliceSrc struct {
	recs []core.Record
	pos  int
}

func newSrc(recs ...core.Record) *sliceSrc { return &sliceSrc{recs: recs} }

func (s *sliceSrc) Next(_ context.Context) (core.Record, error) {
	if s.pos >= len(s.recs) {
		return core.Record{}, io.EOF
	}
	r := s.recs[s.pos]
	s.pos++
	return r, nil
}
func (s *sliceSrc) Close() error { return nil }

// errSrc yields records and, at errPos, injects an error.
type errSrc struct {
	recs   []core.Record
	errPos int
	injErr error
	pos    int // position counting injected error as a slot
}

func (s *errSrc) Next(_ context.Context) (core.Record, error) {
	if s.pos == s.errPos {
		s.pos++
		return core.Record{}, s.injErr
	}
	recIdx := s.pos
	if s.pos > s.errPos {
		recIdx--
	}
	s.pos++
	if recIdx >= len(s.recs) {
		return core.Record{}, io.EOF
	}
	return s.recs[recIdx], nil
}
func (s *errSrc) Close() error { return nil }

var testOpts = pipeline.Opts{
	KeyFn: keyRef,
}

// --- AmountWithinTol ---

func TestAmountWithinTol(t *testing.T) {
	inr := func(u int64) core.Amount { return amt(u, 2, "INR") }
	usd := func(u int64) core.Amount { return amt(u, 2, "USD") }

	tests := []struct {
		name            string
		a, b, tol       core.Amount
		wantOK          bool
		wantScale       bool
		wantCurrency    bool
	}{
		{"exact match", inr(1000), inr(1000), inr(0), true, false, false},
		{"within tol", inr(1000), inr(1050), inr(100), true, false, false},
		{"at tol boundary", inr(1000), inr(1100), inr(100), true, false, false},
		{"over tol", inr(1000), inr(1101), inr(100), false, false, false},
		{"scale mismatch", amt(1000, 2, "INR"), amt(1000, 3, "INR"), inr(0), false, true, false},
		{"currency mismatch", inr(1000), usd(1000), inr(0), false, false, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ok, scale, currency := pipeline.AmountWithinTol(tc.a, tc.b, tc.tol)
			if ok != tc.wantOK {
				t.Errorf("ok = %v, want %v", ok, tc.wantOK)
			}
			if scale != tc.wantScale {
				t.Errorf("scaleMismatch = %v, want %v", scale, tc.wantScale)
			}
			if currency != tc.wantCurrency {
				t.Errorf("currencyMismatch = %v, want %v", currency, tc.wantCurrency)
			}
		})
	}
}

// --- DateWithinWindow ---

func TestDateWithinWindow(t *testing.T) {
	d0 := baseDate
	d1 := baseDate.Add(12 * time.Hour)
	d2 := baseDate.Add(25 * time.Hour)

	tests := []struct {
		name   string
		a, b   time.Time
		window time.Duration
		want   bool
	}{
		{"zero window always true", d0, d2, 0, true},
		{"within window", d0, d1, 24 * time.Hour, true},
		{"at window boundary", d0, d1, 12 * time.Hour, true},
		{"outside window", d0, d2, 24 * time.Hour, false},
		{"reversed order same result", d2, d0, 24 * time.Hour, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := pipeline.DateWithinWindow(tc.a, tc.b, tc.window); got != tc.want {
				t.Errorf("DateWithinWindow = %v, want %v", got, tc.want)
			}
		})
	}
}

// --- Load ---

func TestLoad_Basic(t *testing.T) {
	r1 := rec("S1", amt(1000, 2, "INR"), baseDate, "REF-1")
	r2 := rec("S2", amt(2000, 2, "INR"), baseDate, "REF-2")

	pool, keyIdx, breaks, err := pipeline.Load(context.Background(), newSrc(r1, r2), core.SideSource, testOpts)
	if err != nil {
		t.Fatal(err)
	}
	if len(breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(breaks))
	}
	if len(pool) != 2 {
		t.Errorf("want pool size 2, got %d", len(pool))
	}
	if keyIdx["REF-1"] != "S1" || keyIdx["REF-2"] != "S2" {
		t.Errorf("keyIdx wrong: %v", keyIdx)
	}
}

func TestLoad_DuplicateKey(t *testing.T) {
	r1 := rec("S1", amt(1000, 2, "INR"), baseDate, "REF-X")
	r2 := rec("S2", amt(2000, 2, "INR"), baseDate, "REF-X") // same key

	pool, keyIdx, breaks, err := pipeline.Load(context.Background(), newSrc(r1, r2), core.SideSource, testOpts)
	if err != nil {
		t.Fatal(err)
	}

	// Both records should be surfaced as Duplicate breaks and removed from pool.
	if len(breaks) != 2 {
		t.Fatalf("want 2 Duplicate breaks, got %d", len(breaks))
	}
	for _, b := range breaks {
		if b.Reason != core.ReasonDuplicate {
			t.Errorf("break reason = %v, want Duplicate", b.Reason)
		}
	}
	if len(pool) != 0 {
		t.Errorf("want empty pool after duplicate removal, got %d", len(pool))
	}
	if _, ok := keyIdx["REF-X"]; ok {
		t.Error("duplicate key should be removed from keyIdx")
	}
}

func TestLoad_OnRowError_Abort(t *testing.T) {
	r1 := rec("S1", amt(1000, 2, "INR"), baseDate, "REF-1")
	injected := &errSrc{recs: []core.Record{r1}, errPos: 1, injErr: io.ErrUnexpectedEOF}

	_, _, _, err := pipeline.Load(context.Background(), injected, core.SideSource, testOpts)
	if err == nil {
		t.Fatal("want error when no OnRowError handler, got nil")
	}
}

func TestLoad_OnRowError_Skip(t *testing.T) {
	r1 := rec("S1", amt(1000, 2, "INR"), baseDate, "REF-1")
	r2 := rec("S2", amt(2000, 2, "INR"), baseDate, "REF-2")
	injected := &errSrc{recs: []core.Record{r1, r2}, errPos: 1, injErr: io.ErrUnexpectedEOF}

	var errCount int
	opts := pipeline.Opts{
		KeyFn: keyRef,
		OnRowError: func(_ core.Side, _ error) { errCount++ },
	}

	pool, _, breaks, err := pipeline.Load(context.Background(), injected, core.SideSource, opts)
	if err != nil {
		t.Fatalf("unexpected abort: %v", err)
	}
	if errCount != 1 {
		t.Errorf("want 1 error callback, got %d", errCount)
	}
	if len(breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(breaks))
	}
	// Only S1 and S2 should be loaded; injected error row is skipped.
	if len(pool) != 2 {
		t.Errorf("want 2 records loaded, got %d", len(pool))
	}
}

func TestLoad_SignFlip(t *testing.T) {
	r := rec("S1", amt(-1000, 2, "INR"), baseDate, "REF-1")

	opts := pipeline.Opts{
		KeyFn:     keyRef,
		SrcFlipFn: func(_ core.Record) bool { return true },
	}

	pool, _, _, err := pipeline.Load(context.Background(), newSrc(r), core.SideSource, opts)
	if err != nil {
		t.Fatal(err)
	}
	if pool["S1"].Amount.Units != 1000 {
		t.Errorf("after flip, want Units=1000, got %d", pool["S1"].Amount.Units)
	}
}

func TestLoad_DateNorm(t *testing.T) {
	ts := time.Date(2024, 1, 15, 18, 30, 0, 0, time.FixedZone("IST", 19800))
	r := rec("S1", amt(1000, 2, "INR"), ts, "REF-1")

	wantDate := time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)
	opts := pipeline.Opts{
		KeyFn:    keyRef,
		DateNorm: func(t time.Time) time.Time { y, m, d := t.UTC().Date(); return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) },
	}

	pool, _, _, err := pipeline.Load(context.Background(), newSrc(r), core.SideSource, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !pool["S1"].Date.Equal(wantDate) {
		t.Errorf("normalized date = %v, want %v", pool["S1"].Date, wantDate)
	}
}

// --- MergeJoin ---

func TestMergeJoin_AllMatch(t *testing.T) {
	s1 := rec("S1", amt(1000, 2, "INR"), baseDate, "A")
	s2 := rec("S2", amt(2000, 2, "INR"), baseDate, "B")
	t1 := rec("T1", amt(1000, 2, "INR"), baseDate, "A")
	t2 := rec("T2", amt(2000, 2, "INR"), baseDate, "B")

	matched, breaks, srcPool, _, tgtPool, _, err := pipeline.MergeJoin(
		context.Background(), newSrc(s1, s2), newSrc(t1, t2), testOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 2 {
		t.Errorf("want 2 matches, got %d", len(matched))
	}
	if len(breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(breaks))
	}
	if len(srcPool)+len(tgtPool) != 0 {
		t.Errorf("want empty pools, got src=%d tgt=%d", len(srcPool), len(tgtPool))
	}
}

func TestMergeJoin_LeftHeavy(t *testing.T) {
	// Source has record with key "C" that has no target counterpart.
	s1 := rec("S1", amt(1000, 2, "INR"), baseDate, "A")
	s2 := rec("S2", amt(500, 2, "INR"), baseDate, "C")
	t1 := rec("T1", amt(1000, 2, "INR"), baseDate, "A")

	matched, _, srcPool, _, _, _, err := pipeline.MergeJoin(
		context.Background(), newSrc(s1, s2), newSrc(t1), testOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 1 {
		t.Errorf("want 1 match, got %d", len(matched))
	}
	if _, ok := srcPool["S2"]; !ok {
		t.Error("unmatched S2 should be in srcPool")
	}
}

func TestMergeJoin_NearMiss_AmountMismatch(t *testing.T) {
	// Same key, amount outside tolerance → immediate AmountMismatch break.
	s1 := rec("S1", amt(1000, 2, "INR"), baseDate, "X")
	t1 := rec("T1", amt(9000, 2, "INR"), baseDate, "X")

	_, breaks, _, _, _, _, err := pipeline.MergeJoin(
		context.Background(), newSrc(s1), newSrc(t1), testOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(breaks) != 2 {
		t.Fatalf("want 2 breaks, got %d", len(breaks))
	}
	for _, b := range breaks {
		if b.Reason != core.ReasonAmountMismatch {
			t.Errorf("reason = %v, want AmountMismatch", b.Reason)
		}
	}
}

func TestMergeJoin_NearMiss_CurrencyMismatch(t *testing.T) {
	s1 := rec("S1", amt(1000, 2, "INR"), baseDate, "X")
	t1 := rec("T1", amt(1000, 2, "USD"), baseDate, "X")

	_, breaks, _, _, _, _, err := pipeline.MergeJoin(
		context.Background(), newSrc(s1), newSrc(t1), testOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(breaks) != 2 {
		t.Fatalf("want 2 breaks, got %d", len(breaks))
	}
	for _, b := range breaks {
		if b.Reason != core.ReasonCurrencyMismatch {
			t.Errorf("reason = %v, want CurrencyMismatch", b.Reason)
		}
	}
}

func TestMergeJoin_NoKeyRecords(t *testing.T) {
	// Records with no key go straight to pool; never matched by merge join.
	s1 := core.Record{ID: "S1", Amount: amt(1000, 2, "INR"), Date: baseDate} // no Attrs → key=""
	t1 := core.Record{ID: "T1", Amount: amt(1000, 2, "INR"), Date: baseDate}

	matched, breaks, srcPool, _, tgtPool, _, err := pipeline.MergeJoin(
		context.Background(), newSrc(s1), newSrc(t1), testOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 0 {
		t.Errorf("want 0 matches for keyless records, got %d", len(matched))
	}
	if len(breaks) != 0 {
		t.Errorf("want 0 breaks from merge, got %d", len(breaks))
	}
	if len(srcPool) != 1 || len(tgtPool) != 1 {
		t.Errorf("keyless records should be buffered: srcPool=%d tgtPool=%d", len(srcPool), len(tgtPool))
	}
}
