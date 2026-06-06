package recon_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/nischalpatel/recon"
)

// --- test helpers ---

var testCtx = context.Background()

// fixed base date used throughout tests.
var baseDate = time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)

// r builds a Record. kv pairs populate Attrs.
func r(id string, units int64, scale uint8, currency string, kv ...string) recon.Record {
	rec := recon.Record{
		ID:     id,
		Amount: recon.Amount{Units: units, Scale: scale, Currency: currency},
		Date:   baseDate,
	}
	if len(kv) > 0 {
		rec.Attrs = make(map[string]string, len(kv)/2)
		for i := 0; i+1 < len(kv); i += 2 {
			rec.Attrs[kv[i]] = kv[i+1]
		}
	}
	return rec
}

// rAt is like r but with a custom date.
func rAt(id string, units int64, scale uint8, currency string, date time.Time, kv ...string) recon.Record {
	rec := r(id, units, scale, currency, kv...)
	rec.Date = date
	return rec
}

func sliceSrc(recs ...recon.Record) *recon.SliceSource {
	return recon.NewSliceSource(recs)
}

// keyByRef is a WithKey option that uses Attrs["ref"] as the match key.
var keyByRef = recon.WithKey(func(rec recon.Record) recon.Key {
	return recon.Key(rec.Attrs["ref"])
})

// seqSource yields a fixed sequence of records and errors, then EOF.
type seqSource struct {
	items []seqItem
	pos   int
}

type seqItem struct {
	rec recon.Record
	err error
}

func goodRow(rec recon.Record) seqItem { return seqItem{rec: rec} }
func badRow(err error) seqItem         { return seqItem{err: err} }

func newSeqSrc(items ...seqItem) *seqSource { return &seqSource{items: items} }

func (s *seqSource) Next(_ context.Context) (recon.Record, error) {
	if s.pos >= len(s.items) {
		return recon.Record{}, io.EOF
	}
	item := s.items[s.pos]
	s.pos++
	if item.err != nil {
		return recon.Record{}, item.err
	}
	return item.rec, nil
}
func (s *seqSource) Close() error { return nil }

// closeErrSource wraps a Source and returns a fixed error from Close.
type closeErrSource struct {
	inner    recon.Source
	closeErr error
}

func (s *closeErrSource) Next(ctx context.Context) (recon.Record, error) { return s.inner.Next(ctx) }
func (s *closeErrSource) Close() error                                    { return s.closeErr }

// countBreaks returns how many breaks in result have the given reason.
func countBreaks(result recon.Result, reason recon.BreakReason) int {
	n := 0
	for _, b := range result.Breaks {
		if b.Reason == reason {
			n++
		}
	}
	return n
}

// =============================================================================
// Reconcile tests
// =============================================================================

func TestReconcile_ExactMatch(t *testing.T) {
	s1 := r("S1", 10000, 2, "INR", "ref", "INV-001")
	t1 := r("T1", 10000, 2, "INR", "ref", "INV-001")

	result, err := recon.New(keyByRef).Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 1 {
		t.Fatalf("want 1 match, got %d", len(result.Matched))
	}
	if !result.Matched[0].Exact {
		t.Error("want Exact=true for identical records")
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcile_NoKeyRecords(t *testing.T) {
	// Records missing the "ref" attr get empty key → always MissingCounterparty.
	s1 := r("S1", 10000, 2, "INR") // no ref
	t1 := r("T1", 10000, 2, "INR") // no ref

	result, err := recon.New(keyByRef).Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want 0 matches, got %d", len(result.Matched))
	}
	if n := countBreaks(result, recon.ReasonMissingCounterparty); n != 2 {
		t.Errorf("want 2 MissingCounterparty breaks, got %d", n)
	}
}

func TestReconcile_AmountTolerance(t *testing.T) {
	tol := recon.Amount{Units: 100, Scale: 2} // ±1.00 in minor units

	tests := []struct {
		name      string
		srcUnits  int64
		tgtUnits  int64
		wantMatch bool
		wantExact bool
	}{
		{"exact", 10000, 10000, true, true},
		{"within tolerance", 10000, 10050, true, false},
		{"at tolerance boundary", 10000, 10100, true, false},
		{"one over tolerance", 10000, 10101, false, false},
	}

	m := recon.New(keyByRef, recon.WithAmountTolerance(tol))

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := sliceSrc(r("S", tc.srcUnits, 2, "INR", "ref", "X"))
			tgt := sliceSrc(r("T", tc.tgtUnits, 2, "INR", "ref", "X"))

			result, err := m.Reconcile(testCtx, src, tgt)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantMatch {
				if len(result.Matched) != 1 {
					t.Fatalf("want 1 match, got breaks: %v", result.Breaks)
				}
				if result.Matched[0].Exact != tc.wantExact {
					t.Errorf("Exact = %v, want %v", result.Matched[0].Exact, tc.wantExact)
				}
			} else {
				if len(result.Matched) != 0 {
					t.Errorf("want no match, got %d matches", len(result.Matched))
				}
				if n := countBreaks(result, recon.ReasonAmountMismatch); n != 2 {
					t.Errorf("want 2 AmountMismatch breaks, got %d", n)
				}
			}
		})
	}
}

func TestReconcile_DateWindow(t *testing.T) {
	d0 := baseDate
	d1 := baseDate.Add(12 * time.Hour)
	d2 := baseDate.Add(25 * time.Hour)

	m := recon.New(keyByRef, recon.WithDateWindow(24*time.Hour))

	t.Run("within window", func(t *testing.T) {
		src := sliceSrc(rAt("S", 1000, 2, "INR", d0, "ref", "X"))
		tgt := sliceSrc(rAt("T", 1000, 2, "INR", d1, "ref", "X"))
		result, err := m.Reconcile(testCtx, src, tgt)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 1 {
			t.Fatalf("want match, got breaks: %v", result.Breaks)
		}
		if result.Matched[0].Exact {
			t.Error("want Exact=false when dates differ within window")
		}
	})

	t.Run("outside window", func(t *testing.T) {
		src := sliceSrc(rAt("S", 1000, 2, "INR", d0, "ref", "X"))
		tgt := sliceSrc(rAt("T", 1000, 2, "INR", d2, "ref", "X"))
		result, err := m.Reconcile(testCtx, src, tgt)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 0 {
			t.Errorf("want no match outside window, got %d matches", len(result.Matched))
		}
		if n := countBreaks(result, recon.ReasonOutOfDateWindow); n != 2 {
			t.Errorf("want 2 OutOfDateWindow breaks, got %d", n)
		}
	})
}

func TestReconcile_CurrencyMismatch(t *testing.T) {
	src := sliceSrc(r("S1", 10000, 2, "INR", "ref", "X"))
	tgt := sliceSrc(r("T1", 10000, 2, "USD", "ref", "X"))

	result, err := recon.New(keyByRef).Reconcile(testCtx, src, tgt)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want no match across currencies, got %d", len(result.Matched))
	}
	if n := countBreaks(result, recon.ReasonCurrencyMismatch); n != 2 {
		t.Errorf("want 2 CurrencyMismatch breaks, got %d", n)
	}
}

func TestReconcile_ScaleMismatch(t *testing.T) {
	src := sliceSrc(r("S1", 10000, 2, "INR", "ref", "X"))
	tgt := sliceSrc(r("T1", 10000, 3, "INR", "ref", "X")) // different scale

	result, err := recon.New(keyByRef).Reconcile(testCtx, src, tgt)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want no match across scales, got %d", len(result.Matched))
	}
	if n := countBreaks(result, recon.ReasonScaleMismatch); n != 2 {
		t.Errorf("want 2 ScaleMismatch breaks, got %d", n)
	}
}

func TestReconcile_Duplicate(t *testing.T) {
	// Two source records share key "X". Both become Duplicate breaks; the
	// target record with key "X" becomes MissingCounterparty.
	s1 := r("S1", 10000, 2, "INR", "ref", "X")
	s2 := r("S2", 10000, 2, "INR", "ref", "X") // same key
	t1 := r("T1", 10000, 2, "INR", "ref", "X")

	result, err := recon.New(keyByRef).Reconcile(testCtx, sliceSrc(s1, s2), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want 0 matches, got %d", len(result.Matched))
	}
	if n := countBreaks(result, recon.ReasonDuplicate); n != 2 {
		t.Errorf("want 2 Duplicate breaks, got %d", n)
	}
	if n := countBreaks(result, recon.ReasonMissingCounterparty); n != 1 {
		t.Errorf("want 1 MissingCounterparty break for orphaned target, got %d", n)
	}
}

func TestReconcile_ManualPairs(t *testing.T) {
	// S1 has key "AAA", T1 has key "BBB" — they would not match by key.
	// A manual pair forces them together.
	s1 := r("S1", 10000, 2, "INR", "ref", "AAA")
	t1 := r("T1", 10000, 2, "INR", "ref", "BBB")

	m := recon.New(
		keyByRef,
		recon.WithManualMatches([]recon.ManualPair{{SourceID: "S1", TargetID: "T1"}}),
	)
	result, err := m.Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 1 {
		t.Fatalf("want 1 match, got %d", len(result.Matched))
	}
	if result.Matched[0].Source.ID != "S1" || result.Matched[0].Target.ID != "T1" {
		t.Errorf("wrong pair: %s/%s", result.Matched[0].Source.ID, result.Matched[0].Target.ID)
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcile_Grouping(t *testing.T) {
	// Three source payments (grouped by invoice) match one target invoice.
	s1 := r("S1", 3000, 2, "INR", "ref", "PAY-1", "inv", "INV-42")
	s2 := r("S2", 5000, 2, "INR", "ref", "PAY-2", "inv", "INV-42")
	s3 := r("S3", 2000, 2, "INR", "ref", "PAY-3", "inv", "INV-42")
	t1 := r("T1", 10000, 2, "INR", "ref", "INV-42")

	m := recon.New(
		keyByRef,
		recon.WithGrouping(
			recon.SideSource,
			func(rec recon.Record) recon.Key { return recon.Key(rec.Attrs["inv"]) },
			recon.DefaultSumFunc,
		),
	)

	result, err := m.Reconcile(testCtx, sliceSrc(s1, s2, s3), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want 0 one-to-one matches, got %d", len(result.Matched))
	}
	if len(result.Groups) != 1 {
		t.Fatalf("want 1 group match, got %d", len(result.Groups))
	}
	gm := result.Groups[0]
	if gm.Single.ID != "T1" {
		t.Errorf("single = %s, want T1", gm.Single.ID)
	}
	if len(gm.Members) != 3 {
		t.Errorf("want 3 members, got %d", len(gm.Members))
	}
	if gm.Residual.Units != 0 {
		t.Errorf("want zero residual, got %d", gm.Residual.Units)
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcile_Grouping_PartialFill(t *testing.T) {
	// Group sum (8000) != single amount (10000) → PartialFill.
	s1 := r("S1", 3000, 2, "INR", "ref", "PAY-1", "inv", "INV-42")
	s2 := r("S2", 5000, 2, "INR", "ref", "PAY-2", "inv", "INV-42")
	t1 := r("T1", 10000, 2, "INR", "ref", "INV-42")

	m := recon.New(
		keyByRef,
		recon.WithGrouping(
			recon.SideSource,
			func(rec recon.Record) recon.Key { return recon.Key(rec.Attrs["inv"]) },
			recon.DefaultSumFunc,
		),
	)

	result, err := m.Reconcile(testCtx, sliceSrc(s1, s2), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Groups) != 0 {
		t.Errorf("want 0 group matches, got %d", len(result.Groups))
	}
	if n := countBreaks(result, recon.ReasonPartialFill); n != 3 {
		t.Errorf("want 3 PartialFill breaks (2 members + 1 single), got %d", n)
	}
}

func TestReconcile_SignFlip(t *testing.T) {
	// Source records have negative amounts (debits). Target has positive.
	s1 := r("S1", -10000, 2, "INR", "ref", "X")
	t1 := r("T1", 10000, 2, "INR", "ref", "X")

	t.Run("without flip: no match", func(t *testing.T) {
		result, err := recon.New(keyByRef).Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 0 {
			t.Errorf("want 0 matches without flip, got %d", len(result.Matched))
		}
	})

	t.Run("with flip: match", func(t *testing.T) {
		m := recon.New(keyByRef, recon.WithSignFlip(recon.SideSource))
		result, err := m.Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 1 {
			t.Errorf("want 1 match with flip, got %d", len(result.Matched))
		}
	})
}

func TestReconcile_SignFlipFn(t *testing.T) {
	// Source has mixed debits (-) and credits (+). Only debits need flipping.
	debit := r("S1", -10000, 2, "INR", "ref", "X", "type", "DR")
	credit := r("S2", 5000, 2, "INR", "ref", "Y", "type", "CR")
	t1 := r("T1", 10000, 2, "INR", "ref", "X")
	t2 := r("T2", 5000, 2, "INR", "ref", "Y")

	m := recon.New(
		keyByRef,
		recon.WithSignFlipFn(recon.SideSource, func(rec recon.Record) bool {
			return rec.Attrs["type"] == "DR"
		}),
	)

	result, err := m.Reconcile(testCtx, sliceSrc(debit, credit), sliceSrc(t1, t2))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 2 {
		t.Errorf("want 2 matches, got %d: breaks=%v", len(result.Matched), result.Breaks)
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcile_OnRowError_Abort(t *testing.T) {
	// Without a handler, any source error aborts the run.
	parseErr := errors.New("bad amount field")
	s1 := r("S1", 10000, 2, "INR", "ref", "X")

	src := newSeqSrc(goodRow(s1), badRow(parseErr))
	tgt := sliceSrc(r("T1", 10000, 2, "INR", "ref", "X"))

	_, err := recon.New(keyByRef).Reconcile(testCtx, src, tgt)
	if err == nil {
		t.Fatal("want error on row error without handler, got nil")
	}
}

func TestReconcile_OnRowError_Skip(t *testing.T) {
	// With a handler, bad rows are skipped; the rest reconciles normally.
	parseErr := errors.New("bad amount field")
	s1 := r("S1", 10000, 2, "INR", "ref", "X")
	s2 := r("S2", 5000, 2, "INR", "ref", "Y")
	t1 := r("T1", 10000, 2, "INR", "ref", "X")
	t2 := r("T2", 5000, 2, "INR", "ref", "Y")

	// Bad row injected between S1 and S2.
	src := newSeqSrc(goodRow(s1), badRow(parseErr), goodRow(s2))
	tgt := sliceSrc(t1, t2)

	var skipped int
	m := recon.New(keyByRef, recon.WithOnRowError(func(_ recon.Side, _ error) {
		skipped++
	}))

	result, err := m.Reconcile(testCtx, src, tgt)
	if err != nil {
		t.Fatalf("unexpected abort: %v", err)
	}
	if skipped != 1 {
		t.Errorf("want 1 skipped row, got %d", skipped)
	}
	if len(result.Matched) != 2 {
		t.Errorf("want 2 matches after skip, got %d", len(result.Matched))
	}
}

func TestReconcile_DateNormalizer(t *testing.T) {
	ist := time.FixedZone("IST", int((5*time.Hour + 30*time.Minute).Seconds()))

	// Both represent 2024-01-15, but in different timezones.
	// Raw diff is 13 hours — outside a 12-hour window.
	bankDate   := time.Date(2024, 1, 15, 23, 30, 0, 0, ist)   // 18:00 UTC
	ledgerDate := time.Date(2024, 1, 15, 5, 0, 0, 0, time.UTC) // 05:00 UTC

	s1 := rAt("S1", 10000, 2, "INR", bankDate, "ref", "X")
	t1 := rAt("T1", 10000, 2, "INR", ledgerDate, "ref", "X")

	t.Run("without normalizer: no match", func(t *testing.T) {
		m := recon.New(keyByRef, recon.WithDateWindow(12*time.Hour))
		result, err := m.Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 0 {
			t.Errorf("want 0 matches without normalizer, got %d", len(result.Matched))
		}
	})

	t.Run("UTCDate normalizer: match", func(t *testing.T) {
		m := recon.New(
			keyByRef,
			recon.WithDateWindow(12*time.Hour),
			recon.WithDateNormalizer(recon.UTCDate()),
		)
		result, err := m.Reconcile(testCtx, sliceSrc(s1), sliceSrc(t1))
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Matched) != 1 {
			t.Fatalf("want 1 match with UTCDate, got %d; breaks=%v", len(result.Matched), result.Breaks)
		}
		// Both normalize to midnight UTC → exactly equal → Exact=true.
		if !result.Matched[0].Exact {
			t.Error("want Exact=true after date normalization to same midnight")
		}
	})
}

func TestReconcile_CloseError(t *testing.T) {
	// A Close() error should be surfaced when no earlier error occurred.
	closeErr := errors.New("db cursor close failed")

	s1 := r("S1", 10000, 2, "INR", "ref", "X")
	t1 := r("T1", 10000, 2, "INR", "ref", "X")

	errSrc := &closeErrSource{inner: sliceSrc(s1), closeErr: closeErr}

	_, err := recon.New(keyByRef).Reconcile(testCtx, errSrc, sliceSrc(t1))
	if !errors.Is(err, closeErr) {
		t.Errorf("want closeErr, got %v", err)
	}
}

// =============================================================================
// ReconcileSorted tests
// =============================================================================

func TestReconcileSorted_AllMatch(t *testing.T) {
	// Sources sorted by ref key.
	s1 := r("S1", 10000, 2, "INR", "ref", "A")
	s2 := r("S2", 5000, 2, "INR", "ref", "B")
	t1 := r("T1", 10000, 2, "INR", "ref", "A")
	t2 := r("T2", 5000, 2, "INR", "ref", "B")

	result, err := recon.New(keyByRef).ReconcileSorted(testCtx, sliceSrc(s1, s2), sliceSrc(t1, t2))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 2 {
		t.Errorf("want 2 matches, got %d", len(result.Matched))
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcileSorted_Unmatched(t *testing.T) {
	// "B" exists only on source; "C" only on target.
	s1 := r("S1", 1000, 2, "INR", "ref", "A")
	s2 := r("S2", 2000, 2, "INR", "ref", "B")
	t1 := r("T1", 1000, 2, "INR", "ref", "A")
	t2 := r("T2", 3000, 2, "INR", "ref", "C")

	result, err := recon.New(keyByRef).ReconcileSorted(testCtx, sliceSrc(s1, s2), sliceSrc(t1, t2))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 1 {
		t.Errorf("want 1 match, got %d", len(result.Matched))
	}
	if len(result.Breaks) != 2 {
		t.Errorf("want 2 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcileSorted_NearMiss_ImmediateBreak(t *testing.T) {
	// Keys match but amount mismatch → break emitted during the merge pass,
	// not deferred to classify. Result is the same as Reconcile.
	s1 := r("S1", 1000, 2, "INR", "ref", "X")
	t1 := r("T1", 9000, 2, "INR", "ref", "X")

	result, err := recon.New(keyByRef).ReconcileSorted(testCtx, sliceSrc(s1), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 0 {
		t.Errorf("want 0 matches, got %d", len(result.Matched))
	}
	if n := countBreaks(result, recon.ReasonAmountMismatch); n != 2 {
		t.Errorf("want 2 AmountMismatch breaks, got %d", n)
	}
}

func TestReconcileSorted_CurrencyMismatch(t *testing.T) {
	s1 := r("S1", 10000, 2, "INR", "ref", "X")
	t1 := r("T1", 10000, 2, "USD", "ref", "X")

	result, err := recon.New(keyByRef).ReconcileSorted(testCtx, sliceSrc(s1), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if n := countBreaks(result, recon.ReasonCurrencyMismatch); n != 2 {
		t.Errorf("want 2 CurrencyMismatch breaks, got %d", n)
	}
}

func TestReconcileSorted_WithGrouping(t *testing.T) {
	// Sorted by primary key (ref). Group members have different primary keys
	// so they pass through the merge join into the unmatched pool, then the
	// grouping pass collects them.
	s1 := r("S1", 3000, 2, "INR", "ref", "PAY-1", "inv", "INV-42")
	s2 := r("S2", 7000, 2, "INR", "ref", "PAY-2", "inv", "INV-42")
	t1 := r("T1", 10000, 2, "INR", "ref", "INV-42")

	m := recon.New(
		keyByRef,
		recon.WithGrouping(
			recon.SideSource,
			func(rec recon.Record) recon.Key { return recon.Key(rec.Attrs["inv"]) },
			recon.DefaultSumFunc,
		),
	)

	result, err := m.ReconcileSorted(testCtx, sliceSrc(s1, s2), sliceSrc(t1))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Groups) != 1 {
		t.Fatalf("want 1 group match, got %d", len(result.Groups))
	}
	if len(result.Groups[0].Members) != 2 {
		t.Errorf("want 2 members, got %d", len(result.Groups[0].Members))
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}

func TestReconcileSorted_CloseError(t *testing.T) {
	closeErr := errors.New("cursor close error")
	s1 := r("S1", 10000, 2, "INR", "ref", "X")
	t1 := r("T1", 10000, 2, "INR", "ref", "X")

	errSrc := &closeErrSource{inner: sliceSrc(s1), closeErr: closeErr}
	_, err := recon.New(keyByRef).ReconcileSorted(testCtx, errSrc, sliceSrc(t1))
	if !errors.Is(err, closeErr) {
		t.Errorf("want closeErr, got %v", err)
	}
}

// =============================================================================
// CSVSource tests
// =============================================================================

func TestCSVSource_Basic(t *testing.T) {
	const data = `id,units,date,ref
B001,10000,2024-01-15T00:00:00Z,INV-42
B002,25050,2024-01-16T00:00:00Z,INV-43
`
	src, err := recon.NewCSVSource(strings.NewReader(data), recon.CSVColumnMap{
		ID:         "id",
		Units:      "units",
		FixedScale: 2,
		Date:       "date",
		Attrs:      []string{"ref"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	rec1, err := src.Next(testCtx)
	if err != nil {
		t.Fatal(err)
	}
	if rec1.ID != "B001" {
		t.Errorf("ID = %q, want B001", rec1.ID)
	}
	if rec1.Amount.Units != 10000 || rec1.Amount.Scale != 2 {
		t.Errorf("Amount = %v, want {10000 2}", rec1.Amount)
	}
	if rec1.Attrs["ref"] != "INV-42" {
		t.Errorf("ref = %q, want INV-42", rec1.Attrs["ref"])
	}

	rec2, err := src.Next(testCtx)
	if err != nil {
		t.Fatal(err)
	}
	if rec2.ID != "B002" {
		t.Errorf("ID = %q, want B002", rec2.ID)
	}

	if _, err = src.Next(testCtx); err != io.EOF {
		t.Errorf("want EOF after last row, got %v", err)
	}
}

func TestCSVSource_ScaleColumn(t *testing.T) {
	const data = `id,units,scale,date
R001,5000,4,2024-01-15T00:00:00Z
`
	src, err := recon.NewCSVSource(strings.NewReader(data), recon.CSVColumnMap{
		ID:    "id",
		Units: "units",
		Scale: "scale",
		Date:  "date",
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := src.Next(testCtx)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Amount.Scale != 4 {
		t.Errorf("Scale = %d, want 4", rec.Amount.Scale)
	}
}

func TestCSVSource_CustomDateLayout(t *testing.T) {
	const data = `id,units,date
R001,1000,2024-01-15
`
	src, err := recon.NewCSVSource(strings.NewReader(data), recon.CSVColumnMap{
		ID:         "id",
		Units:      "units",
		FixedScale: 2,
		Date:       "date",
		DateLayout: "2006-01-02",
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := src.Next(testCtx)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)
	if !rec.Date.Equal(want) {
		t.Errorf("Date = %v, want %v", rec.Date, want)
	}
}

func TestCSVSource_IntegrationWithReconcile(t *testing.T) {
	const bankCSV = `id,units,date,ref
B001,10000,2024-01-15T00:00:00Z,INV-42
B002,25000,2024-01-16T00:00:00Z,INV-43
`
	const ledgerCSV = `entry,units,date,ref
L001,10000,2024-01-15T00:00:00Z,INV-42
L002,25000,2024-01-16T00:00:00Z,INV-43
`
	colMap := recon.CSVColumnMap{
		ID:            "id",
		Units:         "units",
		FixedScale:    2,
		Date:          "date",
		FixedCurrency: "INR",
		Attrs:         []string{"ref"},
	}
	bankSrc, err := recon.NewCSVSource(strings.NewReader(bankCSV), colMap)
	if err != nil {
		t.Fatal(err)
	}

	ledgerColMap := colMap
	ledgerColMap.ID = "entry"
	ledgerSrc, err := recon.NewCSVSource(strings.NewReader(ledgerCSV), ledgerColMap)
	if err != nil {
		t.Fatal(err)
	}

	m := recon.New(recon.WithKey(func(rec recon.Record) recon.Key {
		return recon.Key(rec.Attrs["ref"])
	}))

	result, err := m.Reconcile(testCtx, bankSrc, ledgerSrc)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Matched) != 2 {
		t.Errorf("want 2 matches, got %d", len(result.Matched))
	}
	if len(result.Breaks) != 0 {
		t.Errorf("want 0 breaks, got %d", len(result.Breaks))
	}
}
