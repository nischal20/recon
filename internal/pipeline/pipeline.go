package pipeline

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/nischalpatel/recon/internal/core"
)

// Opts carries the configuration that pipeline functions need, derived from
// the user-facing Matcher config. Using a struct avoids parameter explosion
// as new knobs are added.
type Opts struct {
	KeyFn      core.KeyFunc
	Normalizer func(string) string
	AmountTol  core.Amount
	DateWindow time.Duration
	// DateNorm normalizes Record.Date before comparison and storage.
	// Use to strip time-of-day, force a timezone, etc.
	// nil = no normalization.
	DateNorm func(time.Time) time.Time
	// OnRowError is called for each src.Next() error that is not io.EOF.
	// When set, the bad row is skipped and reconciliation continues.
	// When nil, the first such error aborts the run.
	OnRowError func(side core.Side, err error)
	// SrcFlipFn / TgtFlipFn negate Amount.Units for records where the function
	// returns true. nil means no flip on that side.
	SrcFlipFn func(core.Record) bool
	TgtFlipFn func(core.Record) bool
}

// MergeJoin performs a streaming one-to-one match pass over two Sources that
// yield records in ascending key order (after KeyFunc + RefNormalizer). Matched
// pairs are emitted immediately; only unmatched records accumulate in the
// returned pools, so memory usage is O(unmatched) rather than O(total).
//
// Caller responsibilities:
//   - Pre-sort both sources by the same key space used by KeyFn + Normalizer.
//   - Ensure no duplicate keys within a single source; duplicates produce
//     undefined results (use Load-based Reconcile for duplicate detection).
func MergeJoin(
	ctx context.Context,
	src, tgt core.Source,
	opts Opts,
) (
	matched []core.Match,
	breaks []core.Break,
	srcPool map[string]core.Record,
	srcKeyIdx map[core.Key]string,
	tgtPool map[string]core.Record,
	tgtKeyIdx map[core.Key]string,
	err error,
) {
	srcPool = make(map[string]core.Record)
	tgtPool = make(map[string]core.Record)
	srcKeyIdx = make(map[core.Key]string)
	tgtKeyIdx = make(map[core.Key]string)

	bufferRec := func(pool map[string]core.Record, keyIdx map[core.Key]string, rec core.Record) {
		pool[rec.ID] = rec
		if k := DeriveKey(rec, opts.KeyFn, opts.Normalizer); k != "" {
			keyIdx[k] = rec.ID
		}
	}

	srcRec, srcErr := nextRec(ctx, src, core.SideSource, opts)
	tgtRec, tgtErr := nextRec(ctx, tgt, core.SideTarget, opts)

	for srcErr == nil && tgtErr == nil {
		srcKey := DeriveKey(srcRec, opts.KeyFn, opts.Normalizer)
		tgtKey := DeriveKey(tgtRec, opts.KeyFn, opts.Normalizer)

		switch {
		case srcKey == "":
			bufferRec(srcPool, srcKeyIdx, srcRec)
			srcRec, srcErr = nextRec(ctx, src, core.SideSource, opts)
		case tgtKey == "":
			bufferRec(tgtPool, tgtKeyIdx, tgtRec)
			tgtRec, tgtErr = nextRec(ctx, tgt, core.SideTarget, opts)
		case srcKey == tgtKey:
			amtOK, scaleMismatch, currencyMismatch := AmountWithinTol(srcRec.Amount, tgtRec.Amount, opts.AmountTol)
			switch {
			case scaleMismatch || currencyMismatch:
				reason := core.ReasonScaleMismatch
				if currencyMismatch {
					reason = core.ReasonCurrencyMismatch
				}
				breaks = append(breaks,
					core.Break{Side: core.SideSource, Reason: reason, Record: srcRec},
					core.Break{Side: core.SideTarget, Reason: reason, Record: tgtRec},
				)
			case amtOK && DateWithinWindow(srcRec.Date, tgtRec.Date, opts.DateWindow):
				matched = append(matched, core.Match{
					Source: srcRec,
					Target: tgtRec,
					Exact:  IsExact(srcRec, tgtRec, opts.DateWindow),
				})
			default:
				reason := core.ReasonAmountMismatch
				if amtOK {
					reason = core.ReasonOutOfDateWindow
				}
				breaks = append(breaks,
					core.Break{Side: core.SideSource, Reason: reason, Record: srcRec},
					core.Break{Side: core.SideTarget, Reason: reason, Record: tgtRec},
				)
			}
			srcRec, srcErr = nextRec(ctx, src, core.SideSource, opts)
			tgtRec, tgtErr = nextRec(ctx, tgt, core.SideTarget, opts)
		case srcKey < tgtKey:
			bufferRec(srcPool, srcKeyIdx, srcRec)
			srcRec, srcErr = nextRec(ctx, src, core.SideSource, opts)
		default: // srcKey > tgtKey
			bufferRec(tgtPool, tgtKeyIdx, tgtRec)
			tgtRec, tgtErr = nextRec(ctx, tgt, core.SideTarget, opts)
		}
	}

	if srcErr != nil && srcErr != io.EOF {
		return nil, nil, nil, nil, nil, nil, srcErr
	}
	if tgtErr != nil && tgtErr != io.EOF {
		return nil, nil, nil, nil, nil, nil, tgtErr
	}

	for ; srcErr == nil; srcRec, srcErr = nextRec(ctx, src, core.SideSource, opts) {
		bufferRec(srcPool, srcKeyIdx, srcRec)
	}
	if srcErr != io.EOF {
		return nil, nil, nil, nil, nil, nil, srcErr
	}

	for ; tgtErr == nil; tgtRec, tgtErr = nextRec(ctx, tgt, core.SideTarget, opts) {
		bufferRec(tgtPool, tgtKeyIdx, tgtRec)
	}
	if tgtErr != io.EOF {
		return nil, nil, nil, nil, nil, nil, tgtErr
	}

	return matched, breaks, srcPool, srcKeyIdx, tgtPool, tgtKeyIdx, nil
}

// Load drains src into an ID-keyed pool and builds a primary key index.
// Same-key duplicates are immediately surfaced as ReasonDuplicate breaks.
func Load(
	ctx context.Context,
	src core.Source,
	side core.Side,
	opts Opts,
) (pool map[string]core.Record, keyIdx map[core.Key]string, breaks []core.Break, err error) {
	pool = make(map[string]core.Record)
	keyGroups := make(map[core.Key][]string)

	for {
		rec, nextErr := nextRec(ctx, src, side, opts)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			return nil, nil, nil, nextErr
		}
		pool[rec.ID] = rec
		if k := DeriveKey(rec, opts.KeyFn, opts.Normalizer); k != "" {
			keyGroups[k] = append(keyGroups[k], rec.ID)
		}
	}

	keyIdx = make(map[core.Key]string, len(keyGroups))
	for k, ids := range keyGroups {
		if len(ids) == 1 {
			keyIdx[k] = ids[0]
			continue
		}
		for _, id := range ids {
			breaks = append(breaks, core.Break{Side: side, Reason: core.ReasonDuplicate, Record: pool[id]})
			delete(pool, id)
		}
	}

	return pool, keyIdx, breaks, nil
}

// AmountWithinTol reports whether |a−b| ≤ tol.
// scaleMismatch is true when a.Scale != b.Scale.
// currencyMismatch is true when a.Currency != b.Currency.
func AmountWithinTol(a, b, tol core.Amount) (ok bool, scaleMismatch bool, currencyMismatch bool) {
	if a.Currency != b.Currency {
		return false, false, true
	}
	if a.Scale != b.Scale {
		return false, true, false
	}
	diff, err := a.AbsDiff(b)
	if err != nil {
		return false, false, false // overflow → not within tolerance
	}
	return diff.Units <= tol.Units, false, false
}

func DateWithinWindow(a, b time.Time, window time.Duration) bool {
	if window == 0 {
		return true
	}
	d := a.Sub(b)
	if d < 0 {
		d = -d
	}
	return d <= window
}

func IsExact(a, b core.Record, dateWindow time.Duration) bool {
	if a.Amount.Units != b.Amount.Units || a.Amount.Scale != b.Amount.Scale {
		return false
	}
	if dateWindow > 0 && !a.Date.Equal(b.Date) {
		return false
	}
	return true
}

func NormalizeKey(k core.Key, normalizer func(string) string) core.Key {
	if k == "" || normalizer == nil {
		return k
	}
	return core.Key(normalizer(string(k)))
}

func DeriveKey(r core.Record, keyFn core.KeyFunc, normalizer func(string) string) core.Key {
	if keyFn == nil {
		return ""
	}
	return NormalizeKey(keyFn(r), normalizer)
}

func RemoveRecord(pool map[string]core.Record, keyIdx map[core.Key]string, rec core.Record, keyFn core.KeyFunc, normalizer func(string) string) {
	delete(pool, rec.ID)
	if k := DeriveKey(rec, keyFn, normalizer); k != "" {
		delete(keyIdx, k)
	}
}

func ClassifyBreakReason(
	rec core.Record,
	otherKeyIdx map[core.Key]string,
	otherPool map[string]core.Record,
	keyFn core.KeyFunc,
	normalizer func(string) string,
	tol core.Amount,
	dateWindow time.Duration,
) core.BreakReason {
	k := DeriveKey(rec, keyFn, normalizer)
	if k == "" {
		return core.ReasonMissingCounterparty
	}
	otherID, ok := otherKeyIdx[k]
	if !ok {
		return core.ReasonMissingCounterparty
	}
	other := otherPool[otherID]

	if rec.Amount.Currency != other.Amount.Currency {
		return core.ReasonCurrencyMismatch
	}
	if rec.Amount.Scale != other.Amount.Scale {
		return core.ReasonScaleMismatch
	}
	diff, err := rec.Amount.AbsDiff(other.Amount)
	if err != nil || diff.Units > tol.Units {
		return core.ReasonAmountMismatch
	}
	if dateWindow > 0 && !DateWithinWindow(rec.Date, other.Date, dateWindow) {
		return core.ReasonOutOfDateWindow
	}
	return core.ReasonMissingCounterparty
}

func Classify(
	srcPool, tgtPool map[string]core.Record,
	srcKeyIdx, tgtKeyIdx map[core.Key]string,
	keyFn core.KeyFunc,
	normalizer func(string) string,
	tol core.Amount,
	dateWindow time.Duration,
) []core.Break {
	var breaks []core.Break
	for _, rec := range srcPool {
		breaks = append(breaks, core.Break{
			Side:   core.SideSource,
			Reason: ClassifyBreakReason(rec, tgtKeyIdx, tgtPool, keyFn, normalizer, tol, dateWindow),
			Record: rec,
		})
	}
	for _, rec := range tgtPool {
		breaks = append(breaks, core.Break{
			Side:   core.SideTarget,
			Reason: ClassifyBreakReason(rec, srcKeyIdx, srcPool, keyFn, normalizer, tol, dateWindow),
			Record: rec,
		})
	}
	return breaks
}

func RunGrouping(
	srcPool, tgtPool map[string]core.Record,
	srcKeyIdx, tgtKeyIdx map[core.Key]string,
	groupedSide core.Side,
	primaryKeyFn core.KeyFunc,
	groupingKeyFn core.KeyFunc,
	groupingSumFn core.SumFunc,
	normalizer func(string) string,
	amountTol core.Amount,
) ([]core.GroupMatch, []core.Break, error) {
	var manyPool, singlePool map[string]core.Record
	var manyKeyIdx, singleKeyIdx map[core.Key]string
	var singleSide core.Side

	if groupedSide == core.SideSource {
		manyPool, manyKeyIdx = srcPool, srcKeyIdx
		singlePool, singleKeyIdx = tgtPool, tgtKeyIdx
		singleSide = core.SideTarget
	} else {
		manyPool, manyKeyIdx = tgtPool, tgtKeyIdx
		singlePool, singleKeyIdx = srcPool, srcKeyIdx
		singleSide = core.SideSource
	}

	groups := make(map[core.Key][]core.Record)
	for _, rec := range manyPool {
		k := NormalizeKey(groupingKeyFn(rec), normalizer)
		if k == "" {
			continue
		}
		groups[k] = append(groups[k], rec)
	}

	var groupMatches []core.GroupMatch
	var breaks []core.Break

	for groupKey, members := range groups {
		singleID, ok := singleKeyIdx[groupKey]
		if !ok {
			for _, mem := range members {
				breaks = append(breaks, core.Break{Side: groupedSide, Reason: core.ReasonOrphanMember, Record: mem})
				delete(manyPool, mem.ID)
				delete(manyKeyIdx, DeriveKey(mem, primaryKeyFn, normalizer))
			}
			continue
		}
		single := singlePool[singleID]

		sum, err := groupingSumFn(members)
		if err != nil {
			return nil, nil, fmt.Errorf("recon: sum group %q: %w", groupKey, err)
		}

		amtOK, scaleMismatch, currencyMismatch := AmountWithinTol(single.Amount, sum, amountTol)
		if scaleMismatch || currencyMismatch {
			reason := core.ReasonScaleMismatch
			if currencyMismatch {
				reason = core.ReasonCurrencyMismatch
			}
			for _, mem := range members {
				breaks = append(breaks, core.Break{Side: groupedSide, Reason: reason, Record: mem})
				delete(manyPool, mem.ID)
				delete(manyKeyIdx, DeriveKey(mem, primaryKeyFn, normalizer))
			}
			breaks = append(breaks, core.Break{Side: singleSide, Reason: reason, Record: single})
			delete(singlePool, singleID)
			delete(singleKeyIdx, groupKey)
			continue
		}

		if !amtOK {
			for _, mem := range members {
				breaks = append(breaks, core.Break{Side: groupedSide, Reason: core.ReasonPartialFill, Record: mem})
				delete(manyPool, mem.ID)
				delete(manyKeyIdx, DeriveKey(mem, primaryKeyFn, normalizer))
			}
			breaks = append(breaks, core.Break{Side: singleSide, Reason: core.ReasonPartialFill, Record: single})
			delete(singlePool, singleID)
			delete(singleKeyIdx, groupKey)
			continue
		}

		residual, _ := single.Amount.Sub(sum) // scales and currencies match; Sub cannot fail here
		groupMatches = append(groupMatches, core.GroupMatch{
			GroupedSide: groupedSide,
			Single:      single,
			Members:     members,
			Residual:    residual,
		})
		for _, mem := range members {
			delete(manyPool, mem.ID)
			delete(manyKeyIdx, DeriveKey(mem, primaryKeyFn, normalizer))
		}
		delete(singlePool, singleID)
		delete(singleKeyIdx, groupKey)
	}

	return groupMatches, breaks, nil
}

// applyTransforms applies date normalization and sign flip to a record.
func applyTransforms(rec core.Record, side core.Side, opts Opts) core.Record {
	if opts.DateNorm != nil {
		rec.Date = opts.DateNorm(rec.Date)
	}
	flipFn := opts.SrcFlipFn
	if side == core.SideTarget {
		flipFn = opts.TgtFlipFn
	}
	if flipFn != nil && flipFn(rec) {
		rec.Amount.Units = -rec.Amount.Units
	}
	return rec
}

// nextRec reads the next well-formed record from src.
//
// When opts.OnRowError is set, parse errors (non-EOF errors from src.Next) are
// passed to the handler and the bad row is skipped; the loop retries until a
// good record or EOF arrives. When opts.OnRowError is nil, the first error
// is returned to the caller, aborting the run.
func nextRec(ctx context.Context, src core.Source, side core.Side, opts Opts) (core.Record, error) {
	for {
		rec, err := src.Next(ctx)
		if err == io.EOF {
			return core.Record{}, io.EOF
		}
		if err != nil {
			if opts.OnRowError != nil {
				opts.OnRowError(side, err)
				continue // skip the bad row, try the next one
			}
			return core.Record{}, err
		}
		return applyTransforms(rec, side, opts), nil
	}
}
