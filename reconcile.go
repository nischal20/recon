package recon

import (
	"context"
	"fmt"

	"github.com/nischalpatel/recon/internal/pipeline"
)

// Reconcile runs the full pipeline against src and target and returns the
// assembled result. Both Sources are closed before Reconcile returns; a Close
// error is returned if no earlier error occurred.
//
// Pipeline order: LOAD → MANUAL → ONE-TO-ONE → GROUPING → CLASSIFY.
// Each pass operates only on records left unmatched by prior passes.
func (m *Matcher) Reconcile(ctx context.Context, src, tgt Source) (result Result, err error) {
	defer func() {
		if cerr := src.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	defer func() {
		if cerr := tgt.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	opts := m.pipelineOpts()

	// --- LOAD ---
	srcPool, srcKeyIdx, breaks, err := pipeline.Load(ctx, src, SideSource, opts)
	if err != nil {
		return Result{}, fmt.Errorf("recon: load source: %w", err)
	}
	tgtPool, tgtKeyIdx, tgtBreaks, err := pipeline.Load(ctx, tgt, SideTarget, opts)
	if err != nil {
		return Result{}, fmt.Errorf("recon: load target: %w", err)
	}
	breaks = append(breaks, tgtBreaks...)

	var matched []Match
	var groups []GroupMatch

	// --- MANUAL ---
	for _, pair := range m.cfg.manualMatches {
		srcRec, srcOk := srcPool[pair.SourceID]
		tgtRec, tgtOk := tgtPool[pair.TargetID]
		if !srcOk || !tgtOk {
			continue
		}
		matched = append(matched, Match{
			Source: srcRec,
			Target: tgtRec,
			Exact:  pipeline.IsExact(srcRec, tgtRec, m.cfg.dateWindow),
		})
		pipeline.RemoveRecord(srcPool, srcKeyIdx, srcRec, m.cfg.keyFn, m.cfg.refNormalizer)
		pipeline.RemoveRecord(tgtPool, tgtKeyIdx, tgtRec, m.cfg.keyFn, m.cfg.refNormalizer)
	}

	// --- ONE-TO-ONE ---
	for _, srcRec := range srcPool {
		k := pipeline.DeriveKey(srcRec, m.cfg.keyFn, m.cfg.refNormalizer)
		if k == "" {
			continue
		}
		tgtID, ok := tgtKeyIdx[k]
		if !ok {
			continue
		}
		tgtRec := tgtPool[tgtID]

		amtOK, scaleMismatch, currencyMismatch := pipeline.AmountWithinTol(srcRec.Amount, tgtRec.Amount, m.cfg.amountTolerance)
		if scaleMismatch || currencyMismatch {
			reason := ReasonScaleMismatch
			if currencyMismatch {
				reason = ReasonCurrencyMismatch
			}
			breaks = append(breaks,
				Break{Side: SideSource, Reason: reason, Record: srcRec},
				Break{Side: SideTarget, Reason: reason, Record: tgtRec},
			)
			pipeline.RemoveRecord(srcPool, srcKeyIdx, srcRec, m.cfg.keyFn, m.cfg.refNormalizer)
			pipeline.RemoveRecord(tgtPool, tgtKeyIdx, tgtRec, m.cfg.keyFn, m.cfg.refNormalizer)
			continue
		}
		if !amtOK || !pipeline.DateWithinWindow(srcRec.Date, tgtRec.Date, m.cfg.dateWindow) {
			continue // near-miss; leave both in pool for classify
		}

		matched = append(matched, Match{
			Source: srcRec,
			Target: tgtRec,
			Exact:  pipeline.IsExact(srcRec, tgtRec, m.cfg.dateWindow),
		})
		pipeline.RemoveRecord(srcPool, srcKeyIdx, srcRec, m.cfg.keyFn, m.cfg.refNormalizer)
		pipeline.RemoveRecord(tgtPool, tgtKeyIdx, tgtRec, m.cfg.keyFn, m.cfg.refNormalizer)
	}

	// --- GROUPING ---
	if m.cfg.groupingSide != nil {
		gMatches, gBreaks, err := pipeline.RunGrouping(
			srcPool, tgtPool, srcKeyIdx, tgtKeyIdx,
			*m.cfg.groupingSide,
			m.cfg.keyFn,
			m.cfg.groupingKeyFn,
			m.cfg.groupingSumFn,
			m.cfg.refNormalizer,
			m.cfg.amountTolerance,
		)
		if err != nil {
			return Result{}, fmt.Errorf("recon: grouping: %w", err)
		}
		groups = gMatches
		breaks = append(breaks, gBreaks...)
	}

	// --- CLASSIFY ---
	breaks = append(breaks, pipeline.Classify(
		srcPool, tgtPool, srcKeyIdx, tgtKeyIdx,
		m.cfg.keyFn, m.cfg.refNormalizer,
		m.cfg.amountTolerance, m.cfg.dateWindow,
	)...)

	return Result{Matched: matched, Groups: groups, Breaks: breaks}, nil
}

// ReconcileSorted is like Reconcile but uses a streaming merge-join for the
// one-to-one pass. Both sources must yield records in ascending key order
// (the key produced by KeyFunc + RefNormalizer). Memory usage is O(unmatched)
// rather than O(total) — at a 99% match rate on 10M records that is ~100K
// records in memory instead of 10M.
//
// Caller responsibilities:
//   - Pre-sort both sources by key before passing them in (ORDER BY in SQL,
//     sort step in an ETL pipeline). The engine does not verify order; wrong
//     order silently produces wrong results.
//   - Guarantee no duplicate keys within a single source. Duplicates produce
//     undefined results in sorted mode; use Reconcile for duplicate detection.
//
// MANUAL matches are applied to the unmatched pool after the streaming pass,
// so they do not take priority over automatic key-based matches as they do in
// Reconcile. GROUPING operates identically to Reconcile.
func (m *Matcher) ReconcileSorted(ctx context.Context, src, tgt Source) (result Result, err error) {
	defer func() {
		if cerr := src.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	defer func() {
		if cerr := tgt.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	opts := m.pipelineOpts()

	// --- ONE-TO-ONE (streaming merge-join) ---
	matched, breaks, srcPool, srcKeyIdx, tgtPool, tgtKeyIdx, err := pipeline.MergeJoin(
		ctx, src, tgt, opts,
	)
	if err != nil {
		return Result{}, fmt.Errorf("recon: merge join: %w", err)
	}

	var groups []GroupMatch

	// --- MANUAL (on unmatched pool) ---
	for _, pair := range m.cfg.manualMatches {
		srcRec, srcOk := srcPool[pair.SourceID]
		tgtRec, tgtOk := tgtPool[pair.TargetID]
		if !srcOk || !tgtOk {
			continue
		}
		matched = append(matched, Match{
			Source: srcRec,
			Target: tgtRec,
			Exact:  pipeline.IsExact(srcRec, tgtRec, m.cfg.dateWindow),
		})
		pipeline.RemoveRecord(srcPool, srcKeyIdx, srcRec, m.cfg.keyFn, m.cfg.refNormalizer)
		pipeline.RemoveRecord(tgtPool, tgtKeyIdx, tgtRec, m.cfg.keyFn, m.cfg.refNormalizer)
	}

	// --- GROUPING ---
	if m.cfg.groupingSide != nil {
		gMatches, gBreaks, err := pipeline.RunGrouping(
			srcPool, tgtPool, srcKeyIdx, tgtKeyIdx,
			*m.cfg.groupingSide,
			m.cfg.keyFn,
			m.cfg.groupingKeyFn,
			m.cfg.groupingSumFn,
			m.cfg.refNormalizer,
			m.cfg.amountTolerance,
		)
		if err != nil {
			return Result{}, fmt.Errorf("recon: grouping: %w", err)
		}
		groups = gMatches
		breaks = append(breaks, gBreaks...)
	}

	// --- CLASSIFY ---
	breaks = append(breaks, pipeline.Classify(
		srcPool, tgtPool, srcKeyIdx, tgtKeyIdx,
		m.cfg.keyFn, m.cfg.refNormalizer,
		m.cfg.amountTolerance, m.cfg.dateWindow,
	)...)

	return Result{Matched: matched, Groups: groups, Breaks: breaks}, nil
}

// pipelineOpts builds a pipeline.Opts from the current Matcher configuration.
func (m *Matcher) pipelineOpts() pipeline.Opts {
	return pipeline.Opts{
		KeyFn:      m.cfg.keyFn,
		Normalizer: m.cfg.refNormalizer,
		AmountTol:  m.cfg.amountTolerance,
		DateWindow: m.cfg.dateWindow,
		DateNorm:   m.cfg.dateNormalizer,
		OnRowError: m.cfg.onRowError,
		SrcFlipFn:  m.flipFn(SideSource),
		TgtFlipFn:  m.flipFn(SideTarget),
	}
}
