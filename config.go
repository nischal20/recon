package recon

import "time"

type signFlipRule struct {
	side Side
	fn   func(Record) bool // nil = flip all records on this side
}

type config struct {
	keyFn           KeyFunc
	amountTolerance Amount
	dateWindow      time.Duration
	refNormalizer   func(string) string
	dateNormalizer  func(time.Time) time.Time
	signFlipRules   []signFlipRule
	onRowError      func(Side, error)
	groupingSide    *Side
	groupingKeyFn   KeyFunc
	groupingSumFn   SumFunc
	manualMatches   []ManualPair
}

// Matcher is the reconciliation engine. Create one with New and reuse it across
// multiple Reconcile calls when the configuration is stable.
type Matcher struct {
	cfg config
}

// Option is a functional configuration modifier passed to New.
type Option func(*config)

// New creates a Matcher configured by opts.
func New(opts ...Option) *Matcher {
	m := &Matcher{}
	for _, o := range opts {
		o(&m.cfg)
	}
	return m
}

// WithKey sets the primary KeyFunc used for one-to-one matching.
// Records for which fn returns "" are excluded from keyed matching.
func WithKey(fn KeyFunc) Option {
	return func(c *config) { c.keyFn = fn }
}

// WithAmountTolerance permits matches where |srcAmount - tgtAmount| <= max.
// Max must be expressed in the same scale as the record amounts.
// Default (zero value) requires exact equality.
func WithAmountTolerance(max Amount) Option {
	return func(c *config) { c.amountTolerance = max }
}

// WithDateWindow permits matches where |srcDate - tgtDate| <= d.
// Default (zero) disables date-proximity checking.
func WithDateWindow(d time.Duration) Option {
	return func(c *config) { c.dateWindow = d }
}

// WithRefNormalizer applies fn to every Key after the KeyFunc produces it.
// Typical use: strings.TrimSpace + strings.ToUpper for payment references.
// The same normalizer is applied to both primary and grouping keys.
func WithRefNormalizer(fn func(string) string) Option {
	return func(c *config) { c.refNormalizer = fn }
}

// WithDateNormalizer applies fn to every Record.Date during load, before any
// comparison. Use to strip time-of-day or force a canonical timezone so that
// "2024-01-15 00:00 IST" and "2024-01-14 18:30 UTC" compare as the same date.
//
// Example — truncate to UTC calendar date:
//
//	WithDateNormalizer(recon.UTCDate())
func WithDateNormalizer(fn func(time.Time) time.Time) Option {
	return func(c *config) { c.dateNormalizer = fn }
}

// WithSignFlip negates Amount.Units for all records on side before matching.
// Use when one feed records debits as positive and the other as negative.
func WithSignFlip(side Side) Option {
	return func(c *config) {
		c.signFlipRules = append(c.signFlipRules, signFlipRule{side: side})
	}
}

// WithSignFlipFn negates Amount.Units for records on side where fn returns true.
// Use instead of WithSignFlip when only some records need negation — for
// example, flipping only debit rows in a double-entry ledger feed.
func WithSignFlipFn(side Side, fn func(Record) bool) Option {
	return func(c *config) {
		c.signFlipRules = append(c.signFlipRules, signFlipRule{side: side, fn: fn})
	}
}

// WithOnRowError sets a handler called for each malformed row (any non-EOF
// error returned by Source.Next). When set, the bad row is skipped and
// reconciliation continues. When nil (the default), the first error aborts
// the run and is returned from Reconcile.
func WithOnRowError(fn func(side Side, err error)) Option {
	return func(c *config) { c.onRowError = fn }
}

// WithGrouping enables many-to-one (or one-to-many) matching.
// side is the "many" side; key derives the group key from a many-side record
// (must equal the primary key of the corresponding single on the other side);
// sum reduces the group to a single Amount for comparison.
func WithGrouping(side Side, key KeyFunc, sum SumFunc) Option {
	return func(c *config) {
		c.groupingSide = &side
		c.groupingKeyFn = key
		c.groupingSumFn = sum
	}
}

// WithManualMatches pins specific source/target pairs before keyed matching.
func WithManualMatches(pairs []ManualPair) Option {
	return func(c *config) { c.manualMatches = pairs }
}

// DefaultSumFunc sums the Amount of every Record in the slice.
// Returns an error if any two records carry different currencies or scales.
func DefaultSumFunc(records []Record) (Amount, error) {
	if len(records) == 0 {
		return Amount{}, nil
	}
	sum := records[0].Amount
	for _, r := range records[1:] {
		var err error
		sum, err = sum.Add(r.Amount)
		if err != nil {
			return Amount{}, err
		}
	}
	return sum, nil
}

// flipFn returns a function that reports whether a record on side should have
// its sign flipped, based on the configured signFlipRules.
func (m *Matcher) flipFn(side Side) func(Record) bool {
	var matching []signFlipRule
	for _, r := range m.cfg.signFlipRules {
		if r.side == side {
			matching = append(matching, r)
		}
	}
	if len(matching) == 0 {
		return nil
	}
	return func(rec Record) bool {
		for _, r := range matching {
			if r.fn == nil || r.fn(rec) {
				return true
			}
		}
		return false
	}
}
