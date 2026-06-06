package core

import (
	"context"
	"fmt"
	"time"
)

// Record is one row from a Source. Fields beyond the identity/amount/date
// triad live in Attrs for the caller's extractors to read.
type Record struct {
	ID     string
	Amount Amount
	Date   time.Time
	Attrs  map[string]string
}

// Key is the value two records must share to be match candidates.
type Key string

// KeyFunc derives the matching key from a record.
// Return empty Key to exclude a record from keyed matching.
type KeyFunc func(Record) Key

// SumFunc reduces a group of records to a single Amount for comparison against
// the "one" side. Use DefaultSumFunc for the common case.
type SumFunc func([]Record) (Amount, error)

// ManualPair forces a specific source/target pairing regardless of keys.
type ManualPair struct {
	SourceID string
	TargetID string
}

// Source yields records one at a time.
type Source interface {
	Next(ctx context.Context) (Record, error) // io.EOF when exhausted
	Close() error
}

// Side identifies which input feed a record or group belongs to.
type Side int

const (
	SideSource Side = iota
	SideTarget
)

// Result is the fully assembled output of one Reconcile run.
type Result struct {
	Matched []Match
	Groups  []GroupMatch
	Breaks  []Break
}

// Match is a one-to-one pairing of a source and target record.
type Match struct {
	Source Record
	Target Record
	Exact  bool
}

// GroupMatch is a many-to-one (or one-to-many) pairing.
type GroupMatch struct {
	GroupedSide Side
	Single      Record
	Members     []Record
	Residual    Amount
}

// Break is a categorized reconciliation exception.
type Break struct {
	Side   Side
	Reason BreakReason
	Record Record
}

// BreakReason classifies why a record could not be matched.
type BreakReason int

const (
	ReasonMissingCounterparty BreakReason = iota // no candidate on the other side
	ReasonAmountMismatch                          // candidate found, amount outside tolerance
	ReasonOutOfDateWindow                         // candidate found, date outside window
	ReasonDuplicate                               // same key seen twice on the same side
	ReasonPartialFill                             // group sum does not equal the single's amount
	ReasonOrphanMember                            // group member's key matches no single
	ReasonScaleMismatch                           // amount scales disagree between sides
	ReasonCurrencyMismatch                        // amount currencies disagree between sides
)

// String returns a stable human-readable name suitable for logging and storage.
// The names are fixed regardless of the iota ordering and will not change
// across library versions.
func (r BreakReason) String() string {
	switch r {
	case ReasonMissingCounterparty:
		return "MissingCounterparty"
	case ReasonAmountMismatch:
		return "AmountMismatch"
	case ReasonOutOfDateWindow:
		return "OutOfDateWindow"
	case ReasonDuplicate:
		return "Duplicate"
	case ReasonPartialFill:
		return "PartialFill"
	case ReasonOrphanMember:
		return "OrphanMember"
	case ReasonScaleMismatch:
		return "ScaleMismatch"
	case ReasonCurrencyMismatch:
		return "CurrencyMismatch"
	default:
		return fmt.Sprintf("BreakReason(%d)", int(r))
	}
}
