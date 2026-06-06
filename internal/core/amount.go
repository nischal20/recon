package core

import (
	"errors"
	"fmt"
	"math"
)

var (
	ErrScaleMismatch    = errors.New("recon: amount scale mismatch")
	ErrCurrencyMismatch = errors.New("recon: amount currency mismatch")
	ErrOverflow         = errors.New("recon: int64 overflow")
)

// Amount is a fixed-point value in minor units at a known Scale and Currency.
//
//	Amount{Units: 10000, Scale: 2, Currency: "INR"}  →  ₹100.00
//	Amount{Units:  5000, Scale: 4, Currency: ""}     →  0.5000 (unitless, e.g. shares)
//
// Currency is compared case-sensitively; use ISO 4217 ("INR", "USD").
// Leave Currency empty only when the dataset is single-currency and the caller
// enforces that invariant externally.
type Amount struct {
	Units    int64
	Scale    uint8
	Currency string
}

func (a Amount) String() string {
	if a.Currency == "" {
		return fmt.Sprintf("%d@%d", a.Units, a.Scale)
	}
	return fmt.Sprintf("%d@%d %s", a.Units, a.Scale, a.Currency)
}

// Add returns a+b. Errors: ErrCurrencyMismatch, ErrScaleMismatch, ErrOverflow.
func (a Amount) Add(b Amount) (Amount, error) {
	if a.Currency != b.Currency {
		return Amount{}, ErrCurrencyMismatch
	}
	if a.Scale != b.Scale {
		return Amount{}, ErrScaleMismatch
	}
	if b.Units > 0 && a.Units > math.MaxInt64-b.Units {
		return Amount{}, ErrOverflow
	}
	if b.Units < 0 && a.Units < math.MinInt64-b.Units {
		return Amount{}, ErrOverflow
	}
	return Amount{Units: a.Units + b.Units, Scale: a.Scale, Currency: a.Currency}, nil
}

// Sub returns a-b with the same guards as Add.
func (a Amount) Sub(b Amount) (Amount, error) {
	if a.Currency != b.Currency {
		return Amount{}, ErrCurrencyMismatch
	}
	if a.Scale != b.Scale {
		return Amount{}, ErrScaleMismatch
	}
	if b.Units > 0 && a.Units < math.MinInt64+b.Units {
		return Amount{}, ErrOverflow
	}
	if b.Units < 0 && a.Units > math.MaxInt64+b.Units {
		return Amount{}, ErrOverflow
	}
	return Amount{Units: a.Units - b.Units, Scale: a.Scale, Currency: a.Currency}, nil
}

// AbsDiff returns |a-b|, used by tolerance comparison.
func (a Amount) AbsDiff(b Amount) (Amount, error) {
	diff, err := a.Sub(b)
	if err != nil {
		return Amount{}, err
	}
	if diff.Units < 0 {
		if diff.Units == math.MinInt64 {
			return Amount{}, ErrOverflow
		}
		diff.Units = -diff.Units
	}
	return diff, nil
}

// Sign reports -1, 0, or +1.
func (a Amount) Sign() int {
	switch {
	case a.Units > 0:
		return 1
	case a.Units < 0:
		return -1
	default:
		return 0
	}
}
