package core_test

import (
	"errors"
	"math"
	"testing"

	"github.com/nischalpatel/recon/internal/core"
)

func TestAmountAdd(t *testing.T) {
	tests := []struct {
		name    string
		a, b    core.Amount
		want    core.Amount
		wantErr error
	}{
		{
			name: "basic",
			a:    core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 300, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: 800, Scale: 2, Currency: "INR"},
		},
		{
			name: "empty currency both sides",
			a:    core.Amount{Units: 100, Scale: 2},
			b:    core.Amount{Units: 50, Scale: 2},
			want: core.Amount{Units: 150, Scale: 2},
		},
		{
			name:    "currency mismatch",
			a:       core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 300, Scale: 2, Currency: "USD"},
			wantErr: core.ErrCurrencyMismatch,
		},
		{
			name:    "one side empty currency",
			a:       core.Amount{Units: 100, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 50, Scale: 2},
			wantErr: core.ErrCurrencyMismatch,
		},
		{
			name:    "scale mismatch",
			a:       core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 300, Scale: 3, Currency: "INR"},
			wantErr: core.ErrScaleMismatch,
		},
		{
			name:    "positive overflow",
			a:       core.Amount{Units: math.MaxInt64},
			b:       core.Amount{Units: 1},
			wantErr: core.ErrOverflow,
		},
		{
			name:    "negative overflow",
			a:       core.Amount{Units: math.MinInt64},
			b:       core.Amount{Units: -1},
			wantErr: core.ErrOverflow,
		},
		{
			name: "negative plus positive no overflow",
			a:    core.Amount{Units: -500, Scale: 2},
			b:    core.Amount{Units: 300, Scale: 2},
			want: core.Amount{Units: -200, Scale: 2},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.a.Add(tc.b)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Add() error = %v, wantErr %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Add() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("Add() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAmountSub(t *testing.T) {
	tests := []struct {
		name    string
		a, b    core.Amount
		want    core.Amount
		wantErr error
	}{
		{
			name: "basic",
			a:    core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 300, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: 500, Scale: 2, Currency: "INR"},
		},
		{
			name: "result is negative",
			a:    core.Amount{Units: 300, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: -500, Scale: 2, Currency: "INR"},
		},
		{
			name:    "currency mismatch",
			a:       core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 300, Scale: 2, Currency: "USD"},
			wantErr: core.ErrCurrencyMismatch,
		},
		{
			name:    "scale mismatch",
			a:       core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 300, Scale: 3, Currency: "INR"},
			wantErr: core.ErrScaleMismatch,
		},
		{
			name:    "positive overflow (MinInt64 - 1)",
			a:       core.Amount{Units: math.MinInt64},
			b:       core.Amount{Units: 1},
			wantErr: core.ErrOverflow,
		},
		{
			name:    "negative overflow (MaxInt64 + 1)",
			a:       core.Amount{Units: math.MaxInt64},
			b:       core.Amount{Units: -1},
			wantErr: core.ErrOverflow,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.a.Sub(tc.b)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Sub() error = %v, wantErr %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Sub() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("Sub() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAmountAbsDiff(t *testing.T) {
	tests := []struct {
		name    string
		a, b    core.Amount
		want    core.Amount
		wantErr error
	}{
		{
			name: "a greater",
			a:    core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 300, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: 500, Scale: 2, Currency: "INR"},
		},
		{
			name: "b greater",
			a:    core.Amount{Units: 300, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 800, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: 500, Scale: 2, Currency: "INR"},
		},
		{
			name: "equal",
			a:    core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			b:    core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			want: core.Amount{Units: 0, Scale: 2, Currency: "INR"},
		},
		{
			// MinInt64 cannot be negated in int64; AbsDiff must catch this.
			name:    "MinInt64 negation overflow",
			a:       core.Amount{Units: math.MinInt64},
			b:       core.Amount{Units: 0},
			wantErr: core.ErrOverflow,
		},
		{
			name:    "currency mismatch",
			a:       core.Amount{Units: 500, Scale: 2, Currency: "INR"},
			b:       core.Amount{Units: 300, Scale: 2, Currency: "USD"},
			wantErr: core.ErrCurrencyMismatch,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.a.AbsDiff(tc.b)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("AbsDiff() error = %v, wantErr %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("AbsDiff() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("AbsDiff() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAmountSign(t *testing.T) {
	tests := []struct {
		units int64
		want  int
	}{
		{100, 1},
		{-100, -1},
		{0, 0},
		{math.MaxInt64, 1},
		{math.MinInt64, -1},
	}
	for _, tc := range tests {
		a := core.Amount{Units: tc.units}
		if got := a.Sign(); got != tc.want {
			t.Errorf("Amount{Units: %d}.Sign() = %d, want %d", tc.units, got, tc.want)
		}
	}
}

func TestBreakReasonString(t *testing.T) {
	tests := []struct {
		reason core.BreakReason
		want   string
	}{
		{core.ReasonMissingCounterparty, "MissingCounterparty"},
		{core.ReasonAmountMismatch, "AmountMismatch"},
		{core.ReasonOutOfDateWindow, "OutOfDateWindow"},
		{core.ReasonDuplicate, "Duplicate"},
		{core.ReasonPartialFill, "PartialFill"},
		{core.ReasonOrphanMember, "OrphanMember"},
		{core.ReasonScaleMismatch, "ScaleMismatch"},
		{core.ReasonCurrencyMismatch, "CurrencyMismatch"},
		{core.BreakReason(99), "BreakReason(99)"},
	}
	for _, tc := range tests {
		if got := tc.reason.String(); got != tc.want {
			t.Errorf("BreakReason(%d).String() = %q, want %q", int(tc.reason), got, tc.want)
		}
	}
}
