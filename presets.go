package recon

import (
	"strings"
	"time"
)

// FintechDefaults returns options tuned for payment and settlement
// reconciliation. These cover the most common tolerance and normalization
// requirements; callers add WithKey (and optionally WithGrouping) on top.
//
//	Amount tolerance: 1 minor unit at scale 2 (i.e. ₹0.01 / $0.01)
//	Date window:      24 hours
//	Ref normalizer:   trim whitespace + uppercase
func FintechDefaults() []Option {
	return []Option{
		WithAmountTolerance(Amount{Units: 1, Scale: 2}),
		WithDateWindow(24 * time.Hour),
		WithRefNormalizer(func(s string) string {
			return strings.ToUpper(strings.TrimSpace(s))
		}),
	}
}

// UTCDate returns a DateNormalizer that strips time-of-day and forces UTC.
// Use with WithDateNormalizer when both sources store dates as date-only values
// but in different timezones — e.g. NSE settlement dates in IST vs an internal
// ledger in UTC — so that "2024-01-15 00:00 IST" and "2024-01-14 18:30 UTC"
// compare as the same business date.
func UTCDate() func(time.Time) time.Time {
	return func(t time.Time) time.Time {
		y, mo, d := t.UTC().Date()
		return time.Date(y, mo, d, 0, 0, 0, 0, time.UTC)
	}
}
