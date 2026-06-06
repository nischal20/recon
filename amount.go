package recon

import "github.com/nischal20/recon/internal/core"

var (
	ErrScaleMismatch    = core.ErrScaleMismatch
	ErrCurrencyMismatch = core.ErrCurrencyMismatch
	ErrOverflow         = core.ErrOverflow
)

type Amount = core.Amount
