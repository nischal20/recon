package recon

import "github.com/nischalpatel/recon/internal/core"

type Side = core.Side

const (
	SideSource = core.SideSource
	SideTarget = core.SideTarget
)

type Result = core.Result
type Match = core.Match
type GroupMatch = core.GroupMatch
type Break = core.Break
type BreakReason = core.BreakReason

const (
	ReasonMissingCounterparty = core.ReasonMissingCounterparty
	ReasonAmountMismatch      = core.ReasonAmountMismatch
	ReasonOutOfDateWindow     = core.ReasonOutOfDateWindow
	ReasonDuplicate           = core.ReasonDuplicate
	ReasonPartialFill         = core.ReasonPartialFill
	ReasonOrphanMember        = core.ReasonOrphanMember
	ReasonScaleMismatch       = core.ReasonScaleMismatch
	ReasonCurrencyMismatch    = core.ReasonCurrencyMismatch
)
