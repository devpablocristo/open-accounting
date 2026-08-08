package pymesaccounting

import "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"

var (
	ErrInvalidPeriod             = core.ErrInvalidPeriod
	ErrPeriodOverlap             = core.ErrPeriodOverlap
	ErrOpenItemNotFound          = core.ErrOpenItemNotFound
	ErrOpenItemCurrency          = core.ErrOpenItemCurrency
	ErrOpenItemAmountExceeded    = core.ErrOpenItemAmountExceeded
	ErrOpenItemParty             = core.ErrOpenItemParty
	ErrOpenItemAccount           = core.ErrOpenItemAccount
	ErrOpenItemApplicationActive = core.ErrOpenItemApplicationActive
)

type Period = core.Period
type OpenItem = core.OpenItem
type OpenItemApplication = core.OpenItemApplication
