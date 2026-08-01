package pymesaccounting

import (
	"time"

	"github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
)

var (
	ErrInvalidPeriod          = core.ErrInvalidPeriod
	ErrPeriodOverlap          = core.ErrPeriodOverlap
	ErrOpenItemNotFound       = core.ErrOpenItemNotFound
	ErrOpenItemCurrency       = core.ErrOpenItemCurrency
	ErrOpenItemAmountExceeded = core.ErrOpenItemAmountExceeded
)

type Period = core.Period
type OpenItem = core.OpenItem
type OpenItemApplication = core.OpenItemApplication

func dateOnly(value time.Time) time.Time {
	if value.IsZero() {
		return value
	}
	value = value.UTC()
	return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, time.UTC)
}
