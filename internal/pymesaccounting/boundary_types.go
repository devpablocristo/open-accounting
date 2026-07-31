package pymesaccounting

import (
	"errors"
	"time"

	"github.com/shopspring/decimal"
)

var (
	ErrInvalidPeriod          = errors.New("VALIDATION_ERROR")
	ErrPeriodOverlap          = errors.New("PERIOD_OVERLAP")
	ErrOpenItemNotFound       = errors.New("OPEN_ITEM_NOT_FOUND")
	ErrOpenItemCurrency       = errors.New("OPEN_ITEM_CURRENCY_MISMATCH")
	ErrOpenItemAmountExceeded = errors.New("OPEN_ITEM_AMOUNT_EXCEEDED")
)

type Period struct {
	ID       string `json:"id"`
	StartsOn string `json:"starts_on"`
	EndsOn   string `json:"ends_on"`
	Status   string `json:"status"`
}

type OpenItem struct {
	ID               string          `json:"id"`
	PartyRef         string          `json:"party_ref,omitempty"`
	Kind             string          `json:"kind"`
	OriginalAmount   decimal.Decimal `json:"original_amount"`
	RemainingAmount  decimal.Decimal `json:"remaining_amount"`
	Currency         string          `json:"currency"`
	JournalEntryID   string          `json:"journal_entry_id"`
	SourceDocumentID string          `json:"source_document_id,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
}

type OpenItemApplication struct {
	ID                    string          `json:"id"`
	CommandID             string          `json:"command_id"`
	DebitOpenItemID       string          `json:"debit_open_item_id"`
	CreditOpenItemID      string          `json:"credit_open_item_id"`
	Amount                decimal.Decimal `json:"amount"`
	Currency              string          `json:"currency"`
	DebitRemainingAmount  decimal.Decimal `json:"debit_remaining_amount"`
	CreditRemainingAmount decimal.Decimal `json:"credit_remaining_amount"`
	AppliedAt             time.Time       `json:"applied_at"`
	ReversedAt            *time.Time      `json:"reversed_at,omitempty"`
}

func dateOnly(value time.Time) time.Time {
	if value.IsZero() {
		return value
	}
	value = value.UTC()
	return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, time.UTC)
}
