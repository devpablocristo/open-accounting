// Package core contains the dependency-free domain contracts shared by the
// Pymes accounting application and its outbound adapters.
package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

var (
	ErrOrganizationNotProvisioned = errors.New("ORG_NOT_PROVISIONED")
	ErrServiceUnavailable         = errors.New("SERVICE_UNAVAILABLE")
	ErrAccountInactive            = errors.New("ACCOUNT_INACTIVE")
	ErrIdempotencyKeyReused       = errors.New("IDEMPOTENCY_KEY_REUSED")
	ErrPeriodLocked               = errors.New("PERIOD_LOCKED")
	ErrUnbalancedPosting          = errors.New("UNBALANCED_POSTING")
	ErrInvalidPeriod              = errors.New("VALIDATION_ERROR")
	ErrPeriodOverlap              = errors.New("PERIOD_OVERLAP")
	ErrOpenItemNotFound           = errors.New("OPEN_ITEM_NOT_FOUND")
	ErrOpenItemCurrency           = errors.New("OPEN_ITEM_CURRENCY_MISMATCH")
	ErrOpenItemAmountExceeded     = errors.New("OPEN_ITEM_AMOUNT_EXCEEDED")
	ErrOpenItemParty              = errors.New("OPEN_ITEM_PARTY_MISMATCH")
	ErrOpenItemAccount            = errors.New("OPEN_ITEM_ACCOUNT_MISMATCH")
	ErrOpenItemApplicationActive  = errors.New("OPEN_ITEM_APPLICATION_ACTIVE")
)

const (
	PostingJournalSourceType  = "PYMES_V3"
	ReversalJournalSourceType = "PYMES_V3_REVERSAL"

	AuditActionPostingCompleted             = "posting.completed"
	AuditActionReversalCompleted            = "reversal.completed"
	AuditActionApplicationCompleted         = "open_item_application.completed"
	AuditActionApplicationReversalCompleted = "open_item_application_reversal.completed"
	AuditActionPeriodCreateCompleted        = "period.create.completed"
	AuditActionPeriodTransitionCompleted    = "period.transition.completed"
)

type Tenant struct {
	SchemaName string
	TenantID   string
	ActorID    string
}

type Period struct {
	ID       string `json:"id"`
	StartsOn string `json:"starts_on"`
	EndsOn   string `json:"ends_on"`
	Status   string `json:"status"`
}

type OpenItem struct {
	ID                 string          `json:"id"`
	PartyRef           string          `json:"party_ref,omitempty"`
	AccountID          string          `json:"account_id"`
	JournalEntryLineID string          `json:"journal_entry_line_id"`
	Kind               string          `json:"kind"`
	OriginalAmount     decimal.Decimal `json:"original_amount"`
	RemainingAmount    decimal.Decimal `json:"remaining_amount"`
	Currency           string          `json:"currency"`
	JournalEntryID     string          `json:"journal_entry_id"`
	SourceDocumentID   string          `json:"source_document_id,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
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

type AuditRecord struct {
	ID             string
	OrganizationID string
	Action         string
	CommandID      string
	ResourceType   string
	ResourceID     string
	ActorRef       string
	WorkloadRef    string
	RequestID      string
	CorrelationID  string
	TokenID        string
	Outcome        string
	CreatedAt      time.Time
}

// AuditMetadata contains only verified workload identity metadata required to
// attribute a mutation. Transport-specific request and response models must
// map into this dependency-free core type before invoking a use case.
type AuditMetadata struct {
	ActorRef      string
	WorkloadRef   string
	RequestID     string
	CorrelationID string
	TokenID       string
}

func (metadata AuditMetadata) Valid() bool {
	for _, value := range []string{
		metadata.ActorRef,
		metadata.WorkloadRef,
		metadata.RequestID,
		metadata.CorrelationID,
		metadata.TokenID,
	} {
		if strings.TrimSpace(value) != value || value == "" || len(value) > 255 {
			return false
		}
	}
	return true
}

type MoneyLine struct {
	AccountCode      string
	Debit            string
	Credit           string
	Currency         string
	FunctionalAmount string
	Description      string
	OpenItem         bool
	PartyRef         string
}

type SourceReference struct {
	Type    string
	ID      string
	Version int
	Digest  string
}

type PostingCommand struct {
	CommandID              string
	OrganizationID         string
	IdempotencyKey         string
	IdempotencyHash        string
	SourceType             string
	SourceID               string
	SourceVersion          int
	SnapshotDigest         string
	RelatedSource          *SourceReference
	OriginalJournalEntryID string
	EffectiveAt            time.Time
	Description            string
	ExchangeRate           string
	CorrelationID          string
	Audit                  AuditMetadata
	Lines                  []MoneyLine
}

type PostingResult struct {
	JournalEntryID string
	Status         string
	OpenItemIDs    []string
}

type ReversalCommand struct {
	CommandID              string
	OrganizationID         string
	IdempotencyKey         string
	IdempotencyHash        string
	SourceVersion          int
	SnapshotDigest         string
	OriginalJournalEntryID string
	EffectiveAt            time.Time
	Reason                 string
	CorrelationID          string
	Audit                  AuditMetadata
}

// BoundaryCommandMetadata identifies one externally idempotent boundary
// mutation. PayloadHash is the canonical HTTP payload digest, not a digest
// reconstructed from persistence models.
type BoundaryCommandMetadata struct {
	OrganizationID string
	CommandID      string
	IdempotencyKey string
	PayloadHash    string
	Audit          AuditMetadata
}

type ApplicationCommand struct {
	CommandID        string
	OrganizationID   string
	IdempotencyKey   string
	IdempotencyHash  string
	SourceVersion    int
	SnapshotDigest   string
	DebitOpenItemID  string
	CreditOpenItemID string
	Amount           string
	Currency         string
	AppliedAt        time.Time
	CorrelationID    string
	Audit            AuditMetadata
}

type ApplicationReversalCommand struct {
	CommandID       string
	OrganizationID  string
	IdempotencyKey  string
	IdempotencyHash string
	SourceVersion   int
	SnapshotDigest  string
	ApplicationID   string
	ReversedAt      time.Time
	Reason          string
	CorrelationID   string
	Audit           AuditMetadata
}

type AccountType string

const (
	AccountTypeAsset     AccountType = "ASSET"
	AccountTypeLiability AccountType = "LIABILITY"
	AccountTypeEquity    AccountType = "EQUITY"
	AccountTypeRevenue   AccountType = "REVENUE"
	AccountTypeExpense   AccountType = "EXPENSE"
)

func (accountType AccountType) IsDebitNormal() bool {
	return accountType == AccountTypeAsset || accountType == AccountTypeExpense
}

type Account struct {
	ID          string      `json:"id"`
	TenantID    string      `json:"tenant_id"`
	Code        string      `json:"code"`
	Name        string      `json:"name"`
	AccountType AccountType `json:"account_type"`
	ParentID    *string     `json:"parent_id,omitempty"`
	IsActive    bool        `json:"is_active"`
	IsSystem    bool        `json:"is_system"`
	Description string      `json:"description,omitempty"`
	CreatedAt   time.Time   `json:"created_at"`
}

type JournalEntryStatus string

const (
	StatusDraft  JournalEntryStatus = "DRAFT"
	StatusPosted JournalEntryStatus = "POSTED"
	StatusVoided JournalEntryStatus = "VOIDED"
)

type JournalEntry struct {
	ID               string             `json:"id"`
	TenantID         string             `json:"tenant_id"`
	EntryNumber      string             `json:"entry_number"`
	EntryDate        time.Time          `json:"entry_date"`
	Description      string             `json:"description"`
	Reference        string             `json:"reference,omitempty"`
	SourceType       string             `json:"source_type,omitempty"`
	SourceID         *string            `json:"source_id,omitempty"`
	RequiresEvidence bool               `json:"requires_evidence"`
	Status           JournalEntryStatus `json:"status"`
	Lines            []JournalEntryLine `json:"lines"`
	PostedAt         *time.Time         `json:"posted_at,omitempty"`
	PostedBy         *string            `json:"posted_by,omitempty"`
	PostReason       string             `json:"post_reason,omitempty"`
	VoidedAt         *time.Time         `json:"voided_at,omitempty"`
	VoidedBy         *string            `json:"voided_by,omitempty"`
	VoidReason       string             `json:"void_reason,omitempty"`
	CreatedAt        time.Time          `json:"created_at"`
	CreatedBy        string             `json:"created_by"`
}

type JournalEntryLine struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	JournalEntryID string          `json:"journal_entry_id"`
	AccountID      string          `json:"account_id"`
	Account        *Account        `json:"account,omitempty"`
	Description    string          `json:"description,omitempty"`
	DebitAmount    decimal.Decimal `json:"debit_amount"`
	CreditAmount   decimal.Decimal `json:"credit_amount"`
	Currency       string          `json:"currency"`
	ExchangeRate   decimal.Decimal `json:"exchange_rate"`
	BaseDebit      decimal.Decimal `json:"base_debit"`
	BaseCredit     decimal.Decimal `json:"base_credit"`
	VATRate        decimal.Decimal `json:"vat_rate"`
	IsVATInclusive bool            `json:"is_vat_inclusive"`
}

func (entry *JournalEntry) Validate() error {
	if len(entry.Lines) == 0 {
		return errors.New("journal entry must have at least one line")
	}
	totalDebits := decimal.Zero
	totalCredits := decimal.Zero
	for _, line := range entry.Lines {
		if line.DebitAmount.GreaterThan(decimal.Zero) &&
			line.CreditAmount.GreaterThan(decimal.Zero) {
			return errors.New("line cannot have both debit and credit amounts")
		}
		if line.DebitAmount.IsNegative() || line.CreditAmount.IsNegative() {
			return errors.New("amounts cannot be negative")
		}
		if !line.ExchangeRate.IsZero() && line.ExchangeRate.LessThanOrEqual(decimal.Zero) {
			return errors.New("exchange_rate must be positive")
		}
		if line.BaseDebit.IsNegative() || line.BaseCredit.IsNegative() {
			return errors.New("base amounts cannot be negative")
		}
		totalDebits = totalDebits.Add(line.BaseDebit)
		totalCredits = totalCredits.Add(line.BaseCredit)
	}
	if !totalDebits.Equal(totalCredits) {
		return fmt.Errorf(
			"journal entry does not balance: debits=%s, credits=%s",
			totalDebits,
			totalCredits,
		)
	}
	if totalDebits.IsZero() {
		return errors.New("journal entry cannot have zero amounts")
	}
	return nil
}

type AccountBalance struct {
	AccountID     string          `json:"account_id"`
	AccountCode   string          `json:"account_code"`
	AccountName   string          `json:"account_name"`
	AccountType   AccountType     `json:"account_type"`
	DebitBalance  decimal.Decimal `json:"debit_balance"`
	CreditBalance decimal.Decimal `json:"credit_balance"`
	NetBalance    decimal.Decimal `json:"net_balance"`
}

// JournalEntryCursor is the stable keyset boundary for the general ledger.
// It deliberately contains database-neutral domain values; transport adapters
// are responsible for encoding it as an opaque cursor.
type JournalEntryCursor struct {
	EntryDate time.Time
	CreatedAt time.Time
	ID        string
}

// JournalEntryPageRequest describes one keyset page. Limit is the positive
// number of rows the adapter must fetch, so callers request page size + 1 to
// detect a following page without a separate count query.
type JournalEntryPageRequest struct {
	AsOfDate time.Time
	After    *JournalEntryCursor
	Limit    int
}

// LedgerReader is the outbound, read-only port required by the headless
// application. Adapters implement it without importing the application layer.
type LedgerReader interface {
	ListAccounts(context.Context, string, string, bool) ([]Account, error)
	ListJournalEntries(context.Context, string, string, JournalEntryPageRequest) ([]JournalEntry, error)
	GetTrialBalance(context.Context, string, string, time.Time) ([]AccountBalance, error)
}

// TenantResolver maps only explicitly provisioned organizations. Implementors
// must never derive a schema name as a fallback.
type TenantResolver interface {
	Resolve(context.Context, string) (Tenant, error)
}

// BoundaryRepository owns Pymes-specific periods, receipts and open items.
type BoundaryRepository interface {
	Ping(context.Context) error
	LoadCommand(context.Context, string, string, string) (string, json.RawMessage, bool, error)
	SaveCommand(context.Context, string, string, string, string, any) error
	ListPeriods(context.Context, Tenant) ([]Period, error)
	CreatePeriod(context.Context, Tenant, time.Time, time.Time) (Period, error)
	TransitionPeriod(context.Context, Tenant, string, string) (Period, error)
	ApplyOpenItems(context.Context, Tenant, string, string, string, decimal.Decimal, string, time.Time) (OpenItemApplication, error)
	ReverseOpenItemApplication(context.Context, Tenant, string, string, time.Time, string) (OpenItemApplication, error)
	Aging(context.Context, Tenant, string, time.Time) (map[string]any, error)
}

// AtomicPostingRepository persists the source claim, immutable journal entry,
// posted state, open items, receipt and completed audit in one transaction.
type AtomicPostingRepository interface {
	PostAtomic(context.Context, Tenant, PostingCommand) (PostingResult, error)
}

// AtomicReversalRepository creates a compensating entry without mutating the
// original and commits its claim, receipt and completed audit in that same
// transaction.
type AtomicReversalRepository interface {
	ReverseAtomic(context.Context, Tenant, ReversalCommand) (PostingResult, error)
}

// AtomicBoundaryRepository commits each boundary mutation, its canonical
// idempotency receipt and completed audit event in one database transaction.
type AtomicBoundaryRepository interface {
	CreatePeriodAtomic(context.Context, Tenant, BoundaryCommandMetadata, time.Time, time.Time) (Period, bool, error)
	TransitionPeriodAtomic(context.Context, Tenant, BoundaryCommandMetadata, string, string) (Period, bool, error)
	ApplyOpenItemsAtomic(context.Context, Tenant, ApplicationCommand, decimal.Decimal) (OpenItemApplication, bool, error)
	ReverseOpenItemApplicationAtomic(context.Context, Tenant, ApplicationReversalCommand) (OpenItemApplication, bool, error)
}

type AuditRecorder interface {
	RecordAudit(context.Context, AuditRecord) error
}

type AuditReader interface {
	LoadAudit(context.Context, string, string, string) (AuditRecord, bool, error)
}

func PostingSourceUUID(sourceType, sourceID string, version int) string {
	return uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte(fmt.Sprintf("pymes-v3:%s:%s:%d", sourceType, sourceID, version)),
	).String()
}

func LegacyPostingSourceUUID(sourceID string, version int) string {
	return uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte(fmt.Sprintf("pymes-v3:%s:%d", sourceID, version)),
	).String()
}

func PostingOpenItemID(journalEntryID string, lineIndex int) string {
	return uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte(fmt.Sprintf("pymes-v3:open-item:%s:%d", journalEntryID, lineIndex)),
	).String()
}
