// Package pymesaccounting is the private, headless application boundary used
// by Pymes v3. It depends only on inward core and identity contracts; legacy
// UI, public auth, commercial modules and ORM repositories are not on this
// runtime path.
package pymesaccounting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/shopspring/decimal"
)

var (
	ErrOrganizationNotProvisioned = core.ErrOrganizationNotProvisioned
	ErrAccountInactive            = core.ErrAccountInactive
	ErrIdempotencyKeyReused       = core.ErrIdempotencyKeyReused
	ErrPeriodLocked               = core.ErrPeriodLocked
	ErrUnbalancedPosting          = core.ErrUnbalancedPosting
)

const PostingJournalSourceType = core.PostingJournalSourceType
const ReversalJournalSourceType = core.ReversalJournalSourceType

type Tenant = core.Tenant

type TenantResolver = core.TenantResolver
type BoundaryRepository = core.BoundaryRepository
type AtomicPostingRepository = core.AtomicPostingRepository
type AtomicReversalRepository = core.AtomicReversalRepository

type AuditRecord = core.AuditRecord
type AuditRecorder = core.AuditRecorder
type LedgerReader = core.LedgerReader

type MoneyLine = core.MoneyLine
type SourceReference = core.SourceReference
type PostingCommand = core.PostingCommand
type PostingResult = core.PostingResult
type ReversalCommand = core.ReversalCommand
type ApplicationCommand = core.ApplicationCommand
type ApplicationReversalCommand = core.ApplicationReversalCommand
type Account = core.Account
type AccountType = core.AccountType
type JournalEntry = core.JournalEntry
type JournalEntryLine = core.JournalEntryLine
type JournalEntryStatus = core.JournalEntryStatus
type AccountBalance = core.AccountBalance

const (
	AccountTypeAsset     = core.AccountTypeAsset
	AccountTypeLiability = core.AccountTypeLiability
	AccountTypeEquity    = core.AccountTypeEquity
	AccountTypeRevenue   = core.AccountTypeRevenue
	AccountTypeExpense   = core.AccountTypeExpense
	StatusDraft          = core.StatusDraft
	StatusPosted         = core.StatusPosted
	StatusVoided         = core.StatusVoided
)

type AccountView struct {
	Code       string `json:"code"`
	Name       string `json:"name"`
	Active     bool   `json:"active"`
	NormalSide string `json:"normal_side"`
}

type Bridge struct {
	resolver TenantResolver
	ledger   LedgerReader
	boundary BoundaryRepository
	now      func() time.Time
}

func NewBridge(
	resolver TenantResolver,
	ledger LedgerReader,
	boundary BoundaryRepository,
) *Bridge {
	return &Bridge{
		resolver: resolver,
		ledger:   ledger,
		boundary: boundary,
		now:      time.Now,
	}
}

func (b *Bridge) Post(ctx context.Context, command PostingCommand) (PostingResult, error) {
	if _, err := NormalizePostingCommand(command); err != nil {
		return PostingResult{}, err
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return PostingResult{}, err
	}
	atomic, ok := b.boundary.(AtomicPostingRepository)
	if !ok {
		return PostingResult{}, errors.New(
			"accounting atomic posting adapter not configured",
		)
	}
	return atomic.PostAtomic(ctx, tenant, command)
}

func (b *Bridge) ListAccounts(ctx context.Context, organizationID string) ([]AccountView, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return nil, err
	}
	if b.ledger == nil {
		return nil, errors.New("accounting ledger reader not configured")
	}
	accounts, err := b.ledger.ListAccounts(ctx, tenant.SchemaName, tenant.TenantID, true)
	if err != nil {
		return nil, err
	}
	result := make([]AccountView, 0, len(accounts))
	for _, account := range accounts {
		side := "credit"
		if account.AccountType.IsDebitNormal() {
			side = "debit"
		}
		result = append(result, AccountView{Code: account.Code, Name: account.Name, Active: account.IsActive, NormalSide: side})
	}
	return result, nil
}

func (b *Bridge) ListPeriods(ctx context.Context, organizationID string) ([]Period, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return nil, err
	}
	if b.boundary == nil {
		return nil, errors.New("accounting boundary not configured")
	}
	return b.boundary.ListPeriods(ctx, tenant)
}

func (b *Bridge) CreatePeriod(ctx context.Context, organizationID string, startsOn, endsOn time.Time) (Period, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return Period{}, err
	}
	if b.boundary == nil {
		return Period{}, errors.New("accounting boundary not configured")
	}
	return b.boundary.CreatePeriod(ctx, tenant, startsOn, endsOn)
}

func (b *Bridge) TransitionPeriod(ctx context.Context, organizationID, periodID, target string) (Period, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return Period{}, err
	}
	if b.boundary == nil {
		return Period{}, errors.New("accounting boundary not configured")
	}
	return b.boundary.TransitionPeriod(ctx, tenant, periodID, target)
}

func (b *Bridge) Reverse(ctx context.Context, command ReversalCommand) (PostingResult, error) {
	if strings.TrimSpace(command.CommandID) == "" || strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" || len(command.IdempotencyHash) != 64 ||
		command.SourceVersion < 1 || !validPostingDigest(command.SnapshotDigest, true) ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		strings.TrimSpace(command.OriginalJournalEntryID) == "" || command.EffectiveAt.IsZero() ||
		strings.TrimSpace(command.Reason) == "" {
		return PostingResult{}, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return PostingResult{}, err
	}
	atomic, ok := b.boundary.(AtomicReversalRepository)
	if !ok {
		return PostingResult{}, errors.New(
			"accounting atomic reversal adapter not configured",
		)
	}
	return atomic.ReverseAtomic(ctx, tenant, command)
}

func (b *Bridge) ApplyOpenItems(ctx context.Context, command ApplicationCommand) (OpenItemApplication, error) {
	if b.boundary == nil {
		return OpenItemApplication{}, errors.New("accounting boundary not configured")
	}
	if strings.TrimSpace(command.CommandID) == "" ||
		strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" ||
		command.SourceVersion < 1 ||
		!validPostingDigest(command.SnapshotDigest, true) ||
		strings.TrimSpace(command.CorrelationID) == "" {
		return OpenItemApplication{}, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return OpenItemApplication{}, err
	}
	amount, err := decimal.NewFromString(command.Amount)
	if err != nil {
		return OpenItemApplication{}, errors.New("VALIDATION_ERROR")
	}
	return b.boundary.ApplyOpenItems(ctx, tenant, command.CommandID, command.DebitOpenItemID,
		command.CreditOpenItemID, amount, command.Currency, command.AppliedAt)
}

func (b *Bridge) ReverseOpenItemApplication(ctx context.Context, command ApplicationReversalCommand) (OpenItemApplication, error) {
	if b.boundary == nil {
		return OpenItemApplication{}, errors.New("accounting boundary not configured")
	}
	if strings.TrimSpace(command.CommandID) == "" || strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" || command.SourceVersion < 1 ||
		!validPostingDigest(command.SnapshotDigest, true) || strings.TrimSpace(command.CorrelationID) == "" ||
		strings.TrimSpace(command.ApplicationID) == "" || command.ReversedAt.IsZero() || strings.TrimSpace(command.Reason) == "" {
		return OpenItemApplication{}, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return OpenItemApplication{}, err
	}
	return b.boundary.ReverseOpenItemApplication(ctx, tenant, command.CommandID, command.ApplicationID, command.ReversedAt)
}

func (b *Bridge) Report(ctx context.Context, organizationID, report string, asOf time.Time) (any, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return nil, err
	}
	if b.ledger == nil {
		return nil, errors.New("accounting reporting adapter not configured")
	}
	switch report {
	case "trial_balance":
		balances, err := b.ledger.GetTrialBalance(
			ctx,
			tenant.SchemaName,
			tenant.TenantID,
			asOf,
		)
		if err != nil {
			return nil, err
		}
		totalDebits, totalCredits := decimal.Zero, decimal.Zero
		for _, balance := range balances {
			totalDebits = totalDebits.Add(balance.DebitBalance)
			totalCredits = totalCredits.Add(balance.CreditBalance)
		}
		return map[string]any{
			"organization_id": organizationID, "report": report, "as_of": asOf.Format("2006-01-02"),
			"accounts": balances, "total_debits": totalDebits, "total_credits": totalCredits,
			"is_balanced": totalDebits.Equal(totalCredits), "generated_at": b.now().UTC(),
		}, nil
	case "general_ledger":
		entries, err := b.ledger.ListJournalEntries(
			ctx,
			tenant.SchemaName,
			tenant.TenantID,
			1000,
		)
		if err != nil {
			return nil, err
		}
		filtered := make([]core.JournalEntry, 0, len(entries))
		endOfDay := dateOnly(asOf).Add(24*time.Hour - time.Nanosecond)
		for _, entry := range entries {
			if !entry.EntryDate.After(endOfDay) {
				filtered = append(filtered, entry)
			}
		}
		return map[string]any{
			"organization_id": organizationID, "report": report, "as_of": asOf.Format("2006-01-02"),
			"entries": filtered, "generated_at": b.now().UTC(),
		}, nil
	case "aging_receivables":
		if b.boundary == nil {
			return nil, errors.New("accounting boundary not configured")
		}
		return b.boundary.Aging(ctx, tenant, "debit", asOf)
	case "aging_payables":
		if b.boundary == nil {
			return nil, errors.New("accounting boundary not configured")
		}
		return b.boundary.Aging(ctx, tenant, "credit", asOf)
	default:
		return nil, errors.New("VALIDATION_ERROR")
	}
}

func (b *Bridge) ReplayCommand(ctx context.Context, organizationID, operation, key, payloadHash string, target any) (bool, error) {
	if b.boundary == nil {
		return false, nil
	}
	storedHash, result, found, err := b.boundary.LoadCommand(ctx, organizationID, operation, key)
	if err != nil || !found {
		return false, err
	}
	if storedHash != payloadHash {
		return false, ErrIdempotencyKeyReused
	}
	if err := json.Unmarshal(result, target); err != nil {
		return false, err
	}
	return true, nil
}

func (b *Bridge) RecordCommand(ctx context.Context, organizationID, operation, key, payloadHash string, result any) error {
	if b.boundary == nil {
		return nil
	}
	return b.boundary.SaveCommand(ctx, organizationID, operation, key, payloadHash, result)
}

func (b *Bridge) RecordAudit(ctx context.Context, record AuditRecord) error {
	recorder, ok := b.boundary.(AuditRecorder)
	if !ok {
		return errors.New("accounting audit adapter not configured")
	}
	return recorder.RecordAudit(ctx, record)
}

func (b *Bridge) resolve(ctx context.Context, organizationID string) (Tenant, error) {
	tenant, err := b.resolver.Resolve(ctx, organizationID)
	if err != nil {
		return Tenant{}, fmt.Errorf("%w: %v", ErrOrganizationNotProvisioned, err)
	}
	return tenant, nil
}

// PostingSourceUUID is the stable journal source identity used by the Pymes
// headless persistence adapter. SourceType is deliberately part of the name:
// two bounded contexts may legitimately use the same external source ID.
func PostingSourceUUID(sourceType, sourceID string, version int) string {
	return core.PostingSourceUUID(sourceType, sourceID, version)
}

// LegacyPostingSourceUUID supports an in-place upgrade of journals created by
// the first headless prototype, whose source identity omitted SourceType.
func LegacyPostingSourceUUID(sourceID string, version int) string {
	return core.LegacyPostingSourceUUID(sourceID, version)
}

// PostingOpenItemID returns the stable identity of an open item emitted by a
// posting line. Persistence adapters use it so retries can return canonical
// identifiers without creating duplicate rows.
func PostingOpenItemID(journalEntryID string, lineIndex int) string {
	return core.PostingOpenItemID(journalEntryID, lineIndex)
}
