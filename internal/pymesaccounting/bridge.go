// Package pymesaccounting is the private, headless boundary used by Pymes v3.
// It deliberately imports only Open Accounting's journal/account primitives;
// UI, public auth and commercial-document modules are not part of this path.
package pymesaccounting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HMB-research/open-accounting/internal/accounting"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

var (
	ErrOrganizationNotProvisioned = errors.New("ORG_NOT_PROVISIONED")
	ErrAccountInactive            = errors.New("ACCOUNT_INACTIVE")
	ErrIdempotencyKeyReused       = errors.New("IDEMPOTENCY_KEY_REUSED")
	ErrPeriodLocked               = errors.New("PERIOD_LOCKED")
)

const sourceType = "PYMES_V3"
const reversalSourceType = "PYMES_V3_REVERSAL"

type Tenant struct {
	SchemaName string
	TenantID   string
	ActorID    string
}

// TenantResolver must use an explicit provisioned-organization mapping. It is
// intentionally unable to derive a schema from an organization ID.
type TenantResolver interface {
	Resolve(context.Context, string) (Tenant, error)
}

type PeriodGuard interface {
	AllowPosting(context.Context, Tenant, time.Time) error
}

// BoundaryRepository is the outbound persistence port for Pymes-specific
// periods, command receipts and open items.
type BoundaryRepository interface {
	Ping(context.Context) error
	AllowPosting(context.Context, Tenant, time.Time) error
	LoadCommand(context.Context, string, string, string) (string, json.RawMessage, bool, error)
	SaveCommand(context.Context, string, string, string, string, any) error
	ListPeriods(context.Context, Tenant) ([]Period, error)
	CreatePeriod(context.Context, Tenant, time.Time, time.Time) (Period, error)
	TransitionPeriod(context.Context, Tenant, string, string) (Period, error)
	CreateOpenItems(context.Context, Tenant, []OpenItem) error
	ApplyOpenItems(context.Context, Tenant, string, string, string, decimal.Decimal, string, time.Time) (OpenItemApplication, error)
	ReverseOpenItemApplication(context.Context, Tenant, string, string, time.Time) (OpenItemApplication, error)
	ReverseJournalOpenItems(context.Context, Tenant, string, string, string, time.Time) ([]string, error)
	Aging(context.Context, Tenant, string, time.Time) (map[string]any, error)
}

type Ledger interface {
	ListAccounts(context.Context, string, string, bool) ([]accounting.Account, error)
	GetJournalEntryBySource(context.Context, string, string, string, string) (*accounting.JournalEntry, error)
	CreateJournalEntry(context.Context, string, *accounting.JournalEntry) error
	UpdateJournalEntryStatus(context.Context, string, string, string, accounting.JournalEntryStatus, string, ...string) error
	VoidJournalEntry(context.Context, string, string, string, string, string, *accounting.JournalEntry) error
}

type reportingLedger interface {
	GetJournalEntryByID(context.Context, string, string, string) (*accounting.JournalEntry, error)
	ListJournalEntries(context.Context, string, string, int) ([]accounting.JournalEntry, error)
	GetTrialBalance(context.Context, string, string, time.Time) ([]accounting.AccountBalance, error)
}

type MoneyLine struct {
	AccountCode string
	Debit       string
	Credit      string
	Currency    string
	Description string
	OpenItem    bool
	PartyRef    string
}

type PostingCommand struct {
	CommandID      string
	OrganizationID string
	SourceType     string
	SourceID       string
	SourceVersion  int
	SnapshotDigest string
	EffectiveAt    time.Time
	Description    string
	CorrelationID  string
	Lines          []MoneyLine
}

type PostingResult struct {
	JournalEntryID string
	Status         string // posted or duplicate
	OpenItemIDs    []string
}

type ReversalCommand struct {
	CommandID              string
	OrganizationID         string
	OriginalJournalEntryID string
	EffectiveAt            time.Time
	Reason                 string
	CorrelationID          string
}

type ApplicationCommand struct {
	CommandID        string
	OrganizationID   string
	DebitOpenItemID  string
	CreditOpenItemID string
	Amount           string
	Currency         string
	AppliedAt        time.Time
	CorrelationID    string
}

type ApplicationReversalCommand struct {
	CommandID      string
	OrganizationID string
	ApplicationID  string
	ReversedAt     time.Time
	Reason         string
	CorrelationID  string
}

type AccountView struct {
	Code       string `json:"code"`
	Name       string `json:"name"`
	Active     bool   `json:"active"`
	NormalSide string `json:"normal_side"`
}

type Bridge struct {
	resolver TenantResolver
	ledger   Ledger
	periods  PeriodGuard
	boundary BoundaryRepository
	now      func() time.Time
}

func NewBridge(resolver TenantResolver, ledger Ledger, periods PeriodGuard, boundary ...BoundaryRepository) *Bridge {
	bridge := &Bridge{resolver: resolver, ledger: ledger, periods: periods, now: time.Now}
	if len(boundary) > 0 {
		bridge.boundary = boundary[0]
	}
	return bridge
}

func (b *Bridge) Post(ctx context.Context, command PostingCommand) (PostingResult, error) {
	if err := validateCommand(command); err != nil {
		return PostingResult{}, err
	}
	tenant, err := b.resolver.Resolve(ctx, command.OrganizationID)
	if err != nil {
		return PostingResult{}, fmt.Errorf("%w: %v", ErrOrganizationNotProvisioned, err)
	}
	if b.periods != nil {
		if err := b.periods.AllowPosting(ctx, tenant, command.EffectiveAt); err != nil {
			return PostingResult{}, fmt.Errorf("%w: %v", ErrPeriodLocked, err)
		}
	}
	if b.boundary != nil {
		if err := b.boundary.AllowPosting(ctx, tenant, command.EffectiveAt); err != nil {
			return PostingResult{}, fmt.Errorf("%w: %v", ErrPeriodLocked, err)
		}
	}

	sourceID := sourceUUID(command.SourceID, command.SourceVersion)
	existing, err := b.ledger.GetJournalEntryBySource(ctx, tenant.SchemaName, tenant.TenantID, sourceType, sourceID)
	if err == nil && existing != nil {
		if existing.Reference != command.SnapshotDigest {
			return PostingResult{}, ErrIdempotencyKeyReused
		}
		return PostingResult{JournalEntryID: existing.ID, Status: "duplicate", OpenItemIDs: openItemIDs(existing.ID, command.Lines)}, nil
	}

	accounts, err := b.ledger.ListAccounts(ctx, tenant.SchemaName, tenant.TenantID, true)
	if err != nil {
		return PostingResult{}, err
	}
	byCode := make(map[string]accounting.Account, len(accounts))
	for _, account := range accounts {
		byCode[account.Code] = account
	}
	entry := &accounting.JournalEntry{
		ID:          uuid.NewString(),
		TenantID:    tenant.TenantID,
		EntryDate:   command.EffectiveAt.UTC(),
		Description: command.Description,
		Reference:   command.SnapshotDigest,
		SourceType:  sourceType,
		SourceID:    stringPointer(sourceID),
		Status:      accounting.StatusDraft,
		CreatedAt:   b.now().UTC(),
		CreatedBy:   tenant.ActorID,
	}
	for index, line := range command.Lines {
		account, found := byCode[line.AccountCode]
		if !found || !account.IsActive {
			return PostingResult{}, fmt.Errorf("%w: %s", ErrAccountInactive, line.AccountCode)
		}
		debit, err := decimal.NewFromString(line.Debit)
		if err != nil {
			return PostingResult{}, fmt.Errorf("invalid debit at line %d: %w", index+1, err)
		}
		credit, err := decimal.NewFromString(line.Credit)
		if err != nil {
			return PostingResult{}, fmt.Errorf("invalid credit at line %d: %w", index+1, err)
		}
		entry.Lines = append(entry.Lines, accounting.JournalEntryLine{ID: uuid.NewString(), JournalEntryID: entry.ID, AccountID: account.ID, Description: line.Description, DebitAmount: debit, CreditAmount: credit, Currency: line.Currency, ExchangeRate: decimal.NewFromInt(1), BaseDebit: debit, BaseCredit: credit})
	}
	if err := entry.Validate(); err != nil {
		return PostingResult{}, fmt.Errorf("UNBALANCED_POSTING: %w", err)
	}
	if err := b.ledger.CreateJournalEntry(ctx, tenant.SchemaName, entry); err != nil {
		return PostingResult{}, err
	}
	if err := b.ledger.UpdateJournalEntryStatus(ctx, tenant.SchemaName, tenant.TenantID, entry.ID, accounting.StatusPosted, tenant.ActorID, "Pymes v3 posting"); err != nil {
		return PostingResult{}, err
	}
	result := PostingResult{JournalEntryID: entry.ID, Status: "posted", OpenItemIDs: openItemIDs(entry.ID, command.Lines)}
	if b.boundary != nil {
		items := make([]OpenItem, 0, len(result.OpenItemIDs))
		for index, line := range command.Lines {
			if !line.OpenItem {
				continue
			}
			debit, debitErr := decimal.NewFromString(line.Debit)
			credit, creditErr := decimal.NewFromString(line.Credit)
			if debitErr != nil || creditErr != nil {
				return PostingResult{}, errors.New("VALIDATION_ERROR")
			}
			kind, amount := "debit", debit
			if credit.GreaterThan(decimal.Zero) {
				kind, amount = "credit", credit
			}
			if amount.LessThanOrEqual(decimal.Zero) {
				return PostingResult{}, errors.New("VALIDATION_ERROR")
			}
			items = append(items, OpenItem{
				ID: deterministicOpenItemID(entry.ID, index), PartyRef: line.PartyRef, Kind: kind,
				OriginalAmount: amount, RemainingAmount: amount, Currency: line.Currency,
				JournalEntryID: entry.ID, SourceDocumentID: command.SourceID, CreatedAt: b.now().UTC(),
			})
		}
		if err := b.boundary.CreateOpenItems(ctx, tenant, items); err != nil {
			return PostingResult{}, err
		}
	}
	return result, nil
}

func (b *Bridge) ListAccounts(ctx context.Context, organizationID string) ([]AccountView, error) {
	tenant, err := b.resolve(ctx, organizationID)
	if err != nil {
		return nil, err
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
		strings.TrimSpace(command.OriginalJournalEntryID) == "" || command.EffectiveAt.IsZero() ||
		strings.TrimSpace(command.Reason) == "" {
		return PostingResult{}, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return PostingResult{}, err
	}
	if err := b.allowPosting(ctx, tenant, command.EffectiveAt); err != nil {
		return PostingResult{}, err
	}
	ledger, ok := b.ledger.(reportingLedger)
	if !ok {
		return PostingResult{}, errors.New("accounting reporting adapter not configured")
	}
	existing, err := b.ledger.GetJournalEntryBySource(ctx, tenant.SchemaName, tenant.TenantID, reversalSourceType, command.OriginalJournalEntryID)
	if err == nil && existing != nil {
		var openItemIDs []string
		if b.boundary != nil {
			openItemIDs, err = b.boundary.ReverseJournalOpenItems(ctx, tenant, command.CommandID, command.OriginalJournalEntryID, existing.ID, command.EffectiveAt)
			if err != nil {
				return PostingResult{}, err
			}
		}
		return PostingResult{JournalEntryID: existing.ID, Status: "duplicate", OpenItemIDs: openItemIDs}, nil
	}
	original, err := ledger.GetJournalEntryByID(ctx, tenant.SchemaName, tenant.TenantID, command.OriginalJournalEntryID)
	if err != nil {
		return PostingResult{}, err
	}
	if original.Status != accounting.StatusPosted {
		return PostingResult{}, errors.New("VALIDATION_ERROR")
	}
	now := b.now().UTC()
	sourceID := original.ID
	reversal := &accounting.JournalEntry{
		ID: uuid.NewString(), TenantID: tenant.TenantID, EntryDate: command.EffectiveAt.UTC(),
		Description: "Reversal: " + command.Reason, Reference: original.ID,
		SourceType: reversalSourceType, SourceID: &sourceID, Status: accounting.StatusPosted,
		PostedAt: &now, PostedBy: &tenant.ActorID, CreatedAt: now, CreatedBy: tenant.ActorID,
	}
	for _, line := range original.Lines {
		reversal.Lines = append(reversal.Lines, accounting.JournalEntryLine{
			ID: uuid.NewString(), JournalEntryID: reversal.ID, AccountID: line.AccountID,
			Description: "Reversal", DebitAmount: line.CreditAmount, CreditAmount: line.DebitAmount,
			Currency: line.Currency, ExchangeRate: line.ExchangeRate, BaseDebit: line.BaseCredit, BaseCredit: line.BaseDebit,
		})
	}
	if err := b.ledger.VoidJournalEntry(ctx, tenant.SchemaName, tenant.TenantID, original.ID, tenant.ActorID, command.Reason, reversal); err != nil {
		return PostingResult{}, err
	}
	var openItemIDs []string
	if b.boundary != nil {
		openItemIDs, err = b.boundary.ReverseJournalOpenItems(ctx, tenant, command.CommandID, original.ID, reversal.ID, command.EffectiveAt)
		if err != nil {
			return PostingResult{}, err
		}
	}
	return PostingResult{JournalEntryID: reversal.ID, Status: "reversed", OpenItemIDs: openItemIDs}, nil
}

func (b *Bridge) ApplyOpenItems(ctx context.Context, command ApplicationCommand) (OpenItemApplication, error) {
	if b.boundary == nil {
		return OpenItemApplication{}, errors.New("accounting boundary not configured")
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
	ledger, ok := b.ledger.(reportingLedger)
	if !ok {
		return nil, errors.New("accounting reporting adapter not configured")
	}
	switch report {
	case "trial_balance":
		balances, err := ledger.GetTrialBalance(ctx, tenant.SchemaName, tenant.TenantID, asOf)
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
		entries, err := ledger.ListJournalEntries(ctx, tenant.SchemaName, tenant.TenantID, 1000)
		if err != nil {
			return nil, err
		}
		filtered := make([]accounting.JournalEntry, 0, len(entries))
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

func (b *Bridge) resolve(ctx context.Context, organizationID string) (Tenant, error) {
	tenant, err := b.resolver.Resolve(ctx, organizationID)
	if err != nil {
		return Tenant{}, fmt.Errorf("%w: %v", ErrOrganizationNotProvisioned, err)
	}
	return tenant, nil
}

func (b *Bridge) allowPosting(ctx context.Context, tenant Tenant, effectiveAt time.Time) error {
	if b.periods != nil {
		if err := b.periods.AllowPosting(ctx, tenant, effectiveAt); err != nil {
			return fmt.Errorf("%w: %v", ErrPeriodLocked, err)
		}
	}
	if b.boundary != nil {
		if err := b.boundary.AllowPosting(ctx, tenant, effectiveAt); err != nil {
			return fmt.Errorf("%w: %v", ErrPeriodLocked, err)
		}
	}
	return nil
}

func validateCommand(command PostingCommand) error {
	if strings.TrimSpace(command.CommandID) == "" || strings.TrimSpace(command.OrganizationID) == "" || strings.TrimSpace(command.SourceID) == "" || command.SourceVersion < 1 || len(command.SnapshotDigest) != 64 || command.EffectiveAt.IsZero() || strings.TrimSpace(command.Description) == "" || len(command.Lines) < 2 {
		return errors.New("VALIDATION_ERROR")
	}
	return nil
}

func sourceUUID(sourceID string, version int) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("pymes-v3:%s:%d", sourceID, version))).String()
}
func stringPointer(value string) *string { return &value }

func deterministicOpenItemID(journalEntryID string, lineIndex int) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("pymes-v3:open-item:%s:%d", journalEntryID, lineIndex))).String()
}

func openItemIDs(journalEntryID string, lines []MoneyLine) []string {
	result := make([]string, 0)
	for index, line := range lines {
		if line.OpenItem {
			result = append(result, deterministicOpenItemID(journalEntryID, index))
		}
	}
	return result
}
