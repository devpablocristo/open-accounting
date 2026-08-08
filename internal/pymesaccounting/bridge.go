// Package pymesaccounting is the private, headless application boundary used
// by Pymes v3. It depends only on inward core and identity contracts; legacy
// UI, public auth, commercial modules and ORM repositories are not on this
// runtime path.
package pymesaccounting

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

var (
	ErrOrganizationNotProvisioned = core.ErrOrganizationNotProvisioned
	ErrServiceUnavailable         = core.ErrServiceUnavailable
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
type AuditMetadata = core.AuditMetadata
type AuditRecorder = core.AuditRecorder
type LedgerReader = core.LedgerReader

type MoneyLine = core.MoneyLine
type SourceReference = core.SourceReference
type PostingCommand = core.PostingCommand
type PostingResult = core.PostingResult
type ReversalCommand = core.ReversalCommand
type BoundaryCommandMetadata = core.BoundaryCommandMetadata
type ApplicationCommand = core.ApplicationCommand
type ApplicationReversalCommand = core.ApplicationReversalCommand
type Account = core.Account
type AccountType = core.AccountType
type JournalEntry = core.JournalEntry
type JournalEntryLine = core.JournalEntryLine
type JournalEntryStatus = core.JournalEntryStatus
type AccountBalance = core.AccountBalance
type JournalEntryCursor = core.JournalEntryCursor
type JournalEntryPageRequest = core.JournalEntryPageRequest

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

const (
	defaultGeneralLedgerPageSize = 200
	maxGeneralLedgerPageSize     = 500
	generalLedgerCursorVersion   = 1
)

type GeneralLedgerPageOptions struct {
	Limit  int
	Cursor string
}

type GeneralLedgerPage struct {
	OrganizationID string         `json:"organization_id"`
	Report         string         `json:"report"`
	AsOf           string         `json:"as_of"`
	Entries        []JournalEntry `json:"entries"`
	NextCursor     string         `json:"next_cursor,omitempty"`
	HasMore        bool           `json:"has_more"`
	GeneratedAt    time.Time      `json:"generated_at"`
}

type generalLedgerCursorPayload struct {
	Version        int    `json:"v"`
	OrganizationID string `json:"o"`
	AsOf           string `json:"a"`
	EntryDate      string `json:"d"`
	CreatedAt      string `json:"c"`
	ID             string `json:"i"`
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

func (b *Bridge) CreatePeriodIdempotent(
	ctx context.Context,
	metadata BoundaryCommandMetadata,
	startsOn, endsOn time.Time,
) (Period, bool, error) {
	if !validBoundaryCommandMetadata(metadata) {
		return Period{}, false, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, metadata.OrganizationID)
	if err != nil {
		return Period{}, false, err
	}
	atomic, ok := b.boundary.(core.AtomicBoundaryRepository)
	if !ok {
		return Period{}, false, errors.New(
			"accounting atomic boundary adapter not configured",
		)
	}
	return atomic.CreatePeriodAtomic(ctx, tenant, metadata, startsOn, endsOn)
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

func (b *Bridge) TransitionPeriodIdempotent(
	ctx context.Context,
	metadata BoundaryCommandMetadata,
	periodID, target string,
) (Period, bool, error) {
	if !validBoundaryCommandMetadata(metadata) || strings.TrimSpace(periodID) == "" {
		return Period{}, false, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, metadata.OrganizationID)
	if err != nil {
		return Period{}, false, err
	}
	atomic, ok := b.boundary.(core.AtomicBoundaryRepository)
	if !ok {
		return Period{}, false, errors.New(
			"accounting atomic boundary adapter not configured",
		)
	}
	return atomic.TransitionPeriodAtomic(ctx, tenant, metadata, periodID, target)
}

func (b *Bridge) Reverse(ctx context.Context, command ReversalCommand) (PostingResult, error) {
	if strings.TrimSpace(command.CommandID) == "" || strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" || len(command.IdempotencyHash) != 64 ||
		command.SourceVersion < 1 || !validPostingDigest(command.SnapshotDigest, true) ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID ||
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
	if !validApplicationUUIDs(command.CommandID, command.DebitOpenItemID, command.CreditOpenItemID) ||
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
	amount, err := core.NormalizeApplicationAmount(command.Amount)
	if err != nil {
		return OpenItemApplication{}, errors.New("VALIDATION_ERROR")
	}
	return b.boundary.ApplyOpenItems(ctx, tenant, command.CommandID, command.DebitOpenItemID,
		command.CreditOpenItemID, amount, command.Currency, command.AppliedAt)
}

func (b *Bridge) ApplyOpenItemsIdempotent(
	ctx context.Context,
	command ApplicationCommand,
) (OpenItemApplication, bool, error) {
	amount, err := b.validateApplicationCommand(ctx, command)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	atomic, ok := b.boundary.(core.AtomicBoundaryRepository)
	if !ok {
		return OpenItemApplication{}, false, errors.New(
			"accounting atomic boundary adapter not configured",
		)
	}
	return atomic.ApplyOpenItemsAtomic(ctx, tenant, command, amount)
}

func (b *Bridge) ReverseOpenItemApplication(ctx context.Context, command ApplicationReversalCommand) (OpenItemApplication, error) {
	if b.boundary == nil {
		return OpenItemApplication{}, errors.New("accounting boundary not configured")
	}
	if !validApplicationUUIDs(command.CommandID, command.ApplicationID) ||
		strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" || command.SourceVersion < 1 ||
		!validPostingDigest(command.SnapshotDigest, true) || strings.TrimSpace(command.CorrelationID) == "" ||
		strings.TrimSpace(command.ApplicationID) == "" || command.ReversedAt.IsZero() || strings.TrimSpace(command.Reason) == "" {
		return OpenItemApplication{}, errors.New("VALIDATION_ERROR")
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return OpenItemApplication{}, err
	}
	return b.boundary.ReverseOpenItemApplication(
		ctx,
		tenant,
		command.CommandID,
		command.ApplicationID,
		command.ReversedAt,
		command.Reason,
	)
}

func (b *Bridge) ReverseOpenItemApplicationIdempotent(
	ctx context.Context,
	command ApplicationReversalCommand,
) (OpenItemApplication, bool, error) {
	if err := validateApplicationReversalCommand(command, true); err != nil {
		return OpenItemApplication{}, false, err
	}
	tenant, err := b.resolve(ctx, command.OrganizationID)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	atomic, ok := b.boundary.(core.AtomicBoundaryRepository)
	if !ok {
		return OpenItemApplication{}, false, errors.New(
			"accounting atomic boundary adapter not configured",
		)
	}
	return atomic.ReverseOpenItemApplicationAtomic(ctx, tenant, command)
}

func (b *Bridge) Report(ctx context.Context, organizationID, report string, asOf time.Time) (any, error) {
	if report == "general_ledger" {
		return b.GeneralLedgerReport(
			ctx,
			organizationID,
			asOf,
			GeneralLedgerPageOptions{Limit: defaultGeneralLedgerPageSize},
		)
	}
	return b.report(ctx, organizationID, report, asOf, GeneralLedgerPageOptions{})
}

func (b *Bridge) GeneralLedgerReport(
	ctx context.Context,
	organizationID string,
	asOf time.Time,
	options GeneralLedgerPageOptions,
) (GeneralLedgerPage, error) {
	if options.Limit == 0 {
		options.Limit = defaultGeneralLedgerPageSize
	}
	value, err := b.report(ctx, organizationID, "general_ledger", asOf, options)
	if err != nil {
		return GeneralLedgerPage{}, err
	}
	page, ok := value.(GeneralLedgerPage)
	if !ok {
		return GeneralLedgerPage{}, errors.New("accounting general ledger response is invalid")
	}
	return page, nil
}

func (b *Bridge) report(
	ctx context.Context,
	organizationID string,
	report string,
	asOf time.Time,
	options GeneralLedgerPageOptions,
) (any, error) {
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
		if options.Limit < 1 || options.Limit > maxGeneralLedgerPageSize {
			return nil, errors.New("VALIDATION_ERROR")
		}
		var after *JournalEntryCursor
		if options.Cursor != "" {
			after, err = decodeGeneralLedgerCursor(
				options.Cursor,
				organizationID,
				asOf,
			)
			if err != nil {
				return nil, err
			}
		}
		fetchLimit := options.Limit + 1
		entries, err := b.ledger.ListJournalEntries(
			ctx,
			tenant.SchemaName,
			tenant.TenantID,
			JournalEntryPageRequest{
				AsOfDate: asOf,
				After:    after,
				Limit:    fetchLimit,
			},
		)
		if err != nil {
			return nil, err
		}
		hasMore := len(entries) > options.Limit
		if hasMore {
			entries = entries[:options.Limit]
		}
		result := GeneralLedgerPage{
			OrganizationID: organizationID,
			Report:         report,
			AsOf:           asOf.Format("2006-01-02"),
			Entries:        entries,
			HasMore:        hasMore,
			GeneratedAt:    b.now().UTC(),
		}
		if hasMore {
			nextCursor, err := encodeGeneralLedgerCursor(
				organizationID,
				asOf,
				entries[len(entries)-1],
			)
			if err != nil {
				return nil, err
			}
			result.NextCursor = nextCursor
		}
		return result, nil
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

func encodeGeneralLedgerCursor(
	organizationID string,
	asOf time.Time,
	entry JournalEntry,
) (string, error) {
	if strings.TrimSpace(organizationID) == "" || asOf.IsZero() || entry.EntryDate.IsZero() ||
		entry.CreatedAt.IsZero() {
		return "", errors.New("VALIDATION_ERROR")
	}
	if _, err := uuid.Parse(entry.ID); err != nil {
		return "", errors.New("VALIDATION_ERROR")
	}
	payload, err := json.Marshal(generalLedgerCursorPayload{
		Version:        generalLedgerCursorVersion,
		OrganizationID: organizationID,
		AsOf:           asOf.UTC().Format("2006-01-02"),
		EntryDate:      entry.EntryDate.UTC().Format("2006-01-02"),
		CreatedAt:      entry.CreatedAt.UTC().Format(time.RFC3339Nano),
		ID:             entry.ID,
	})
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(payload), nil
}

func decodeGeneralLedgerCursor(
	value string,
	organizationID string,
	asOf time.Time,
) (*JournalEntryCursor, error) {
	if len(value) == 0 || len(value) > 2048 || strings.TrimSpace(organizationID) == "" || asOf.IsZero() {
		return nil, errors.New("VALIDATION_ERROR")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, errors.New("VALIDATION_ERROR")
	}
	var payload generalLedgerCursorPayload
	if err := json.Unmarshal(decoded, &payload); err != nil {
		return nil, errors.New("VALIDATION_ERROR")
	}
	if payload.Version != generalLedgerCursorVersion ||
		payload.OrganizationID != organizationID ||
		payload.AsOf != asOf.UTC().Format("2006-01-02") {
		return nil, errors.New("VALIDATION_ERROR")
	}
	entryDate, err := time.Parse("2006-01-02", payload.EntryDate)
	if err != nil {
		return nil, errors.New("VALIDATION_ERROR")
	}
	createdAt, err := time.Parse(time.RFC3339Nano, payload.CreatedAt)
	if err != nil {
		return nil, errors.New("VALIDATION_ERROR")
	}
	if _, err := uuid.Parse(payload.ID); err != nil {
		return nil, errors.New("VALIDATION_ERROR")
	}
	return &JournalEntryCursor{
		EntryDate: entryDate.UTC(),
		CreatedAt: createdAt.UTC(),
		ID:        payload.ID,
	}, nil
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

func (b *Bridge) LoadAudit(
	ctx context.Context,
	organizationID string,
	action string,
	commandID string,
) (AuditRecord, bool, error) {
	reader, ok := b.boundary.(core.AuditReader)
	if !ok {
		return AuditRecord{}, false, nil
	}
	return reader.LoadAudit(ctx, organizationID, action, commandID)
}

func (b *Bridge) resolve(ctx context.Context, organizationID string) (Tenant, error) {
	tenant, err := b.resolver.Resolve(ctx, organizationID)
	if err != nil {
		return Tenant{}, err
	}
	return tenant, nil
}

func validBoundaryCommandMetadata(metadata BoundaryCommandMetadata) bool {
	return strings.TrimSpace(metadata.OrganizationID) != "" &&
		strings.TrimSpace(metadata.CommandID) != "" &&
		strings.TrimSpace(metadata.IdempotencyKey) != "" &&
		validPostingDigest(metadata.PayloadHash, true) &&
		metadata.Audit.Valid()
}

func (b *Bridge) validateApplicationCommand(
	_ context.Context,
	command ApplicationCommand,
) (decimal.Decimal, error) {
	if b.boundary == nil {
		return decimal.Zero, errors.New("accounting boundary not configured")
	}
	if !validApplicationUUIDs(command.CommandID, command.DebitOpenItemID, command.CreditOpenItemID) ||
		strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" ||
		!validPostingDigest(command.IdempotencyHash, true) ||
		command.SourceVersion < 1 ||
		!validPostingDigest(command.SnapshotDigest, true) ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID {
		return decimal.Zero, errors.New("VALIDATION_ERROR")
	}
	amount, err := core.NormalizeApplicationAmount(command.Amount)
	if err != nil {
		return decimal.Zero, errors.New("VALIDATION_ERROR")
	}
	return amount, nil
}

func validateApplicationReversalCommand(
	command ApplicationReversalCommand,
	requireIdempotencyHash bool,
) error {
	if !validApplicationUUIDs(command.CommandID, command.ApplicationID) ||
		strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" ||
		(requireIdempotencyHash && !validPostingDigest(command.IdempotencyHash, true)) ||
		command.SourceVersion < 1 ||
		!validPostingDigest(command.SnapshotDigest, true) ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID ||
		strings.TrimSpace(command.ApplicationID) == "" ||
		command.ReversedAt.IsZero() ||
		strings.TrimSpace(command.Reason) == "" {
		return errors.New("VALIDATION_ERROR")
	}
	return nil
}

func validApplicationUUIDs(values ...string) bool {
	for _, value := range values {
		if _, err := uuid.Parse(strings.TrimSpace(value)); err != nil {
			return false
		}
	}
	return true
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
