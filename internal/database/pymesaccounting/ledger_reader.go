package pymesaccountingdb

import (
	"context"
	"fmt"
	"time"

	"github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/google/uuid"
)

var _ core.LedgerReader = (*BoundaryStore)(nil)

const maxJournalEntryFetchLimit = 501

// ListAccounts reads the chart of accounts directly through PGX. Keeping this
// adapter in the headless database package prevents the runtime from importing
// the legacy GORM repository and its unrelated module graph.
func (s *BoundaryStore) ListAccounts(
	ctx context.Context,
	schemaName string,
	tenantID string,
	activeOnly bool,
) ([]core.Account, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("accounting boundary store not configured")
	}
	activePredicate := ""
	if activeOnly {
		activePredicate = " AND is_active"
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id::text, tenant_id::text, code, name, account_type,
		       parent_id::text, is_active, is_system,
		       COALESCE(description, ''), created_at
		FROM %s
		WHERE tenant_id = $1%s
		ORDER BY code`,
		qualifiedTable(schemaName, "accounts"),
		activePredicate,
	), tenantID)
	if err != nil {
		return nil, fmt.Errorf("list accounts: %w", err)
	}
	defer rows.Close()

	accounts := make([]core.Account, 0)
	for rows.Next() {
		var account core.Account
		if err := rows.Scan(
			&account.ID,
			&account.TenantID,
			&account.Code,
			&account.Name,
			&account.AccountType,
			&account.ParentID,
			&account.IsActive,
			&account.IsSystem,
			&account.Description,
			&account.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan account: %w", err)
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list accounts: %w", err)
	}
	return accounts, nil
}

// ListJournalEntries reads journal headers and lines in two bounded queries.
// Every predicate includes tenant_id even though schemas are tenant-specific,
// preserving defense in depth and compatibility with the existing model.
func (s *BoundaryStore) ListJournalEntries(
	ctx context.Context,
	schemaName string,
	tenantID string,
	page core.JournalEntryPageRequest,
) ([]core.JournalEntry, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("accounting boundary store not configured")
	}
	if page.AsOfDate.IsZero() {
		return nil, fmt.Errorf("list journal entries: as-of date is required")
	}
	if page.Limit < 1 || page.Limit > maxJournalEntryFetchLimit {
		return nil, fmt.Errorf(
			"list journal entries: limit must be between 1 and %d",
			maxJournalEntryFetchLimit,
		)
	}
	queryArguments := []any{tenantID, page.AsOfDate.UTC()}
	pagePredicate := ""
	limitPlaceholder := 3
	if page.After != nil {
		if page.After.EntryDate.IsZero() || page.After.CreatedAt.IsZero() {
			return nil, fmt.Errorf("list journal entries: cursor boundary is incomplete")
		}
		cursorID, err := uuid.Parse(page.After.ID)
		if err != nil {
			return nil, fmt.Errorf("list journal entries: invalid cursor id: %w", err)
		}
		pagePredicate = `
		  AND (entry_date, created_at, id) < ($3::date, $4::timestamptz, $5::uuid)`
		queryArguments = append(
			queryArguments,
			page.After.EntryDate.UTC(),
			page.After.CreatedAt.UTC(),
			cursorID,
		)
		limitPlaceholder = 6
	}
	queryArguments = append(queryArguments, page.Limit)
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id::text, tenant_id::text, entry_number, entry_date,
		       description, COALESCE(reference, ''),
		       COALESCE(source_type, ''), source_id::text,
		       requires_evidence, status, posted_at, posted_by::text,
		       COALESCE(post_reason, ''), voided_at, voided_by::text,
		       COALESCE(void_reason, ''), created_at, created_by::text
		FROM %s
		WHERE tenant_id = $1
		  AND entry_date <= $2::date%s
		ORDER BY entry_date DESC, created_at DESC, id DESC
		LIMIT $%d`,
		qualifiedTable(schemaName, "journal_entries"),
		pagePredicate,
		limitPlaceholder,
	), queryArguments...)
	if err != nil {
		return nil, fmt.Errorf("list journal entries: %w", err)
	}
	defer rows.Close()

	entries := make([]core.JournalEntry, 0)
	entryIDs := make([]uuid.UUID, 0)
	entryIndex := make(map[string]int)
	for rows.Next() {
		var entry core.JournalEntry
		if err := rows.Scan(
			&entry.ID,
			&entry.TenantID,
			&entry.EntryNumber,
			&entry.EntryDate,
			&entry.Description,
			&entry.Reference,
			&entry.SourceType,
			&entry.SourceID,
			&entry.RequiresEvidence,
			&entry.Status,
			&entry.PostedAt,
			&entry.PostedBy,
			&entry.PostReason,
			&entry.VoidedAt,
			&entry.VoidedBy,
			&entry.VoidReason,
			&entry.CreatedAt,
			&entry.CreatedBy,
		); err != nil {
			return nil, fmt.Errorf("scan journal entry: %w", err)
		}
		id, err := uuid.Parse(entry.ID)
		if err != nil {
			return nil, fmt.Errorf("invalid stored journal entry id: %w", err)
		}
		entryIndex[entry.ID] = len(entries)
		entryIDs = append(entryIDs, id)
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list journal entries: %w", err)
	}
	if len(entries) == 0 {
		return entries, nil
	}

	lineRows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id::text, tenant_id::text, journal_entry_id::text,
		       account_id::text, COALESCE(description, ''),
		       debit_amount, credit_amount, currency, exchange_rate,
		       base_debit, base_credit, vat_rate, is_vat_inclusive
		FROM %s
		WHERE tenant_id = $1
		  AND journal_entry_id = ANY($2::uuid[])
		ORDER BY journal_entry_id, id`,
		qualifiedTable(schemaName, "journal_entry_lines"),
	), tenantID, entryIDs)
	if err != nil {
		return nil, fmt.Errorf("list journal entry lines: %w", err)
	}
	defer lineRows.Close()
	for lineRows.Next() {
		var line core.JournalEntryLine
		if err := lineRows.Scan(
			&line.ID,
			&line.TenantID,
			&line.JournalEntryID,
			&line.AccountID,
			&line.Description,
			&line.DebitAmount,
			&line.CreditAmount,
			&line.Currency,
			&line.ExchangeRate,
			&line.BaseDebit,
			&line.BaseCredit,
			&line.VATRate,
			&line.IsVATInclusive,
		); err != nil {
			return nil, fmt.Errorf("scan journal entry line: %w", err)
		}
		if index, ok := entryIndex[line.JournalEntryID]; ok {
			entries[index].Lines = append(entries[index].Lines, line)
		}
	}
	if err := lineRows.Err(); err != nil {
		return nil, fmt.Errorf("list journal entry lines: %w", err)
	}
	return entries, nil
}

// GetTrialBalance returns posted balances using the same accounting semantics
// as the legacy repository, but without depending on GORM or shared models.
func (s *BoundaryStore) GetTrialBalance(
	ctx context.Context,
	schemaName string,
	tenantID string,
	asOfDate time.Time,
) ([]core.AccountBalance, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("accounting boundary store not configured")
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT a.id::text, a.code, a.name, a.account_type,
		       COALESCE(SUM(jel.base_debit), 0),
		       COALESCE(SUM(jel.base_credit), 0),
		       CASE
		         WHEN a.account_type IN ('ASSET', 'EXPENSE')
		           THEN COALESCE(SUM(jel.base_debit), 0) -
		                COALESCE(SUM(jel.base_credit), 0)
		         ELSE COALESCE(SUM(jel.base_credit), 0) -
		              COALESCE(SUM(jel.base_debit), 0)
		       END
		FROM %s AS je
		JOIN %s AS jel
		  ON jel.journal_entry_id = je.id
		 AND jel.tenant_id = je.tenant_id
		JOIN %s AS a
		  ON a.id = jel.account_id
		 AND a.tenant_id = jel.tenant_id
		WHERE je.tenant_id = $1
		  AND je.entry_date <= $2
		  AND je.status = $3
		GROUP BY a.id, a.code, a.name, a.account_type
		HAVING COALESCE(SUM(jel.base_debit), 0) <> 0
		    OR COALESCE(SUM(jel.base_credit), 0) <> 0
		ORDER BY a.code`,
		qualifiedTable(schemaName, "journal_entries"),
		qualifiedTable(schemaName, "journal_entry_lines"),
		qualifiedTable(schemaName, "accounts"),
	), tenantID, asOfDate, core.StatusPosted)
	if err != nil {
		return nil, fmt.Errorf("get trial balance: %w", err)
	}
	defer rows.Close()

	balances := make([]core.AccountBalance, 0)
	for rows.Next() {
		var balance core.AccountBalance
		if err := rows.Scan(
			&balance.AccountID,
			&balance.AccountCode,
			&balance.AccountName,
			&balance.AccountType,
			&balance.DebitBalance,
			&balance.CreditBalance,
			&balance.NetBalance,
		); err != nil {
			return nil, fmt.Errorf("scan trial balance: %w", err)
		}
		balances = append(balances, balance)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get trial balance: %w", err)
	}
	return balances, nil
}
