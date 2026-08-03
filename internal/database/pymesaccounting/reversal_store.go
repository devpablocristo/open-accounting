package pymesaccountingdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shopspring/decimal"
)

type reversalLine struct {
	accountID    string
	description  string
	debit        decimal.Decimal
	credit       decimal.Decimal
	currency     string
	exchangeRate decimal.Decimal
	baseDebit    decimal.Decimal
	baseCredit   decimal.Decimal
}

// ReverseAtomic creates an immutable compensating journal entry. It never
// changes the original journal header or lines. The claim, compensating entry,
// lines and open-item settlement commit in the same transaction.
func (s *BoundaryStore) ReverseAtomic(
	ctx context.Context,
	tenant Tenant,
	command core.ReversalCommand,
) (core.PostingResult, error) {
	if s == nil || s.pool == nil {
		return core.PostingResult{}, errors.New("accounting boundary store not configured")
	}
	if _, err := uuid.Parse(command.CommandID); err != nil {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}
	if _, err := uuid.Parse(command.OriginalJournalEntryID); err != nil {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}
	if strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" ||
		len(command.IdempotencyHash) != 64 ||
		command.SourceVersion < 1 ||
		!validDigest(command.SnapshotDigest) ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID ||
		command.EffectiveAt.IsZero() ||
		strings.TrimSpace(command.Reason) == "" {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return core.PostingResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const idempotencyOperation = "mutation:reversal"
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:reversal-idempotency:"+command.OrganizationID+":"+command.IdempotencyKey); err != nil {
		return core.PostingResult{}, err
	}
	storedHash, encodedReceipt, found, err := loadCommand(
		ctx,
		tx,
		command.OrganizationID,
		idempotencyOperation,
		command.IdempotencyKey,
	)
	if err != nil {
		return core.PostingResult{}, err
	}
	if found {
		if storedHash != command.IdempotencyHash {
			return core.PostingResult{}, core.ErrIdempotencyKeyReused
		}
		var result core.PostingResult
		if err := json.Unmarshal(encodedReceipt, &result); err != nil {
			return core.PostingResult{}, err
		}
		result.Status = "duplicate"
		if err := s.saveCompletedAudit(
			ctx,
			tx,
			command.OrganizationID,
			command.CommandID,
			command.Audit,
			core.AuditActionReversalCompleted,
			"journal_entry",
			result.JournalEntryID,
			"replayed",
		); err != nil {
			return core.PostingResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return core.PostingResult{}, err
		}
		return result, nil
	}

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:reversal:"+tenant.TenantID+":"+command.OriginalJournalEntryID); err != nil {
		return core.PostingResult{}, err
	}

	claims := qualifiedTable(tenant.SchemaName, "pymes_reversal_claims")
	var storedCommandID, claimHash string
	var storedResult []byte
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT command_id::text, payload_hash, result
		FROM %s
		WHERE command_id=$1 OR original_journal_entry_id=$2`, claims),
		command.CommandID, command.OriginalJournalEntryID).
		Scan(&storedCommandID, &claimHash, &storedResult)
	if err == nil {
		if storedCommandID != command.CommandID || claimHash != command.IdempotencyHash {
			return core.PostingResult{}, core.ErrIdempotencyKeyReused
		}
		var result core.PostingResult
		if err := json.Unmarshal(storedResult, &result); err != nil {
			return core.PostingResult{}, err
		}
		result.Status = "duplicate"
		if err := s.saveCompletedAudit(
			ctx,
			tx,
			command.OrganizationID,
			command.CommandID,
			command.Audit,
			core.AuditActionReversalCompleted,
			"journal_entry",
			result.JournalEntryID,
			"replayed",
		); err != nil {
			return core.PostingResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return core.PostingResult{}, err
		}
		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return core.PostingResult{}, err
	}

	if err := lockTenantPeriods(ctx, tx, tenant, true); err != nil {
		return core.PostingResult{}, err
	}
	if err := allowPostingTx(ctx, tx, tenant, command.EffectiveAt); err != nil {
		return core.PostingResult{}, fmt.Errorf("%w: %v", core.ErrPeriodLocked, err)
	}

	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	var originalStatus string
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT status
		FROM %s
		WHERE id=$1 AND tenant_id=$2`, entries), command.OriginalJournalEntryID, tenant.TenantID).
		Scan(&originalStatus); err != nil {
		return core.PostingResult{}, err
	}
	if originalStatus != "POSTED" {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}

	linesTable := qualifiedTable(tenant.SchemaName, "journal_entry_lines")
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT account_id::text, COALESCE(description,''), debit_amount,
		       credit_amount, currency, exchange_rate, base_debit, base_credit
		FROM %s
		WHERE journal_entry_id=$1 AND tenant_id=$2
		ORDER BY id`, linesTable), command.OriginalJournalEntryID, tenant.TenantID)
	if err != nil {
		return core.PostingResult{}, err
	}
	var lines []reversalLine
	for rows.Next() {
		var line reversalLine
		if err := rows.Scan(
			&line.accountID, &line.description, &line.debit, &line.credit,
			&line.currency, &line.exchangeRate, &line.baseDebit, &line.baseCredit,
		); err != nil {
			rows.Close()
			return core.PostingResult{}, err
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return core.PostingResult{}, err
	}
	rows.Close()
	if len(lines) < 2 {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}

	entryNumber, err := nextJournalEntryNumber(ctx, tx, tenant)
	if err != nil {
		return core.PostingResult{}, err
	}
	reversalID := uuid.NewString()
	now := s.now().UTC()
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, entry_number, entry_date, description, reference,
			 source_type, source_id, status, posted_at, posted_by, post_reason,
			 created_at, created_by, original_journal_entry_id)
		VALUES
			($1,$2,$3,$4,'Pymes v3 reversal',$5::text,$6,$5::uuid,'POSTED',$7,$8,
			 'Pymes v3 compensating entry',$7,$8,$5::uuid)`, entries),
		reversalID, tenant.TenantID, entryNumber, command.EffectiveAt.UTC(),
		command.OriginalJournalEntryID, core.ReversalJournalSourceType, now, tenant.ActorID); err != nil {
		return core.PostingResult{}, fmt.Errorf("insert reversal journal entry: %w", err)
	}
	for _, line := range lines {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id, tenant_id, journal_entry_id, account_id, description,
				 debit_amount, credit_amount, currency, exchange_rate,
				 base_debit, base_credit)
			VALUES ($1,$2,$3,$4,'Pymes v3 reversal',$5,$6,$7,$8,$9,$10)`,
			linesTable),
			uuid.NewString(), tenant.TenantID, reversalID, line.accountID,
			line.credit, line.debit, line.currency, line.exchangeRate,
			line.baseCredit, line.baseDebit); err != nil {
			return core.PostingResult{}, fmt.Errorf("insert reversal journal line: %w", err)
		}
	}

	openItemIDs, err := reverseOpenItemsInTx(
		ctx, tx, tenant, command.CommandID, command.OriginalJournalEntryID,
		reversalID, command.EffectiveAt,
	)
	if err != nil {
		return core.PostingResult{}, err
	}
	result := core.PostingResult{
		JournalEntryID: reversalID,
		Status:         "reversed",
		OpenItemIDs:    openItemIDs,
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return core.PostingResult{}, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(command_id, original_journal_entry_id, payload_hash,
			 reversal_journal_entry_id, result)
		VALUES ($1,$2,$3,$4,$5)`, claims),
		command.CommandID, command.OriginalJournalEntryID, command.IdempotencyHash,
		reversalID, encoded); err != nil {
		return core.PostingResult{}, fmt.Errorf("insert reversal claim: %w", err)
	}
	if err := saveCommand(
		ctx,
		tx,
		command.OrganizationID,
		idempotencyOperation,
		command.IdempotencyKey,
		command.IdempotencyHash,
		result,
	); err != nil {
		return core.PostingResult{}, fmt.Errorf("insert reversal idempotency receipt: %w", err)
	}
	if err := s.saveCompletedAudit(
		ctx,
		tx,
		command.OrganizationID,
		command.CommandID,
		command.Audit,
		core.AuditActionReversalCompleted,
		"journal_entry",
		result.JournalEntryID,
		"succeeded",
	); err != nil {
		return core.PostingResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return core.PostingResult{}, err
	}
	return result, nil
}

func reverseOpenItemsInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	commandID string,
	originalJournalEntryID string,
	reversalJournalEntryID string,
	effectiveAt time.Time,
) ([]string, error) {
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT id::text, COALESCE(party_ref,''), kind, remaining_amount,
		       currency, COALESCE(source_document_id,'')
		FROM %s
		WHERE journal_entry_id=$1 AND remaining_amount > 0
		ORDER BY id
		FOR UPDATE`, openItems), originalJournalEntryID)
	if err != nil {
		return nil, err
	}
	type remainder struct {
		id       string
		party    string
		kind     string
		currency string
		source   string
		amount   decimal.Decimal
	}
	var remainders []remainder
	for rows.Next() {
		var value remainder
		if err := rows.Scan(
			&value.id, &value.party, &value.kind, &value.amount,
			&value.currency, &value.source,
		); err != nil {
			rows.Close()
			return nil, err
		}
		remainders = append(remainders, value)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	created := make([]string, 0, len(remainders))
	for _, remainder := range remainders {
		reversalItemID := uuid.NewSHA1(
			uuid.NameSpaceURL,
			[]byte("pymes-v3:reversal-open-item:"+reversalJournalEntryID+":"+remainder.id),
		).String()
		opposite := "credit"
		if remainder.kind == "credit" {
			opposite = "debit"
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id,party_ref,kind,original_amount,remaining_amount,currency,
				 journal_entry_id,source_document_id,created_at)
			VALUES ($1,$2,$3,$4,0,$5,$6,$7,$8)`, openItems),
			reversalItemID, nullableString(remainder.party), opposite,
			remainder.amount, remainder.currency, reversalJournalEntryID,
			nullableString(remainder.source), effectiveAt.UTC()); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx,
			fmt.Sprintf(`UPDATE %s SET remaining_amount=0 WHERE id=$1`, openItems),
			remainder.id); err != nil {
			return nil, err
		}
		debitID, creditID := remainder.id, reversalItemID
		if remainder.kind == "credit" {
			debitID, creditID = reversalItemID, remainder.id
		}
		applicationCommandID := uuid.NewSHA1(
			uuid.NameSpaceURL,
			[]byte("pymes-v3:reversal-application:"+commandID+":"+remainder.id),
		).String()
		applicationID := uuid.NewSHA1(
			uuid.NameSpaceURL,
			[]byte("pymes-v3:reversal-application-id:"+commandID+":"+remainder.id),
		).String()
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id,command_id,debit_open_item_id,credit_open_item_id,
				 amount,currency,applied_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`, applications),
			applicationID, applicationCommandID, debitID, creditID,
			remainder.amount, remainder.currency, effectiveAt.UTC()); err != nil {
			return nil, err
		}
		created = append(created, reversalItemID)
	}
	return created, nil
}

func validDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, character := range value {
		isDigit := character >= '0' && character <= '9'
		isLowerHex := character >= 'a' && character <= 'f'
		isUpperHex := character >= 'A' && character <= 'F'
		if !isDigit && !isLowerHex && !isUpperHex {
			return false
		}
	}
	return true
}
