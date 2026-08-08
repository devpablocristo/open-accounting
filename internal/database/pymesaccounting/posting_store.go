package pymesaccountingdb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

type preparedPostingLine struct {
	index        int
	id           string
	accountID    string
	description  string
	debit        decimal.Decimal
	credit       decimal.Decimal
	currency     string
	exchangeRate decimal.Decimal
	baseDebit    decimal.Decimal
	baseCredit   decimal.Decimal
	openItem     bool
	partyRef     string
}

// PostAtomic is the production Pymes posting path. The source claim, journal
// header, posted state, journal lines and open items become visible together,
// or none of them do.
func (s *BoundaryStore) PostAtomic(ctx context.Context, tenant Tenant, command core.PostingCommand) (core.PostingResult, error) {
	if s == nil || s.pool == nil {
		return core.PostingResult{}, errors.New("accounting boundary store not configured")
	}

	sourceID := core.PostingSourceUUID(command.SourceType, command.SourceID, command.SourceVersion)
	payloadHash, err := postingPayloadHash(command)
	if err != nil {
		return core.PostingResult{}, err
	}
	idempotencyKey := strings.TrimSpace(command.IdempotencyKey)
	idempotencyHash := strings.TrimSpace(command.IdempotencyHash)
	if idempotencyKey == "" || len(idempotencyHash) != 64 ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID {
		return core.PostingResult{}, errors.New("VALIDATION_ERROR")
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return core.PostingResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize the same HTTP idempotency key before looking at either the
	// receipt or the source claim. A reused key cannot race a different source
	// into the ledger.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:posting-idempotency:"+tenant.TenantID+":"+idempotencyKey); err != nil {
		return core.PostingResult{}, err
	}
	if result, found, err := loadPostingIdempotency(ctx, tx, tenant, idempotencyKey, idempotencyHash); err != nil {
		return core.PostingResult{}, err
	} else if found {
		result.Status = "duplicate"
		if err := tx.Commit(ctx); err != nil {
			return core.PostingResult{}, err
		}
		return result, nil
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:posting-command:"+tenant.TenantID+":"+command.CommandID); err != nil {
		return core.PostingResult{}, err
	}

	// Serialize only retries for this source. Different sources remain
	// concurrent and are coordinated by the journal-number row below.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:posting:"+tenant.TenantID+":"+core.PostingJournalSourceType+":"+sourceID); err != nil {
		return core.PostingResult{}, err
	}

	if result, found, err := loadPostingClaim(ctx, tx, tenant, command, sourceID, payloadHash); err != nil {
		return core.PostingResult{}, err
	} else if found {
		if err := insertPostingIdempotency(ctx, tx, tenant, idempotencyKey, idempotencyHash, result); err != nil {
			return core.PostingResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return core.PostingResult{}, err
		}
		replayed := result
		replayed.Status = "duplicate"
		return replayed, nil
	}

	// Upgrade compatibility: the first headless prototype did not include
	// SourceType in its UUID. Adopt a matching legacy entry rather than posting
	// it again.
	if result, found, err := adoptLegacyPosting(ctx, tx, tenant, command, sourceID, payloadHash); err != nil {
		return core.PostingResult{}, err
	} else if found {
		if err := insertPostingIdempotency(ctx, tx, tenant, idempotencyKey, idempotencyHash, result); err != nil {
			return core.PostingResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return core.PostingResult{}, err
		}
		replayed := result
		replayed.Status = "duplicate"
		return replayed, nil
	}

	// Replays are resolved above even after a period has closed. New postings
	// take a shared period lock so a close/open transition cannot cross this
	// transaction.
	if err := lockTenantPeriods(ctx, tx, tenant, true); err != nil {
		return core.PostingResult{}, err
	}
	if err := allowPostingTx(ctx, tx, tenant, command.EffectiveAt); err != nil {
		return core.PostingResult{}, fmt.Errorf("%w: %v", core.ErrPeriodLocked, err)
	}
	if err := validatePostingRelationship(ctx, tx, tenant, command); err != nil {
		return core.PostingResult{}, err
	}

	lines, err := preparePostingLines(ctx, tx, tenant, command)
	if err != nil {
		return core.PostingResult{}, err
	}

	entryNumber, err := nextJournalEntryNumber(ctx, tx, tenant)
	if err != nil {
		return core.PostingResult{}, err
	}
	entryID := uuid.NewString()
	now := s.now().UTC()
	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, entry_number, entry_date, description, reference,
			 source_type, source_id, status, posted_at, posted_by, post_reason,
			 created_at, created_by, related_source_type, related_source_id,
			 related_source_version, related_source_digest, original_journal_entry_id)
		VALUES
			($1,$2,$3,$4,$5,$6,$7,$8,'POSTED',$9,$10,$11,$9,$10,$12,$13,$14,$15,$16)`, entries),
		entryID, tenant.TenantID, entryNumber, command.EffectiveAt.UTC(), command.Description,
		command.SnapshotDigest, core.PostingJournalSourceType, sourceID, now, tenant.ActorID,
		"Pymes v3 posting", relatedSourceType(command.RelatedSource),
		relatedSourceID(command.RelatedSource), relatedSourceVersion(command.RelatedSource),
		relatedSourceDigest(command.RelatedSource), nullableString(command.OriginalJournalEntryID)); err != nil {
		return core.PostingResult{}, fmt.Errorf("insert journal entry: %w", err)
	}

	journalLines := qualifiedTable(tenant.SchemaName, "journal_entry_lines")
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	result := core.PostingResult{JournalEntryID: entryID, Status: "posted"}
	for _, line := range lines {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id, tenant_id, journal_entry_id, account_id, description,
				 debit_amount, credit_amount, currency, exchange_rate,
				 base_debit, base_credit)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, journalLines),
			line.id, tenant.TenantID, entryID, line.accountID, line.description,
			line.debit, line.credit, line.currency, line.exchangeRate,
			line.baseDebit, line.baseCredit); err != nil {
			return core.PostingResult{}, fmt.Errorf("insert journal entry line: %w", err)
		}
		if !line.openItem {
			continue
		}
		kind, amount := "debit", line.debit
		if line.credit.GreaterThan(decimal.Zero) {
			kind, amount = "credit", line.credit
		}
		openItemID := core.PostingOpenItemID(entryID, line.index)
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id, party_ref, account_id, journal_entry_line_id, kind,
				 original_amount, remaining_amount, currency, journal_entry_id,
				 source_document_id, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$6,$7,$8,$9,$10)`, openItems),
			openItemID, nullableString(line.partyRef), line.accountID, line.id,
			kind, amount, line.currency, entryID, command.SourceID, now); err != nil {
			return core.PostingResult{}, fmt.Errorf("insert open item: %w", err)
		}
		result.OpenItemIDs = append(result.OpenItemIDs, openItemID)
	}

	if err := insertPostingClaim(ctx, tx, tenant, command, sourceID, payloadHash, result); err != nil {
		return core.PostingResult{}, err
	}
	if err := insertPostingIdempotency(ctx, tx, tenant, idempotencyKey, idempotencyHash, result); err != nil {
		return core.PostingResult{}, err
	}
	if err := s.saveCompletedAudit(
		ctx,
		tx,
		command.OrganizationID,
		command.CommandID,
		command.Audit,
		core.AuditActionPostingCompleted,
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

func postingPayloadHash(command core.PostingCommand) (string, error) {
	payload := struct {
		OrganizationID         string
		SourceType             string
		SourceID               string
		SourceVersion          int
		SnapshotDigest         string
		RelatedSource          *core.SourceReference
		OriginalJournalEntryID string
		EffectiveAt            string
		Description            string
		ExchangeRate           string
		Lines                  []core.MoneyLine
	}{
		OrganizationID:         command.OrganizationID,
		SourceType:             command.SourceType,
		SourceID:               command.SourceID,
		SourceVersion:          command.SourceVersion,
		SnapshotDigest:         command.SnapshotDigest,
		RelatedSource:          command.RelatedSource,
		OriginalJournalEntryID: command.OriginalJournalEntryID,
		EffectiveAt:            command.EffectiveAt.UTC().Format("2006-01-02T15:04:05.999999999Z"),
		Description:            command.Description,
		ExchangeRate:           command.ExchangeRate,
		Lines:                  command.Lines,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func loadPostingIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	key, payloadHash string,
) (core.PostingResult, bool, error) {
	receipts := qualifiedTable(tenant.SchemaName, "pymes_posting_idempotency")
	var storedHash string
	var encoded []byte
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT payload_hash, result
		FROM %s
		WHERE idempotency_key=$1`, receipts), key).Scan(&storedHash, &encoded)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.PostingResult{}, false, nil
	}
	if err != nil {
		return core.PostingResult{}, false, err
	}
	if storedHash != payloadHash {
		return core.PostingResult{}, false, core.ErrIdempotencyKeyReused
	}
	var result core.PostingResult
	if err := json.Unmarshal(encoded, &result); err != nil {
		return core.PostingResult{}, false, err
	}
	return result, true, nil
}

func insertPostingIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	key, payloadHash string,
	result core.PostingResult,
) error {
	canonical := result
	canonical.Status = "posted"
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return err
	}
	receipts := qualifiedTable(tenant.SchemaName, "pymes_posting_idempotency")
	_, err = tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (idempotency_key, payload_hash, result)
		VALUES ($1,$2,$3)`, receipts), key, payloadHash, encoded)
	return err
}

func loadPostingClaim(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.PostingCommand,
	sourceID, payloadHash string,
) (core.PostingResult, bool, error) {
	claims := qualifiedTable(tenant.SchemaName, "pymes_posting_claims")
	type claim struct {
		commandID  *string
		sourceType string
		sourceID   string
		hash       string
		result     []byte
	}
	load := func(predicate string, argument any) (claim, bool, error) {
		var value claim
		err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT command_id::text, journal_source_type, journal_source_id::text,
		       payload_hash, result
		FROM %s
		WHERE %s`, claims, predicate), argument).
			Scan(&value.commandID, &value.sourceType, &value.sourceID, &value.hash, &value.result)
		if errors.Is(err, pgx.ErrNoRows) {
			return claim{}, false, nil
		}
		return value, err == nil, err
	}
	byCommand, commandFound, err := load("command_id=$1", command.CommandID)
	if err != nil {
		return core.PostingResult{}, false, err
	}
	bySource, sourceFound, err := load(
		"journal_source_type='PYMES_V3' AND journal_source_id=$1",
		sourceID,
	)
	if err != nil {
		return core.PostingResult{}, false, err
	}
	if !commandFound && !sourceFound {
		return core.PostingResult{}, false, nil
	}
	if commandFound && sourceFound &&
		(byCommand.sourceType != bySource.sourceType ||
			byCommand.sourceID != bySource.sourceID || byCommand.hash != bySource.hash) {
		return core.PostingResult{}, false, core.ErrIdempotencyKeyReused
	}
	stored := bySource
	if commandFound {
		stored = byCommand
	}
	if stored.commandID == nil || *stored.commandID != command.CommandID ||
		stored.sourceType != core.PostingJournalSourceType ||
		stored.sourceID != sourceID || stored.hash != payloadHash {
		return core.PostingResult{}, false, core.ErrIdempotencyKeyReused
	}
	var result core.PostingResult
	if err := json.Unmarshal(stored.result, &result); err != nil {
		return core.PostingResult{}, false, err
	}
	return result, true, nil
}

func adoptLegacyPosting(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.PostingCommand,
	sourceID, payloadHash string,
) (core.PostingResult, bool, error) {
	legacySourceID := core.LegacyPostingSourceUUID(command.SourceID, command.SourceVersion)
	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	var entryID, reference string
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id::text, COALESCE(reference, '')
		FROM %s
		WHERE tenant_id=$1 AND source_type=$2 AND source_id=$3
		ORDER BY created_at
		LIMIT 1`, entries), tenant.TenantID, core.PostingJournalSourceType, legacySourceID).
		Scan(&entryID, &reference)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.PostingResult{}, false, nil
	}
	if err != nil {
		return core.PostingResult{}, false, err
	}
	if reference != command.SnapshotDigest {
		return core.PostingResult{}, false, core.ErrIdempotencyKeyReused
	}
	result := core.PostingResult{
		JournalEntryID: entryID,
		Status:         "posted",
		OpenItemIDs:    postingOpenItemIDs(entryID, command.Lines),
	}
	if err := insertPostingClaim(ctx, tx, tenant, command, sourceID, payloadHash, result); err != nil {
		return core.PostingResult{}, false, err
	}
	return result, true, nil
}

func insertPostingClaim(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.PostingCommand,
	sourceID, payloadHash string,
	result core.PostingResult,
) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	claims := qualifiedTable(tenant.SchemaName, "pymes_posting_claims")
	_, err = tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(command_id, journal_source_type, journal_source_id, external_source_type,
			 external_source_id, source_version, payload_hash,
			 journal_entry_id, result)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, claims),
		command.CommandID, core.PostingJournalSourceType, sourceID,
		command.SourceType, command.SourceID, command.SourceVersion, payloadHash,
		result.JournalEntryID, encoded)
	return err
}

func preparePostingLines(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.PostingCommand,
) ([]preparedPostingLine, error) {
	normalized, err := core.NormalizePostingCommand(command)
	if err != nil {
		return nil, err
	}
	requestedCodes := make([]string, 0, len(command.Lines))
	for _, line := range command.Lines {
		requestedCodes = append(requestedCodes, strings.TrimSpace(line.AccountCode))
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT id::text, code
		FROM %s
		WHERE tenant_id=$1 AND is_active=true AND code=ANY($2::text[])`,
		qualifiedTable(tenant.SchemaName, "accounts")), tenant.TenantID, requestedCodes)
	if err != nil {
		return nil, err
	}
	accountIDs := make(map[string]string, len(requestedCodes))
	for rows.Next() {
		var id, code string
		if err := rows.Scan(&id, &code); err != nil {
			rows.Close()
			return nil, err
		}
		accountIDs[code] = id
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	lines := make([]preparedPostingLine, 0, len(command.Lines))
	for index, input := range command.Lines {
		code := strings.TrimSpace(input.AccountCode)
		accountID, found := accountIDs[code]
		if !found {
			return nil, fmt.Errorf("%w: %s", core.ErrAccountInactive, code)
		}
		amounts := normalized.Lines[index]
		lines = append(lines, preparedPostingLine{
			index: index, id: uuid.NewString(), accountID: accountID,
			description: input.Description, debit: amounts.Debit, credit: amounts.Credit,
			currency: amounts.Currency, exchangeRate: amounts.ExchangeRate,
			baseDebit: amounts.BaseDebit, baseCredit: amounts.BaseCredit,
			openItem: input.OpenItem, partyRef: input.PartyRef,
		})
	}
	return lines, nil
}

func validatePostingRelationship(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.PostingCommand,
) error {
	if command.RelatedSource == nil {
		return nil
	}
	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	claims := qualifiedTable(tenant.SchemaName, "pymes_posting_claims")
	var valid bool
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1
			FROM %s AS entry
			JOIN %s AS claim ON claim.journal_entry_id=entry.id
			WHERE entry.id=$1
			  AND entry.tenant_id=$2
			  AND entry.status='POSTED'
			  AND claim.external_source_type=$3
			  AND claim.external_source_id=$4
			  AND claim.source_version=$5
			  AND ($6='' OR COALESCE(entry.reference, '')=$6)
		)`, entries, claims),
		command.OriginalJournalEntryID, tenant.TenantID,
		command.RelatedSource.Type, command.RelatedSource.ID,
		command.RelatedSource.Version, command.RelatedSource.Digest).
		Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("VALIDATION_ERROR")
	}
	return nil
}

func relatedSourceType(source *core.SourceReference) any {
	if source == nil {
		return nil
	}
	return strings.TrimSpace(source.Type)
}

func relatedSourceID(source *core.SourceReference) any {
	if source == nil {
		return nil
	}
	return strings.TrimSpace(source.ID)
}

func relatedSourceVersion(source *core.SourceReference) any {
	if source == nil {
		return nil
	}
	return source.Version
}

func relatedSourceDigest(source *core.SourceReference) any {
	if source == nil {
		return nil
	}
	return nullableString(source.Digest)
}

func nextJournalEntryNumber(ctx context.Context, tx pgx.Tx, tenant Tenant) (string, error) {
	sequences := qualifiedTable(tenant.SchemaName, "pymes_journal_sequences")
	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (tenant_id, last_value)
		SELECT $1, COALESCE(MAX(
			CASE
				WHEN entry_number ~ '[0-9]+$'
				THEN CAST(SUBSTRING(entry_number FROM '([0-9]+)$') AS bigint)
				ELSE 0
			END
		), 0)
		FROM %s
		WHERE tenant_id=$1
		ON CONFLICT (tenant_id) DO NOTHING`, sequences, entries), tenant.TenantID); err != nil {
		return "", err
	}
	var value int64
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		UPDATE %s
		SET last_value=GREATEST(
			last_value,
			COALESCE((
				SELECT MAX(
					CASE
						WHEN entry_number ~ '[0-9]+$'
						THEN CAST(SUBSTRING(entry_number FROM '([0-9]+)$') AS bigint)
						ELSE 0
					END
				)
				FROM %s
				WHERE tenant_id=$1
			), 0)
		) + 1
		WHERE tenant_id=$1
		RETURNING last_value`, sequences, entries), tenant.TenantID).Scan(&value); err != nil {
		return "", err
	}
	return fmt.Sprintf("JE-%05d", value), nil
}

func lockTenantPeriods(ctx context.Context, tx pgx.Tx, tenant Tenant, shared bool) error {
	function := "pg_advisory_xact_lock"
	if shared {
		function = "pg_advisory_xact_lock_shared"
	}
	_, err := tx.Exec(ctx, fmt.Sprintf(`SELECT %s(hashtextextended($1, 0))`, function),
		"pymes-v3:period:"+tenant.TenantID)
	return err
}

func allowPostingTx(ctx context.Context, tx pgx.Tx, tenant Tenant, effectiveAt time.Time) error {
	periods := qualifiedTable(tenant.SchemaName, "pymes_periods")
	var total int
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, periods)).Scan(&total); err != nil {
		return err
	}
	if total == 0 {
		return nil
	}
	var status string
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT status
		FROM %s
		WHERE $1::date BETWEEN starts_on AND ends_on
		ORDER BY starts_on DESC
		LIMIT 1`, periods), effectiveAt.UTC()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != "open") {
		return ErrPeriodLocked
	}
	return err
}

func postingOpenItemIDs(journalEntryID string, lines []core.MoneyLine) []string {
	result := make([]string, 0)
	for index, line := range lines {
		if line.OpenItem {
			result = append(result, core.PostingOpenItemID(journalEntryID, index))
		}
	}
	return result
}
