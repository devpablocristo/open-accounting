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
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// BoundaryStore owns only the Pymes-facing accounting boundary state. Core
// accounts and journal entries continue to be owned by Open Accounting.
type BoundaryStore struct {
	pool *pgxpool.Pool
	now  func() time.Time
}

type Tenant = core.Tenant
type Period = core.Period
type OpenItem = core.OpenItem
type OpenItemApplication = core.OpenItemApplication

var (
	_ core.BoundaryRepository       = (*BoundaryStore)(nil)
	_ core.AtomicPostingRepository  = (*BoundaryStore)(nil)
	_ core.AtomicReversalRepository = (*BoundaryStore)(nil)
	_ core.AuditRecorder            = (*BoundaryStore)(nil)
)

var (
	ErrIdempotencyKeyReused   = core.ErrIdempotencyKeyReused
	ErrInvalidPeriod          = core.ErrInvalidPeriod
	ErrPeriodOverlap          = core.ErrPeriodOverlap
	ErrOpenItemNotFound       = core.ErrOpenItemNotFound
	ErrOpenItemCurrency       = core.ErrOpenItemCurrency
	ErrOpenItemAmountExceeded = core.ErrOpenItemAmountExceeded
)

func NewBoundaryStore(pool *pgxpool.Pool) *BoundaryStore {
	return &BoundaryStore{pool: pool, now: time.Now}
}

func (s *BoundaryStore) Ping(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("accounting boundary store not configured")
	}
	if err := s.pool.Ping(ctx); err != nil {
		return err
	}
	var ready bool
	if err := s.pool.QueryRow(ctx, `
		SELECT
			to_regclass('public.pymes_accounting_organizations') IS NOT NULL
			AND to_regclass('public.pymes_accounting_commands') IS NOT NULL
			AND to_regclass('public.pymes_accounting_audit_events') IS NOT NULL
			AND to_regclass('public.pymes_headless_schema_migrations') IS NOT NULL`).
		Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("headless accounting schema is not migrated")
	}
	return nil
}

func (s *BoundaryStore) LoadCommand(ctx context.Context, organizationID, operation, key string) (string, json.RawMessage, bool, error) {
	var payloadHash string
	var result []byte
	err := s.pool.QueryRow(ctx, `
		SELECT payload_hash, result
		FROM public.pymes_accounting_commands
		WHERE organization_id = $1 AND operation = $2 AND idempotency_key = $3`,
		organizationID, operation, key).Scan(&payloadHash, &result)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	return payloadHash, json.RawMessage(result), true, nil
}

func (s *BoundaryStore) SaveCommand(ctx context.Context, organizationID, operation, key, payloadHash string, result any) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO public.pymes_accounting_commands
			(organization_id, operation, idempotency_key, payload_hash, result)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (organization_id, operation, idempotency_key) DO NOTHING`,
		organizationID, operation, key, payloadHash, encoded)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	storedHash, _, found, err := s.LoadCommand(ctx, organizationID, operation, key)
	if err != nil {
		return err
	}
	if !found || storedHash != payloadHash {
		return ErrIdempotencyKeyReused
	}
	return nil
}

func (s *BoundaryStore) RecordAudit(ctx context.Context, record core.AuditRecord) error {
	if _, err := uuid.Parse(record.ID); err != nil {
		return errors.New("invalid accounting audit identifier")
	}
	if strings.TrimSpace(record.OrganizationID) == "" ||
		strings.TrimSpace(record.Action) == "" ||
		strings.TrimSpace(record.CommandID) == "" ||
		strings.TrimSpace(record.ResourceType) == "" ||
		strings.TrimSpace(record.ResourceID) == "" ||
		strings.TrimSpace(record.ActorRef) == "" ||
		strings.TrimSpace(record.WorkloadRef) == "" ||
		strings.TrimSpace(record.RequestID) == "" ||
		strings.TrimSpace(record.CorrelationID) == "" ||
		strings.TrimSpace(record.TokenID) == "" ||
		(record.Outcome != "succeeded" && record.Outcome != "replayed" && record.Outcome != "rejected") {
		return errors.New("invalid accounting audit record")
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = s.now().UTC()
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO public.pymes_accounting_audit_events
			(id, organization_id, action, command_id, resource_type,
			 resource_id, actor_ref, workload_ref, request_id, correlation_id,
			 token_id, outcome, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (organization_id, action, command_id) DO NOTHING`,
		record.ID, record.OrganizationID, record.Action, record.CommandID,
		record.ResourceType, record.ResourceID, record.ActorRef,
		record.WorkloadRef, record.RequestID, record.CorrelationID,
		record.TokenID, record.Outcome, record.CreatedAt.UTC())
	return err
}

func (s *BoundaryStore) ListPeriods(ctx context.Context, tenant Tenant) ([]Period, error) {
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id::text, starts_on::text, ends_on::text, status
		FROM %s ORDER BY starts_on`, qualifiedTable(tenant.SchemaName, "pymes_periods")))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Period
	for rows.Next() {
		var period Period
		if err := rows.Scan(&period.ID, &period.StartsOn, &period.EndsOn, &period.Status); err != nil {
			return nil, err
		}
		result = append(result, period)
	}
	return result, rows.Err()
}

func (s *BoundaryStore) CreatePeriod(ctx context.Context, tenant Tenant, startsOn, endsOn time.Time) (Period, error) {
	startsOn = dateOnly(startsOn)
	endsOn = dateOnly(endsOn)
	if startsOn.IsZero() || endsOn.IsZero() || startsOn.After(endsOn) {
		return Period{}, ErrInvalidPeriod
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Period{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := lockTenantPeriods(ctx, tx, tenant, false); err != nil {
		return Period{}, err
	}
	var overlaps bool
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1 FROM %s
			WHERE daterange(starts_on, ends_on, '[]') && daterange($1::date, $2::date, '[]')
		)`, qualifiedTable(tenant.SchemaName, "pymes_periods")), startsOn, endsOn).Scan(&overlaps)
	if err != nil {
		return Period{}, err
	}
	if overlaps {
		return Period{}, ErrPeriodOverlap
	}
	period := Period{ID: uuid.NewString(), StartsOn: startsOn.Format("2006-01-02"), EndsOn: endsOn.Format("2006-01-02"), Status: "open"}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, starts_on, ends_on, status)
		VALUES ($1, $2, $3, $4)`, qualifiedTable(tenant.SchemaName, "pymes_periods")),
		period.ID, startsOn, endsOn, period.Status); err != nil {
		return Period{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Period{}, err
	}
	return period, nil
}

func (s *BoundaryStore) TransitionPeriod(ctx context.Context, tenant Tenant, periodID, target string) (Period, error) {
	if target != "soft_closed" && target != "locked" {
		return Period{}, ErrInvalidPeriod
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Period{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := lockTenantPeriods(ctx, tx, tenant, false); err != nil {
		return Period{}, err
	}
	var period Period
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		UPDATE %s
		SET status = $2, updated_at = now()
		WHERE id = $1
		  AND (
			(status = 'open' AND $2 IN ('soft_closed', 'locked'))
			OR (status = 'soft_closed' AND $2 = 'locked')
			OR status = $2
		  )
		RETURNING id::text, starts_on::text, ends_on::text, status`,
		qualifiedTable(tenant.SchemaName, "pymes_periods")), periodID, target).
		Scan(&period.ID, &period.StartsOn, &period.EndsOn, &period.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Period{}, ErrInvalidPeriod
	}
	if err != nil {
		return Period{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Period{}, err
	}
	return period, nil
}

func (s *BoundaryStore) ApplyOpenItems(ctx context.Context, tenant Tenant, commandID, debitID, creditID string, amount decimal.Decimal, currency string, appliedAt time.Time) (OpenItemApplication, error) {
	if amount.LessThanOrEqual(decimal.Zero) || strings.TrimSpace(currency) == "" || appliedAt.IsZero() || debitID == creditID {
		return OpenItemApplication{}, ErrInvalidPeriod
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return OpenItemApplication{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	var existing OpenItemApplication
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id::text, command_id::text, debit_open_item_id::text, credit_open_item_id::text,
		       amount, currency, applied_at
		FROM %s WHERE command_id = $1`, applications), commandID).
		Scan(&existing.ID, &existing.CommandID, &existing.DebitOpenItemID, &existing.CreditOpenItemID,
			&existing.Amount, &existing.Currency, &existing.AppliedAt)
	if err == nil {
		if existing.DebitOpenItemID != debitID || existing.CreditOpenItemID != creditID ||
			!existing.Amount.Equal(amount) || existing.Currency != currency {
			return OpenItemApplication{}, ErrIdempotencyKeyReused
		}
		return existing, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, err
	}

	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	load := func(id string) (OpenItem, error) {
		var item OpenItem
		err := tx.QueryRow(ctx, fmt.Sprintf(`
			SELECT id::text, COALESCE(party_ref,''), kind, original_amount, remaining_amount,
			       currency, journal_entry_id::text, COALESCE(source_document_id,''), created_at
			FROM %s WHERE id = $1 FOR UPDATE`, openItems), id).
			Scan(&item.ID, &item.PartyRef, &item.Kind, &item.OriginalAmount, &item.RemainingAmount,
				&item.Currency, &item.JournalEntryID, &item.SourceDocumentID, &item.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return OpenItem{}, ErrOpenItemNotFound
		}
		return item, err
	}
	debit, err := load(debitID)
	if err != nil {
		return OpenItemApplication{}, err
	}
	credit, err := load(creditID)
	if err != nil {
		return OpenItemApplication{}, err
	}
	if debit.Kind != "debit" || credit.Kind != "credit" {
		return OpenItemApplication{}, ErrOpenItemNotFound
	}
	if debit.Currency != currency || credit.Currency != currency {
		return OpenItemApplication{}, ErrOpenItemCurrency
	}
	if debit.RemainingAmount.LessThan(amount) || credit.RemainingAmount.LessThan(amount) {
		return OpenItemApplication{}, ErrOpenItemAmountExceeded
	}
	debit.RemainingAmount = debit.RemainingAmount.Sub(amount)
	credit.RemainingAmount = credit.RemainingAmount.Sub(amount)
	if _, err = tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount = $2 WHERE id = $1`, openItems), debit.ID, debit.RemainingAmount); err != nil {
		return OpenItemApplication{}, err
	}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount = $2 WHERE id = $1`, openItems), credit.ID, credit.RemainingAmount); err != nil {
		return OpenItemApplication{}, err
	}
	result := OpenItemApplication{
		ID: uuid.NewString(), CommandID: commandID, DebitOpenItemID: debitID, CreditOpenItemID: creditID,
		Amount: amount, Currency: currency, DebitRemainingAmount: debit.RemainingAmount,
		CreditRemainingAmount: credit.RemainingAmount, AppliedAt: appliedAt.UTC(),
	}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, command_id, debit_open_item_id, credit_open_item_id, amount, currency, applied_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, applications),
		result.ID, commandID, debitID, creditID, amount, currency, result.AppliedAt); err != nil {
		return OpenItemApplication{}, err
	}
	return result, tx.Commit(ctx)
}

func (s *BoundaryStore) ReverseOpenItemApplication(ctx context.Context, tenant Tenant, commandID, applicationID string, reversedAt time.Time) (OpenItemApplication, error) {
	if strings.TrimSpace(commandID) == "" || strings.TrimSpace(applicationID) == "" || reversedAt.IsZero() {
		return OpenItemApplication{}, ErrInvalidPeriod
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return OpenItemApplication{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	var result OpenItemApplication
	var priorCommand *string
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id::text, command_id::text, debit_open_item_id::text, credit_open_item_id::text,
		       amount, currency, applied_at, reversal_command_id::text, reversed_at
		FROM %s WHERE id = $1 FOR UPDATE`, applications), applicationID).
		Scan(&result.ID, &result.CommandID, &result.DebitOpenItemID, &result.CreditOpenItemID,
			&result.Amount, &result.Currency, &result.AppliedAt, &priorCommand, &result.ReversedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, ErrOpenItemNotFound
	}
	if err != nil {
		return OpenItemApplication{}, err
	}
	if priorCommand != nil {
		if *priorCommand != commandID {
			return OpenItemApplication{}, ErrIdempotencyKeyReused
		}
		return result, tx.Commit(ctx)
	}
	var debitRemaining, creditRemaining decimal.Decimal
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT remaining_amount FROM %s WHERE id=$1 FOR UPDATE`, openItems), result.DebitOpenItemID).Scan(&debitRemaining); err != nil {
		return OpenItemApplication{}, err
	}
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT remaining_amount FROM %s WHERE id=$1 FOR UPDATE`, openItems), result.CreditOpenItemID).Scan(&creditRemaining); err != nil {
		return OpenItemApplication{}, err
	}
	debitRemaining = debitRemaining.Add(result.Amount)
	creditRemaining = creditRemaining.Add(result.Amount)
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount=$2 WHERE id=$1`, openItems), result.DebitOpenItemID, debitRemaining); err != nil {
		return OpenItemApplication{}, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount=$2 WHERE id=$1`, openItems), result.CreditOpenItemID, creditRemaining); err != nil {
		return OpenItemApplication{}, err
	}
	reversedAt = reversedAt.UTC()
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET reversal_command_id=$2,reversed_at=$3 WHERE id=$1`, applications), result.ID, commandID, reversedAt); err != nil {
		return OpenItemApplication{}, err
	}
	result.DebitRemainingAmount, result.CreditRemainingAmount, result.ReversedAt = debitRemaining, creditRemaining, &reversedAt
	return result, tx.Commit(ctx)
}

func (s *BoundaryStore) Aging(ctx context.Context, tenant Tenant, kind string, asOf time.Time) (map[string]any, error) {
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id::text, COALESCE(party_ref,''), kind, original_amount, remaining_amount,
		       currency, journal_entry_id::text, COALESCE(source_document_id,''), created_at
		FROM %s
		WHERE kind = $1 AND remaining_amount > 0 AND created_at::date <= $2::date
		ORDER BY party_ref, created_at`, qualifiedTable(tenant.SchemaName, "pymes_open_items")), kind, asOf)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]OpenItem, 0)
	totals := map[string]decimal.Decimal{}
	for rows.Next() {
		var item OpenItem
		if err := rows.Scan(&item.ID, &item.PartyRef, &item.Kind, &item.OriginalAmount, &item.RemainingAmount,
			&item.Currency, &item.JournalEntryID, &item.SourceDocumentID, &item.CreatedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
		totals[item.Currency] = totals[item.Currency].Add(item.RemainingAmount)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return map[string]any{
		"as_of":        asOf.UTC().Format("2006-01-02"),
		"kind":         kind,
		"items":        items,
		"totals":       totals,
		"generated_at": s.now().UTC(),
	}, nil
}

func qualifiedTable(schema, table string) string {
	return pgx.Identifier{schema, table}.Sanitize()
}

func dateOnly(value time.Time) time.Time {
	if value.IsZero() {
		return value
	}
	value = value.UTC()
	return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, time.UTC)
}

func nullableString(value string) any {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return value
}
