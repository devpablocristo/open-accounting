package pymesaccountingdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting"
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
	return s.pool.Ping(ctx)
}

func (s *BoundaryStore) EnsureGlobal(ctx context.Context) error {
	if err := s.Ping(ctx); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS public.pymes_accounting_commands (
			organization_id text NOT NULL,
			operation text NOT NULL,
			idempotency_key text NOT NULL,
			payload_hash text NOT NULL,
			result jsonb NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (organization_id, operation, idempotency_key)
		)`)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS public.pymes_accounting_organizations (
			organization_id text PRIMARY KEY,
			tenant_id uuid NOT NULL UNIQUE REFERENCES public.tenants(id) ON DELETE RESTRICT,
			schema_name text NOT NULL UNIQUE,
			display_name text NOT NULL,
			provisioned_at timestamptz NOT NULL DEFAULT now()
		)`)
	return err
}

func (s *BoundaryStore) EnsureTenant(ctx context.Context, tenant Tenant) error {
	if strings.TrimSpace(tenant.SchemaName) == "" {
		return ErrOrganizationNotProvisioned
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	periods := qualifiedTable(tenant.SchemaName, "pymes_periods")
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id uuid PRIMARY KEY,
			starts_on date NOT NULL,
			ends_on date NOT NULL,
			status text NOT NULL CHECK (status IN ('open', 'soft_closed', 'locked')),
			created_at timestamptz NOT NULL DEFAULT now(),
			updated_at timestamptz NOT NULL DEFAULT now(),
			CHECK (starts_on <= ends_on),
			UNIQUE (starts_on, ends_on)
		)`, periods),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id uuid PRIMARY KEY,
			party_ref text,
			kind text NOT NULL CHECK (kind IN ('debit', 'credit')),
			original_amount numeric NOT NULL CHECK (original_amount > 0),
			remaining_amount numeric NOT NULL CHECK (remaining_amount >= 0),
			currency char(3) NOT NULL,
			journal_entry_id uuid NOT NULL,
			source_document_id text,
			created_at timestamptz NOT NULL,
			UNIQUE (journal_entry_id, id)
		)`, openItems),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id uuid PRIMARY KEY,
			command_id uuid NOT NULL UNIQUE,
			debit_open_item_id uuid NOT NULL REFERENCES %s(id),
			credit_open_item_id uuid NOT NULL REFERENCES %s(id),
			amount numeric NOT NULL CHECK (amount > 0),
			currency char(3) NOT NULL,
			applied_at timestamptz NOT NULL,
			reversal_command_id uuid UNIQUE,
			reversed_at timestamptz,
			created_at timestamptz NOT NULL DEFAULT now()
		)`, applications, openItems, openItems),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS reversal_command_id uuid UNIQUE`, applications),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS reversed_at timestamptz`, applications),
	}
	for _, statement := range statements {
		if _, err = tx.Exec(ctx, statement); err != nil {
			return err
		}
	}
	now := s.now().UTC()
	start := time.Date(now.Year(), time.January, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(now.Year(), time.December, 31, 0, 0, 0, 0, time.UTC)
	if _, err = tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, starts_on, ends_on, status)
		VALUES ($1, $2, $3, 'open')
		ON CONFLICT (starts_on, ends_on) DO NOTHING`, periods), uuid.NewString(), start, end); err != nil {
		return err
	}
	return tx.Commit(ctx)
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
	storedHash, storedResult, found, err := s.LoadCommand(ctx, organizationID, operation, key)
	if err != nil {
		return err
	}
	if !found || storedHash != payloadHash || string(storedResult) != string(encoded) {
		return ErrIdempotencyKeyReused
	}
	return nil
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
	var overlaps bool
	err := s.pool.QueryRow(ctx, fmt.Sprintf(`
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
	_, err = s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, starts_on, ends_on, status)
		VALUES ($1, $2, $3, $4)`, qualifiedTable(tenant.SchemaName, "pymes_periods")),
		period.ID, startsOn, endsOn, period.Status)
	return period, err
}

func (s *BoundaryStore) TransitionPeriod(ctx context.Context, tenant Tenant, periodID, target string) (Period, error) {
	if target != "soft_closed" && target != "locked" {
		return Period{}, ErrInvalidPeriod
	}
	var period Period
	err := s.pool.QueryRow(ctx, fmt.Sprintf(`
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
	return period, err
}

func (s *BoundaryStore) AllowPosting(ctx context.Context, tenant Tenant, effectiveAt time.Time) error {
	var total int
	if err := s.pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, qualifiedTable(tenant.SchemaName, "pymes_periods"))).Scan(&total); err != nil {
		return err
	}
	if total == 0 {
		return nil
	}
	var status string
	err := s.pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT status FROM %s
		WHERE $1::date BETWEEN starts_on AND ends_on
		ORDER BY starts_on DESC LIMIT 1`, qualifiedTable(tenant.SchemaName, "pymes_periods")), effectiveAt.UTC()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != "open") {
		return ErrPeriodLocked
	}
	return err
}

func (s *BoundaryStore) CreateOpenItems(ctx context.Context, tenant Tenant, items []OpenItem) error {
	if len(items) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	table := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	for _, item := range items {
		_, err = tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id, party_ref, kind, original_amount, remaining_amount, currency,
				 journal_entry_id, source_document_id, created_at)
			VALUES ($1,$2,$3,$4,$4,$5,$6,$7,$8)
			ON CONFLICT (id) DO NOTHING`, table),
			item.ID, nullableString(item.PartyRef), item.Kind, item.OriginalAmount,
			item.Currency, item.JournalEntryID, nullableString(item.SourceDocumentID), item.CreatedAt)
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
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

func (s *BoundaryStore) ReverseJournalOpenItems(ctx context.Context, tenant Tenant, commandID, originalJournalEntryID, reversalJournalEntryID string, effectiveAt time.Time) ([]string, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT id::text, COALESCE(party_ref,''), kind, remaining_amount, currency, COALESCE(source_document_id,'')
		FROM %s WHERE journal_entry_id=$1 AND remaining_amount > 0
		ORDER BY id FOR UPDATE`, openItems), originalJournalEntryID)
	if err != nil {
		return nil, err
	}
	type remainder struct {
		id, party, kind, currency, source string
		amount                            decimal.Decimal
	}
	var remainders []remainder
	for rows.Next() {
		var value remainder
		if err := rows.Scan(&value.id, &value.party, &value.kind, &value.amount, &value.currency, &value.source); err != nil {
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
		reversalItemID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:reversal-open-item:"+reversalJournalEntryID+":"+remainder.id)).String()
		opposite := "credit"
		if remainder.kind == "credit" {
			opposite = "debit"
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id,party_ref,kind,original_amount,remaining_amount,currency,journal_entry_id,source_document_id,created_at)
			VALUES ($1,$2,$3,$4,0,$5,$6,$7,$8)
			ON CONFLICT (id) DO NOTHING`, openItems),
			reversalItemID, nullableString(remainder.party), opposite, remainder.amount, remainder.currency,
			reversalJournalEntryID, nullableString(remainder.source), effectiveAt.UTC()); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount=0 WHERE id=$1`, openItems), remainder.id); err != nil {
			return nil, err
		}
		debitID, creditID := remainder.id, reversalItemID
		if remainder.kind == "credit" {
			debitID, creditID = reversalItemID, remainder.id
		}
		applicationCommandID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:reversal-application:"+commandID+":"+remainder.id)).String()
		applicationID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:reversal-application-id:"+commandID+":"+remainder.id)).String()
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s
				(id,command_id,debit_open_item_id,credit_open_item_id,amount,currency,applied_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (command_id) DO NOTHING`, applications),
			applicationID, applicationCommandID, debitID, creditID, remainder.amount, remainder.currency, effectiveAt.UTC()); err != nil {
			return nil, err
		}
		created = append(created, reversalItemID)
	}
	return created, tx.Commit(ctx)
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
