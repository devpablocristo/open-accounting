package pymesaccountingdb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	_ core.AtomicBoundaryRepository = (*BoundaryStore)(nil)
	_ core.AtomicPostingRepository  = (*BoundaryStore)(nil)
	_ core.AtomicReversalRepository = (*BoundaryStore)(nil)
	_ core.AuditRecorder            = (*BoundaryStore)(nil)
	_ core.AuditReader              = (*BoundaryStore)(nil)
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
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM public.pymes_headless_schema_migrations
			WHERE version = '006_headless_open_item_semantics'
		)`).
		Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New(
			"headless accounting schema is missing 006_headless_open_item_semantics",
		)
	}
	return nil
}

func (s *BoundaryStore) LoadCommand(ctx context.Context, organizationID, operation, key string) (string, json.RawMessage, bool, error) {
	return loadCommand(ctx, s.pool, organizationID, operation, key)
}

type commandQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func loadCommand(
	ctx context.Context,
	querier commandQuerier,
	organizationID, operation, key string,
) (string, json.RawMessage, bool, error) {
	var payloadHash string
	var result []byte
	err := querier.QueryRow(ctx, `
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
	return saveCommand(ctx, s.pool, organizationID, operation, key, payloadHash, result)
}

type commandExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type commandStore interface {
	commandQuerier
	commandExecutor
}

func saveCommand(
	ctx context.Context,
	store commandStore,
	organizationID, operation, key, payloadHash string,
	result any,
) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	tag, err := store.Exec(ctx, `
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
	storedHash, _, found, err := loadCommand(ctx, store, organizationID, operation, key)
	if err != nil {
		return err
	}
	if !found || storedHash != payloadHash {
		return ErrIdempotencyKeyReused
	}
	return nil
}

func executeBoundaryCommand[T any](
	ctx context.Context,
	store *BoundaryStore,
	metadata core.BoundaryCommandMetadata,
	operation string,
	auditAction string,
	auditResourceType string,
	auditResourceID func(T) string,
	mutate func(pgx.Tx) (T, bool, error),
) (T, bool, error) {
	var zero T
	if store == nil || store.pool == nil {
		return zero, false, errors.New("accounting boundary store not configured")
	}
	metadata.OrganizationID = strings.TrimSpace(metadata.OrganizationID)
	metadata.IdempotencyKey = strings.TrimSpace(metadata.IdempotencyKey)
	metadata.PayloadHash = strings.TrimSpace(metadata.PayloadHash)
	if metadata.OrganizationID == "" ||
		strings.TrimSpace(metadata.CommandID) == "" ||
		metadata.IdempotencyKey == "" ||
		!validDigest(metadata.PayloadHash) ||
		!metadata.Audit.Valid() {
		return zero, false, core.ErrInvalidPeriod
	}
	tx, err := store.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return zero, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:boundary:"+metadata.OrganizationID+":"+operation+":"+metadata.IdempotencyKey,
	); err != nil {
		return zero, false, err
	}
	storedHash, encoded, found, err := loadCommand(
		ctx,
		tx,
		metadata.OrganizationID,
		operation,
		metadata.IdempotencyKey,
	)
	if err != nil {
		return zero, false, err
	}
	if found {
		if storedHash != metadata.PayloadHash {
			return zero, false, core.ErrIdempotencyKeyReused
		}
		var result T
		if err := json.Unmarshal(encoded, &result); err != nil {
			return zero, false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return zero, false, err
		}
		return result, true, nil
	}

	result, mutationReplayed, err := mutate(tx)
	if err != nil {
		return zero, false, err
	}
	if err := saveCommand(
		ctx,
		tx,
		metadata.OrganizationID,
		operation,
		metadata.IdempotencyKey,
		metadata.PayloadHash,
		result,
	); err != nil {
		return zero, false, err
	}
	if !mutationReplayed {
		if err := store.saveCompletedAudit(
			ctx,
			tx,
			metadata.OrganizationID,
			metadata.CommandID,
			metadata.Audit,
			auditAction,
			auditResourceType,
			auditResourceID(result),
			"succeeded",
		); err != nil {
			return zero, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, false, err
	}
	return result, mutationReplayed, nil
}

func (s *BoundaryStore) RecordAudit(ctx context.Context, record core.AuditRecord) error {
	if s == nil || s.pool == nil {
		return errors.New("accounting boundary store not configured")
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = s.now().UTC()
	}
	return saveAudit(ctx, s.pool, record)
}

func (s *BoundaryStore) LoadAudit(
	ctx context.Context,
	organizationID string,
	action string,
	commandID string,
) (core.AuditRecord, bool, error) {
	if s == nil || s.pool == nil {
		return core.AuditRecord{}, false, errors.New("accounting boundary store not configured")
	}
	var record core.AuditRecord
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, organization_id, action, command_id, resource_type,
		       resource_id, actor_ref, COALESCE(workload_ref,''),
		       COALESCE(request_id,''), COALESCE(correlation_id,''),
		       COALESCE(token_id,''), outcome, created_at
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1 AND action=$2 AND command_id=$3`,
		organizationID, action, commandID,
	).Scan(
		&record.ID, &record.OrganizationID, &record.Action, &record.CommandID,
		&record.ResourceType, &record.ResourceID, &record.ActorRef,
		&record.WorkloadRef, &record.RequestID, &record.CorrelationID,
		&record.TokenID, &record.Outcome, &record.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return core.AuditRecord{}, false, nil
	}
	return record, err == nil, err
}

func saveAudit(
	ctx context.Context,
	store commandStore,
	record core.AuditRecord,
) error {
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
		return errors.New("invalid accounting audit record")
	}
	tag, err := store.Exec(ctx, `
		INSERT INTO public.pymes_accounting_audit_events
			(id, organization_id, action, command_id, resource_type,
			 resource_id, actor_ref, workload_ref, request_id, correlation_id,
			 token_id, outcome, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT DO NOTHING`,
		record.ID, record.OrganizationID, record.Action, record.CommandID,
		record.ResourceType, record.ResourceID, record.ActorRef,
		record.WorkloadRef, record.RequestID, record.CorrelationID,
		record.TokenID, record.Outcome, record.CreatedAt.UTC())
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var existing core.AuditRecord
	err = store.QueryRow(ctx, `
		SELECT resource_type, resource_id, actor_ref,
		       COALESCE(workload_ref,''), COALESCE(request_id,''),
		       COALESCE(correlation_id,''), COALESCE(token_id,''), outcome
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1 AND action=$2 AND command_id=$3
		  AND ($2 NOT LIKE '%.replayed' OR (request_id=$4 AND token_id=$5))`,
		record.OrganizationID, record.Action, record.CommandID,
		record.RequestID, record.TokenID,
	).Scan(
		&existing.ResourceType, &existing.ResourceID, &existing.ActorRef,
		&existing.WorkloadRef, &existing.RequestID, &existing.CorrelationID,
		&existing.TokenID, &existing.Outcome,
	)
	if err != nil {
		return err
	}
	if existing.ResourceType != record.ResourceType ||
		existing.ResourceID != record.ResourceID ||
		existing.ActorRef != record.ActorRef ||
		existing.WorkloadRef != record.WorkloadRef ||
		existing.RequestID != record.RequestID ||
		existing.CorrelationID != record.CorrelationID ||
		existing.TokenID != record.TokenID ||
		existing.Outcome != record.Outcome {
		return core.ErrIdempotencyKeyReused
	}
	return nil
}

func (s *BoundaryStore) saveCompletedAudit(
	ctx context.Context,
	store commandStore,
	organizationID string,
	commandID string,
	metadata core.AuditMetadata,
	action string,
	resourceType string,
	resourceID string,
	outcome string,
) error {
	recordID := uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte(
			"pymes-v3:accounting-audit:"+
				organizationID+":"+action+":"+commandID,
		),
	).String()
	return saveAudit(ctx, store, core.AuditRecord{
		ID: recordID, OrganizationID: organizationID,
		Action: action, CommandID: commandID,
		ResourceType: resourceType, ResourceID: resourceID,
		ActorRef: metadata.ActorRef, WorkloadRef: metadata.WorkloadRef,
		RequestID: metadata.RequestID, CorrelationID: metadata.CorrelationID,
		TokenID: metadata.TokenID, Outcome: outcome, CreatedAt: s.now().UTC(),
	})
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
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Period{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	period, err := createPeriodInTx(ctx, tx, tenant, startsOn, endsOn)
	if err != nil {
		return Period{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Period{}, err
	}
	return period, nil
}

func (s *BoundaryStore) CreatePeriodAtomic(
	ctx context.Context,
	tenant Tenant,
	metadata core.BoundaryCommandMetadata,
	startsOn, endsOn time.Time,
) (Period, bool, error) {
	return executeBoundaryCommand(
		ctx,
		s,
		metadata,
		"create_period",
		core.AuditActionPeriodCreateCompleted,
		"period",
		func(result Period) string { return result.ID },
		func(tx pgx.Tx) (Period, bool, error) {
			result, err := createPeriodInTx(ctx, tx, tenant, startsOn, endsOn)
			return result, false, err
		},
	)
}

func createPeriodInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	startsOn, endsOn time.Time,
) (Period, error) {
	startsOn = dateOnly(startsOn)
	endsOn = dateOnly(endsOn)
	if startsOn.IsZero() || endsOn.IsZero() || startsOn.After(endsOn) {
		return Period{}, ErrInvalidPeriod
	}
	if err := lockTenantPeriods(ctx, tx, tenant, false); err != nil {
		return Period{}, err
	}
	var overlaps bool
	err := tx.QueryRow(ctx, fmt.Sprintf(`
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
	return period, nil
}

func (s *BoundaryStore) TransitionPeriod(ctx context.Context, tenant Tenant, periodID, target string) (Period, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Period{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	period, err := transitionPeriodInTx(ctx, tx, tenant, periodID, target)
	if err != nil {
		return Period{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Period{}, err
	}
	return period, nil
}

func (s *BoundaryStore) TransitionPeriodAtomic(
	ctx context.Context,
	tenant Tenant,
	metadata core.BoundaryCommandMetadata,
	periodID, target string,
) (Period, bool, error) {
	return executeBoundaryCommand(
		ctx,
		s,
		metadata,
		"transition_period:"+periodID,
		core.AuditActionPeriodTransitionCompleted,
		"period",
		func(result Period) string { return result.ID },
		func(tx pgx.Tx) (Period, bool, error) {
			result, err := transitionPeriodInTx(ctx, tx, tenant, periodID, target)
			return result, false, err
		},
	)
}

func transitionPeriodInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	periodID, target string,
) (Period, error) {
	if target != "soft_closed" && target != "locked" {
		return Period{}, ErrInvalidPeriod
	}
	if err := lockTenantPeriods(ctx, tx, tenant, false); err != nil {
		return Period{}, err
	}
	var period Period
	err := tx.QueryRow(ctx, fmt.Sprintf(`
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
	return period, nil
}

func (s *BoundaryStore) ApplyOpenItems(ctx context.Context, tenant Tenant, commandID, debitID, creditID string, amount decimal.Decimal, currency string, appliedAt time.Time) (OpenItemApplication, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return OpenItemApplication{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	result, _, err := applyOpenItemsInTx(
		ctx, tx, tenant, commandID, debitID, creditID, amount, currency, appliedAt,
	)
	if err != nil {
		return OpenItemApplication{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return OpenItemApplication{}, err
	}
	return result, nil
}

func (s *BoundaryStore) ApplyOpenItemsAtomic(
	ctx context.Context,
	tenant Tenant,
	command core.ApplicationCommand,
	amount decimal.Decimal,
) (OpenItemApplication, bool, error) {
	metadata := core.BoundaryCommandMetadata{
		OrganizationID: command.OrganizationID,
		CommandID:      command.CommandID,
		IdempotencyKey: command.IdempotencyKey,
		PayloadHash:    command.IdempotencyHash,
		Audit:          command.Audit,
	}
	return executeBoundaryCommand(
		ctx,
		s,
		metadata,
		"mutation:open_item_application",
		core.AuditActionApplicationCompleted,
		"application",
		func(result OpenItemApplication) string { return result.ID },
		func(tx pgx.Tx) (OpenItemApplication, bool, error) {
			return applyOpenItemsClaimedInTx(ctx, tx, tenant, command, amount)
		},
	)
}

func applyOpenItemsClaimedInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.ApplicationCommand,
	amount decimal.Decimal,
) (OpenItemApplication, bool, error) {
	semanticHash, err := applicationSemanticHash(command, amount)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:open-item-application-command:"+tenant.TenantID+":"+command.CommandID,
	); err != nil {
		return OpenItemApplication{}, false, err
	}
	claims := qualifiedTable(tenant.SchemaName, "pymes_application_claims")
	var storedVersion int
	var storedDigest, storedHash string
	var encoded []byte
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT source_version, snapshot_digest, semantic_hash, result
		FROM %s WHERE command_id=$1`, claims), command.CommandID).
		Scan(&storedVersion, &storedDigest, &storedHash, &encoded)
	if err == nil {
		if storedVersion != command.SourceVersion ||
			storedDigest != command.SnapshotDigest || storedHash != semanticHash {
			return OpenItemApplication{}, false, core.ErrIdempotencyKeyReused
		}
		var result OpenItemApplication
		if err := json.Unmarshal(encoded, &result); err != nil {
			return OpenItemApplication{}, false, err
		}
		return result, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, false, err
	}
	result, legacyReplay, err := applyOpenItemsInTx(
		ctx, tx, tenant, command.CommandID, command.DebitOpenItemID,
		command.CreditOpenItemID, amount, command.Currency, command.AppliedAt,
	)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if legacyReplay {
		return OpenItemApplication{}, false, core.ErrIdempotencyKeyReused
	}
	encoded, err = json.Marshal(result)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(command_id, source_version, snapshot_digest, semantic_hash,
			 application_id, result)
		VALUES ($1,$2,$3,$4,$5,$6)`, claims),
		command.CommandID, command.SourceVersion, command.SnapshotDigest,
		semanticHash, result.ID, encoded); err != nil {
		return OpenItemApplication{}, false, err
	}
	return result, false, nil
}

func applicationSemanticHash(
	command core.ApplicationCommand,
	amount decimal.Decimal,
) (string, error) {
	payload := struct {
		CommandID        string `json:"command_id"`
		OrganizationID   string `json:"organization_id"`
		SourceVersion    int    `json:"source_version"`
		SnapshotDigest   string `json:"snapshot_digest"`
		DebitOpenItemID  string `json:"debit_open_item_id"`
		CreditOpenItemID string `json:"credit_open_item_id"`
		Amount           string `json:"amount"`
		Currency         string `json:"currency"`
		AppliedAt        string `json:"applied_at"`
	}{
		CommandID: command.CommandID, OrganizationID: command.OrganizationID,
		SourceVersion: command.SourceVersion, SnapshotDigest: command.SnapshotDigest,
		DebitOpenItemID:  command.DebitOpenItemID,
		CreditOpenItemID: command.CreditOpenItemID, Amount: amount.String(),
		Currency:  command.Currency,
		AppliedAt: postgresTimestamp(command.AppliedAt).Format(time.RFC3339Nano),
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), nil
}

func applyOpenItemsInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	commandID, debitID, creditID string,
	amount decimal.Decimal,
	currency string,
	appliedAt time.Time,
) (OpenItemApplication, bool, error) {
	appliedAt = postgresTimestamp(appliedAt)
	if _, err := uuid.Parse(commandID); err != nil {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	if _, err := uuid.Parse(debitID); err != nil {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	if _, err := uuid.Parse(creditID); err != nil {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	if !core.ValidApplicationAmount(amount) || strings.TrimSpace(currency) == "" ||
		appliedAt.IsZero() || debitID == creditID {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:open-item-application:"+tenant.TenantID+":"+commandID,
	); err != nil {
		return OpenItemApplication{}, false, err
	}
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	var existing OpenItemApplication
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id::text, command_id::text, debit_open_item_id::text, credit_open_item_id::text,
		       amount, currency, applied_at
		FROM %s WHERE command_id = $1`, applications), commandID).
		Scan(&existing.ID, &existing.CommandID, &existing.DebitOpenItemID, &existing.CreditOpenItemID,
			&existing.Amount, &existing.Currency, &existing.AppliedAt)
	if err == nil {
		if existing.DebitOpenItemID != debitID || existing.CreditOpenItemID != creditID ||
			!existing.Amount.Equal(amount) || existing.Currency != currency ||
			!existing.AppliedAt.Equal(appliedAt.UTC()) {
			return OpenItemApplication{}, false, ErrIdempotencyKeyReused
		}
		if err := loadApplicationRemainingAmounts(ctx, tx, openItemsForTenant(tenant), &existing); err != nil {
			return OpenItemApplication{}, false, err
		}
		return existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, false, err
	}

	openItems := openItemsForTenant(tenant)
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT id::text, COALESCE(party_ref,''), account_id::text,
		       journal_entry_line_id::text, kind, original_amount, remaining_amount,
		       currency, journal_entry_id::text, COALESCE(source_document_id,''), created_at
		FROM %s
		WHERE id=ANY($1::uuid[])
		ORDER BY CASE kind WHEN 'debit' THEN 0 ELSE 1 END, id
		FOR UPDATE`, openItems), []string{debitID, creditID})
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	items := make(map[string]OpenItem, 2)
	for rows.Next() {
		var item OpenItem
		if err := rows.Scan(
			&item.ID, &item.PartyRef, &item.AccountID, &item.JournalEntryLineID,
			&item.Kind, &item.OriginalAmount, &item.RemainingAmount,
			&item.Currency, &item.JournalEntryID, &item.SourceDocumentID, &item.CreatedAt,
		); err != nil {
			rows.Close()
			return OpenItemApplication{}, false, err
		}
		items[item.ID] = item
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return OpenItemApplication{}, false, err
	}
	rows.Close()
	debit, debitFound := items[debitID]
	credit, creditFound := items[creditID]
	if !debitFound || !creditFound {
		return OpenItemApplication{}, false, ErrOpenItemNotFound
	}
	if debit.Kind != "debit" || credit.Kind != "credit" {
		return OpenItemApplication{}, false, ErrOpenItemNotFound
	}
	if debit.Currency != currency || credit.Currency != currency {
		return OpenItemApplication{}, false, ErrOpenItemCurrency
	}
	if strings.TrimSpace(debit.PartyRef) == "" || debit.PartyRef != credit.PartyRef {
		return OpenItemApplication{}, false, core.ErrOpenItemParty
	}
	if debit.AccountID == "" || debit.AccountID != credit.AccountID {
		return OpenItemApplication{}, false, core.ErrOpenItemAccount
	}
	if err := validateApplicationTimeline(
		ctx, tx, tenant, debit.ID, credit.ID, appliedAt,
	); err != nil {
		return OpenItemApplication{}, false, err
	}
	if debit.RemainingAmount.LessThan(amount) || credit.RemainingAmount.LessThan(amount) {
		return OpenItemApplication{}, false, ErrOpenItemAmountExceeded
	}
	debit.RemainingAmount = debit.RemainingAmount.Sub(amount)
	credit.RemainingAmount = credit.RemainingAmount.Sub(amount)
	if _, err = tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount = $2 WHERE id = $1`, openItems), debit.ID, debit.RemainingAmount); err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount = $2 WHERE id = $1`, openItems), credit.ID, credit.RemainingAmount); err != nil {
		return OpenItemApplication{}, false, err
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
		return OpenItemApplication{}, false, err
	}
	return result, false, nil
}

// PostgreSQL stores timestamptz values with microsecond precision. Normalize
// before both comparison and insertion so a retry that differs only in
// sub-microsecond nanoseconds does not become a false idempotency conflict.
func postgresTimestamp(value time.Time) time.Time {
	if value.IsZero() {
		return value
	}
	return time.UnixMicro(value.UTC().UnixMicro()).UTC()
}

func (s *BoundaryStore) ReverseOpenItemApplication(
	ctx context.Context,
	tenant Tenant,
	commandID, applicationID string,
	reversedAt time.Time,
	reason string,
) (OpenItemApplication, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return OpenItemApplication{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	result, _, err := reverseOpenItemApplicationInTx(
		ctx, tx, tenant, commandID, applicationID, reversedAt, reason,
	)
	if err != nil {
		return OpenItemApplication{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return OpenItemApplication{}, err
	}
	return result, nil
}

func (s *BoundaryStore) ReverseOpenItemApplicationAtomic(
	ctx context.Context,
	tenant Tenant,
	command core.ApplicationReversalCommand,
) (OpenItemApplication, bool, error) {
	metadata := core.BoundaryCommandMetadata{
		OrganizationID: command.OrganizationID,
		CommandID:      command.CommandID,
		IdempotencyKey: command.IdempotencyKey,
		PayloadHash:    command.IdempotencyHash,
		Audit:          command.Audit,
	}
	return executeBoundaryCommand(
		ctx,
		s,
		metadata,
		"mutation:open_item_application_reversal",
		core.AuditActionApplicationReversalCompleted,
		"application",
		func(result OpenItemApplication) string { return result.ID },
		func(tx pgx.Tx) (OpenItemApplication, bool, error) {
			return reverseOpenItemApplicationClaimedInTx(ctx, tx, tenant, command)
		},
	)
}

func reverseOpenItemApplicationClaimedInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	command core.ApplicationReversalCommand,
) (OpenItemApplication, bool, error) {
	semanticHash, err := applicationReversalSemanticHash(command)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:open-item-application-reversal-command:"+tenant.TenantID+":"+command.CommandID,
	); err != nil {
		return OpenItemApplication{}, false, err
	}
	claims := qualifiedTable(tenant.SchemaName, "pymes_application_reversal_claims")
	var storedVersion int
	var storedDigest, storedHash string
	var encoded []byte
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT source_version, snapshot_digest, semantic_hash, result
		FROM %s WHERE command_id=$1`, claims), command.CommandID).
		Scan(&storedVersion, &storedDigest, &storedHash, &encoded)
	if err == nil {
		if storedVersion != command.SourceVersion ||
			storedDigest != command.SnapshotDigest || storedHash != semanticHash {
			return OpenItemApplication{}, false, core.ErrIdempotencyKeyReused
		}
		var result OpenItemApplication
		if err := json.Unmarshal(encoded, &result); err != nil {
			return OpenItemApplication{}, false, err
		}
		return result, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, false, err
	}
	result, legacyReplay, err := reverseOpenItemApplicationInTx(
		ctx, tx, tenant, command.CommandID, command.ApplicationID,
		command.ReversedAt, command.Reason,
	)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if legacyReplay {
		return OpenItemApplication{}, false, core.ErrIdempotencyKeyReused
	}
	encoded, err = json.Marshal(result)
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s
			(command_id, source_version, snapshot_digest, semantic_hash,
			 application_id, result)
		VALUES ($1,$2,$3,$4,$5,$6)`, claims),
		command.CommandID, command.SourceVersion, command.SnapshotDigest,
		semanticHash, result.ID, encoded); err != nil {
		return OpenItemApplication{}, false, err
	}
	return result, false, nil
}

func applicationReversalSemanticHash(
	command core.ApplicationReversalCommand,
) (string, error) {
	payload := struct {
		CommandID      string `json:"command_id"`
		OrganizationID string `json:"organization_id"`
		SourceVersion  int    `json:"source_version"`
		SnapshotDigest string `json:"snapshot_digest"`
		ApplicationID  string `json:"application_id"`
		ReversedAt     string `json:"reversed_at"`
		ReasonHash     string `json:"reason_hash"`
	}{
		CommandID: command.CommandID, OrganizationID: command.OrganizationID,
		SourceVersion: command.SourceVersion, SnapshotDigest: command.SnapshotDigest,
		ApplicationID: command.ApplicationID,
		ReversedAt:    postgresTimestamp(command.ReversedAt).Format(time.RFC3339Nano),
		ReasonHash:    applicationReversalReasonHash(command.Reason),
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), nil
}

func reverseOpenItemApplicationInTx(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	commandID, applicationID string,
	reversedAt time.Time,
	reason string,
) (OpenItemApplication, bool, error) {
	reversedAt = postgresTimestamp(reversedAt)
	if _, err := uuid.Parse(commandID); err != nil {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	if strings.TrimSpace(applicationID) == "" || reversedAt.IsZero() ||
		strings.TrimSpace(reason) == "" {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	var result OpenItemApplication
	var priorCommand *string
	var priorReasonHash *string
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id::text, command_id::text, debit_open_item_id::text, credit_open_item_id::text,
		       amount, currency, applied_at, reversal_command_id::text, reversed_at,
		       reversal_reason_hash
		FROM %s WHERE id = $1 FOR UPDATE`, applications), applicationID).
		Scan(&result.ID, &result.CommandID, &result.DebitOpenItemID, &result.CreditOpenItemID,
			&result.Amount, &result.Currency, &result.AppliedAt, &priorCommand, &result.ReversedAt,
			&priorReasonHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return OpenItemApplication{}, false, ErrOpenItemNotFound
	}
	if err != nil {
		return OpenItemApplication{}, false, err
	}
	if reversedAt.Before(result.AppliedAt) {
		return OpenItemApplication{}, false, ErrInvalidPeriod
	}
	reasonHash := applicationReversalReasonHash(reason)
	if priorCommand != nil {
		if *priorCommand != commandID || result.ReversedAt == nil ||
			!result.ReversedAt.Equal(reversedAt) || priorReasonHash == nil ||
			*priorReasonHash != reasonHash {
			return OpenItemApplication{}, false, ErrIdempotencyKeyReused
		}
		if err := loadApplicationRemainingAmounts(ctx, tx, openItems, &result); err != nil {
			return OpenItemApplication{}, false, err
		}
		return result, true, nil
	}
	var debitRemaining, creditRemaining decimal.Decimal
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT remaining_amount FROM %s WHERE id=$1 FOR UPDATE`, openItems), result.DebitOpenItemID).Scan(&debitRemaining); err != nil {
		return OpenItemApplication{}, false, err
	}
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT remaining_amount FROM %s WHERE id=$1 FOR UPDATE`, openItems), result.CreditOpenItemID).Scan(&creditRemaining); err != nil {
		return OpenItemApplication{}, false, err
	}
	debitRemaining = debitRemaining.Add(result.Amount)
	creditRemaining = creditRemaining.Add(result.Amount)
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount=$2 WHERE id=$1`, openItems), result.DebitOpenItemID, debitRemaining); err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET remaining_amount=$2 WHERE id=$1`, openItems), result.CreditOpenItemID, creditRemaining); err != nil {
		return OpenItemApplication{}, false, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		UPDATE %s
		SET reversal_command_id=$2, reversed_at=$3, reversal_reason_hash=$4
		WHERE id=$1`, applications), result.ID, commandID, reversedAt, reasonHash); err != nil {
		return OpenItemApplication{}, false, err
	}
	result.DebitRemainingAmount, result.CreditRemainingAmount, result.ReversedAt = debitRemaining, creditRemaining, &reversedAt
	return result, false, nil
}

func applicationReversalReasonHash(reason string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(reason)))
}

func openItemsForTenant(tenant Tenant) string {
	return qualifiedTable(tenant.SchemaName, "pymes_open_items")
}

func loadApplicationRemainingAmounts(
	ctx context.Context,
	querier commandQuerier,
	openItems string,
	result *OpenItemApplication,
) error {
	return querier.QueryRow(ctx, fmt.Sprintf(`
		SELECT
			(SELECT remaining_amount FROM %s WHERE id=$1),
			(SELECT remaining_amount FROM %s WHERE id=$2)`,
		openItems, openItems), result.DebitOpenItemID, result.CreditOpenItemID).
		Scan(&result.DebitRemainingAmount, &result.CreditRemainingAmount)
}

func validateApplicationTimeline(
	ctx context.Context,
	tx pgx.Tx,
	tenant Tenant,
	debitID string,
	creditID string,
	appliedAt time.Time,
) error {
	openItems := qualifiedTable(tenant.SchemaName, "pymes_open_items")
	entries := qualifiedTable(tenant.SchemaName, "journal_entries")
	applications := qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")
	var latestEntryDate time.Time
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT max(entry.entry_date)
		FROM %s AS item
		JOIN %s AS entry ON entry.id=item.journal_entry_id
		WHERE item.id=ANY($1::uuid[])`, openItems, entries),
		[]string{debitID, creditID}).Scan(&latestEntryDate); err != nil {
		return err
	}
	if dateOnly(appliedAt).Before(dateOnly(latestEntryDate)) {
		return ErrInvalidPeriod
	}
	var latestReversal *time.Time
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT max(reversed_at)
		FROM %s
		WHERE reversed_at IS NOT NULL
		  AND (
			debit_open_item_id=ANY($1::uuid[])
			OR credit_open_item_id=ANY($1::uuid[])
		  )`, applications), []string{debitID, creditID}).Scan(&latestReversal); err != nil {
		return err
	}
	if latestReversal != nil && appliedAt.Before(latestReversal.UTC()) {
		return ErrInvalidPeriod
	}
	return nil
}

func (s *BoundaryStore) Aging(ctx context.Context, tenant Tenant, kind string, asOf time.Time) (map[string]any, error) {
	asOfDate := dateOnly(asOf)
	cutoff := asOfDate.AddDate(0, 0, 1)
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT item.id::text, COALESCE(item.party_ref,''), item.account_id::text,
		       item.journal_entry_line_id::text, item.kind, item.original_amount,
		       item.original_amount - COALESCE(settlement.applied_amount, 0),
		       item.currency, item.journal_entry_id::text,
		       COALESCE(item.source_document_id,''), item.created_at
		FROM %s AS item
		JOIN %s AS entry ON entry.id=item.journal_entry_id
		LEFT JOIN LATERAL (
			SELECT SUM(application.amount) AS applied_amount
			FROM %s AS application
			WHERE (application.debit_open_item_id=item.id
			       OR application.credit_open_item_id=item.id)
			  AND application.applied_at < $3
			  AND (application.reversed_at IS NULL OR application.reversed_at >= $3)
		) AS settlement ON true
		WHERE item.kind=$1
		  AND entry.tenant_id=$4
		  AND entry.entry_date <= $2::date
		  AND item.original_amount - COALESCE(settlement.applied_amount, 0) > 0
		ORDER BY item.party_ref, entry.entry_date, item.id`,
		qualifiedTable(tenant.SchemaName, "pymes_open_items"),
		qualifiedTable(tenant.SchemaName, "journal_entries"),
		qualifiedTable(tenant.SchemaName, "pymes_open_item_applications")),
		kind, asOfDate, cutoff, tenant.TenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]OpenItem, 0)
	totals := map[string]decimal.Decimal{}
	for rows.Next() {
		var item OpenItem
		if err := rows.Scan(&item.ID, &item.PartyRef, &item.AccountID,
			&item.JournalEntryLineID, &item.Kind, &item.OriginalAmount, &item.RemainingAmount,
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
