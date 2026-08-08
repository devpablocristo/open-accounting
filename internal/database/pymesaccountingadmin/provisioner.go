// Package pymesaccountingadmin contains the privileged, out-of-process
// organization provisioner for the Pymes v3 accounting boundary.
//
// The package is linked only into pymes-accounting-admin. The HTTP runtime does
// not import it and can run with a role that has no DDL privileges.
package pymesaccountingadmin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultActorRef         = "pymes-accounting-admin"
	maxOrganizationIDLength = 255
	maxDisplayNameLength    = 255
)

var (
	ErrIdempotencyKeyReused = errors.New("IDEMPOTENCY_KEY_REUSED")
	ErrInvalidCommand       = errors.New("VALIDATION_ERROR")
	ErrMappingConflict      = errors.New("ORGANIZATION_MAPPING_CONFLICT")
)

type Config struct {
	Pool            *pgxpool.Pool
	RuntimeRole     string
	OwnerRole       string
	TenantSchemaSQL []byte
}

type Provisioner struct {
	pool            *pgxpool.Pool
	runtimeRole     string
	ownerRole       string
	tenantSchemaSQL string
	now             func() time.Time
}

type Result struct {
	TenantID   string `json:"tenant_id"`
	SchemaName string `json:"schema_name"`
	Status     string `json:"status"`
	Replayed   bool   `json:"-"`
}

// ProvisionCommand carries the original, signed request metadata from the
// Pymes Accounting boundary. The private admin HTTP adapter derives ActorRef
// from the verified JWT rather than trusting a caller-provided body field.
type ProvisionCommand struct {
	OrganizationID string
	DisplayName    string
	IdempotencyKey string
	PayloadHash    string
	RequestID      string
	CorrelationID  string
	ActorRef       string
	WorkloadRef    string
	TokenID        string
}

func LoadTenantSchemaMigration(path string) ([]byte, error) {
	value, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read headless tenant schema migration: %w", err)
	}
	if !strings.Contains(string(value), "pymes_reversal_claims") ||
		!strings.Contains(string(value), "pymes_posting_claims") ||
		!strings.Contains(string(value), "reversal_reason_hash") ||
		!strings.Contains(string(value), "pymes_application_claims") ||
		!strings.Contains(string(value), "pymes_application_reversal_claims") ||
		!strings.Contains(string(value), "journal_entry_line_id") ||
		!strings.Contains(string(value), "pymes_open_item_line_identity_fk") ||
		!strings.Contains(string(value), "pymes_open_item_remaining_bounds_check") ||
		!strings.Contains(string(value), "pymes_posting_claim_command_unique") ||
		!strings.Contains(string(value), "pymes_journal_entries_tenant_date_created_idx") ||
		!strings.Contains(string(value), "pymes_journal_lines_tenant_entry_idx") {
		return nil, errors.New("headless tenant schema migration is incomplete")
	}
	return value, nil
}

func New(config Config) (*Provisioner, error) {
	if config.Pool == nil {
		return nil, errors.New("accounting admin database pool is required")
	}
	if strings.TrimSpace(config.RuntimeRole) == "" {
		return nil, errors.New("accounting runtime role is required")
	}
	if _, err := quotedRole(config.RuntimeRole); err != nil {
		return nil, err
	}
	if config.OwnerRole != "" {
		if _, err := quotedRole(config.OwnerRole); err != nil {
			return nil, err
		}
	}
	if len(config.TenantSchemaSQL) == 0 {
		return nil, errors.New("headless tenant schema migration is required")
	}
	return &Provisioner{
		pool: config.Pool, runtimeRole: config.RuntimeRole, ownerRole: config.OwnerRole,
		tenantSchemaSQL: string(config.TenantSchemaSQL), now: time.Now,
	}, nil
}

func (p *Provisioner) Ping(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return errors.New("accounting admin database pool is unavailable")
	}
	var ready bool
	if err := p.pool.QueryRow(ctx, `
		SELECT to_regclass('public.pymes_accounting_provision_commands') IS NOT NULL`,
	).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("accounting provisioning schema is not ready")
	}
	return nil
}

// Provision preserves the command-line administrative workflow. Pymes
// control-plane HTTP traffic uses ProvisionOrganization so its caller-provided
// idempotency and trace metadata are retained end-to-end.
func (p *Provisioner) Provision(ctx context.Context, organizationID, displayName string) (Result, error) {
	organizationID = strings.TrimSpace(organizationID)
	displayName = strings.TrimSpace(displayName)
	payloadHash, err := provisionPayloadHash(organizationID, displayName)
	if err != nil {
		return Result{}, err
	}
	commandIdentity := sha256.Sum256([]byte("pymes-v3:accounting-admin:" + organizationID))
	commandSuffix := hex.EncodeToString(commandIdentity[:16])
	return p.ProvisionOrganization(ctx, ProvisionCommand{
		OrganizationID: organizationID,
		DisplayName:    displayName,
		IdempotencyKey: "accounting-admin-" + commandSuffix,
		PayloadHash:    payloadHash,
		RequestID:      "accounting-admin-" + commandSuffix,
		CorrelationID:  "accounting-admin-" + commandSuffix,
		ActorRef:       defaultActorRef,
		WorkloadRef:    defaultActorRef,
		TokenID:        "accounting-admin-" + commandSuffix,
	})
}

// ProvisionOrganization atomically creates an explicit organization mapping,
// the minimal headless schema, restricted runtime grants, a canonical command
// receipt and metadata-only audit record. Replays with the same payload return
// the original result; a reused key with different content is rejected before
// any mapping or DDL is changed.
func (p *Provisioner) ProvisionOrganization(
	ctx context.Context,
	command ProvisionCommand,
) (Result, error) {
	command.OrganizationID = strings.TrimSpace(command.OrganizationID)
	command.DisplayName = strings.TrimSpace(command.DisplayName)
	command.IdempotencyKey = strings.TrimSpace(command.IdempotencyKey)
	command.PayloadHash = strings.TrimSpace(command.PayloadHash)
	command.RequestID = strings.TrimSpace(command.RequestID)
	command.CorrelationID = strings.TrimSpace(command.CorrelationID)
	command.ActorRef = strings.TrimSpace(command.ActorRef)
	command.WorkloadRef = strings.TrimSpace(command.WorkloadRef)
	command.TokenID = strings.TrimSpace(command.TokenID)
	if !validProvisionCommand(command) {
		return Result{}, ErrInvalidCommand
	}
	expectedHash, err := provisionPayloadHash(command.OrganizationID, command.DisplayName)
	if err != nil || expectedHash != command.PayloadHash {
		return Result{}, ErrInvalidCommand
	}

	tenantID := uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("pymes-v3:accounting:"+command.OrganizationID),
	).String()
	schemaName := "tenant_pymes_" + strings.ReplaceAll(tenantID, "-", "")
	result := Result{TenantID: tenantID, SchemaName: schemaName, Status: "ready"}

	// The organization-scoped advisory lock is the serialization primitive.
	// READ COMMITTED lets a waiter observe the first transaction's canonical
	// receipt after the lock is released; SERIALIZABLE would retain the stale
	// pre-wait snapshot and turn a valid concurrent replay into SQLSTATE 40001.
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Result{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := p.assumeOwner(ctx, tx); err != nil {
		return Result{}, err
	}
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:accounting-provision:"+command.OrganizationID); err != nil {
		return Result{}, err
	}

	replayed, err := p.replayProvisionCommand(ctx, tx, command)
	if err != nil {
		return Result{}, err
	}
	if replayed != nil {
		replayed.Replayed = true
		return *replayed, nil
	}

	var mappedTenantID, mappedSchema string
	err = tx.QueryRow(ctx, `
		SELECT tenant_id::text, schema_name
		FROM public.pymes_accounting_organizations
		WHERE organization_id=$1
		FOR UPDATE`, command.OrganizationID).Scan(&mappedTenantID, &mappedSchema)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if _, err := tx.Exec(ctx, `
			INSERT INTO public.pymes_accounting_organizations
				(organization_id, tenant_id, schema_name, display_name, is_active)
			VALUES ($1,$2,$3,$4,true)`,
			command.OrganizationID, tenantID, schemaName, command.DisplayName); err != nil {
			return Result{}, fmt.Errorf("insert organization mapping: %w", err)
		}
	case err != nil:
		return Result{}, fmt.Errorf("load organization mapping: %w", err)
	case mappedTenantID != tenantID || mappedSchema != schemaName:
		return Result{}, ErrMappingConflict
	default:
		if _, err := tx.Exec(ctx, `
			UPDATE public.pymes_accounting_organizations
			SET display_name=$2, is_active=true, updated_at=now()
			WHERE organization_id=$1`, command.OrganizationID, command.DisplayName); err != nil {
			return Result{}, fmt.Errorf("refresh organization mapping: %w", err)
		}
	}

	// Execute the exact same idempotent tenant-schema migration used by the
	// migration image. Because the new mapping is in this transaction, the SQL
	// loop includes it and DDL rolls back with the mapping on any failure.
	if _, err := tx.Exec(ctx, p.tenantSchemaSQL); err != nil {
		return Result{}, fmt.Errorf("apply headless tenant schema: %w", err)
	}
	if err := p.grantRuntime(ctx, tx, schemaName); err != nil {
		return Result{}, err
	}
	if err := p.recordProvisionAudit(ctx, tx, command, tenantID); err != nil {
		return Result{}, err
	}
	if err := p.recordProvisionCommand(ctx, tx, command, result); err != nil {
		return Result{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, err
	}
	return result, nil
}

func (p *Provisioner) replayProvisionCommand(
	ctx context.Context,
	tx pgx.Tx,
	command ProvisionCommand,
) (*Result, error) {
	var storedHash string
	var storedResult []byte
	err := tx.QueryRow(ctx, `
		SELECT payload_hash, result
		FROM public.pymes_accounting_provision_commands
		WHERE organization_id=$1
		  AND idempotency_key=$2
		FOR UPDATE`,
		command.OrganizationID,
		command.IdempotencyKey,
	).Scan(&storedHash, &storedResult)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load accounting provision command: %w", err)
	}
	if storedHash != command.PayloadHash {
		return nil, ErrIdempotencyKeyReused
	}
	var result Result
	if err := json.Unmarshal(storedResult, &result); err != nil {
		return nil, fmt.Errorf("decode accounting provision result: %w", err)
	}
	if result.Status != "ready" || result.TenantID == "" || result.SchemaName == "" {
		return nil, errors.New("stored accounting provision result is invalid")
	}
	return &result, nil
}

func (p *Provisioner) recordProvisionCommand(
	ctx context.Context,
	tx pgx.Tx,
	command ProvisionCommand,
	result Result,
) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode accounting provision result: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.pymes_accounting_provision_commands
			(organization_id, idempotency_key, payload_hash, result,
			 actor_ref, workload_ref, request_id, correlation_id, token_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (organization_id, idempotency_key) DO NOTHING`,
		command.OrganizationID,
		command.IdempotencyKey,
		command.PayloadHash,
		encoded,
		command.ActorRef,
		command.WorkloadRef,
		command.RequestID,
		command.CorrelationID,
		command.TokenID,
	); err != nil {
		return fmt.Errorf("record accounting provision command: %w", err)
	}
	return nil
}

// SyncRuntimeGrants removes DDL privileges and reapplies the minimum runtime
// DML grants to every provisioned schema after a migration.
func (p *Provisioner) SyncRuntimeGrants(ctx context.Context) error {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := p.assumeOwner(ctx, tx); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `
		SELECT schema_name
		FROM public.pymes_accounting_organizations
		WHERE is_active=true
		ORDER BY organization_id`)
	if err != nil {
		return err
	}
	var schemas []string
	for rows.Next() {
		var schemaName string
		if err := rows.Scan(&schemaName); err != nil {
			rows.Close()
			return err
		}
		schemas = append(schemas, schemaName)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if len(schemas) == 0 {
		if err := p.grantGlobalRuntime(ctx, tx); err != nil {
			return err
		}
	}
	for _, schemaName := range schemas {
		if err := p.grantRuntime(ctx, tx, schemaName); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (p *Provisioner) assumeOwner(ctx context.Context, tx pgx.Tx) error {
	if p.ownerRole == "" {
		return nil
	}
	role, err := quotedRole(p.ownerRole)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+role); err != nil {
		return fmt.Errorf("assume accounting owner role: %w", err)
	}
	return nil
}

func (p *Provisioner) grantRuntime(ctx context.Context, tx pgx.Tx, schemaName string) error {
	if err := p.grantGlobalRuntime(ctx, tx); err != nil {
		return err
	}
	role, _ := quotedRole(p.runtimeRole)
	schema := pgx.Identifier{schemaName}.Sanitize()
	accounts := pgx.Identifier{schemaName, "accounts"}.Sanitize()
	entries := pgx.Identifier{schemaName, "journal_entries"}.Sanitize()
	lines := pgx.Identifier{schemaName, "journal_entry_lines"}.Sanitize()
	periods := pgx.Identifier{schemaName, "pymes_periods"}.Sanitize()
	openItems := pgx.Identifier{schemaName, "pymes_open_items"}.Sanitize()
	applications := pgx.Identifier{schemaName, "pymes_open_item_applications"}.Sanitize()
	applicationClaims := pgx.Identifier{schemaName, "pymes_application_claims"}.Sanitize()
	applicationReversalClaims := pgx.Identifier{schemaName, "pymes_application_reversal_claims"}.Sanitize()
	postingClaims := pgx.Identifier{schemaName, "pymes_posting_claims"}.Sanitize()
	postingIdempotency := pgx.Identifier{schemaName, "pymes_posting_idempotency"}.Sanitize()
	journalSequences := pgx.Identifier{schemaName, "pymes_journal_sequences"}.Sanitize()
	reversalClaims := pgx.Identifier{schemaName, "pymes_reversal_claims"}.Sanitize()

	statements := []string{
		"REVOKE CREATE ON SCHEMA " + schema + " FROM " + role,
		"REVOKE ALL PRIVILEGES ON " + accounts + ", " + entries + ", " + lines +
			", " + periods + ", " + openItems + ", " + applications + ", " +
			applicationClaims + ", " + applicationReversalClaims + ", " +
			postingClaims + ", " + postingIdempotency + ", " + journalSequences +
			", " + reversalClaims + " FROM " + role,
		"GRANT USAGE ON SCHEMA " + schema + " TO " + role,
		"GRANT SELECT ON " + accounts + " TO " + role,
		"GRANT SELECT, INSERT ON " + entries + ", " + lines + " TO " + role,
		"GRANT SELECT, INSERT, UPDATE ON " + periods + ", " + openItems + ", " + applications + " TO " + role,
		"GRANT SELECT, INSERT ON " + applicationClaims + ", " + applicationReversalClaims + " TO " + role,
		"GRANT SELECT, INSERT ON " + postingClaims + ", " + postingIdempotency + ", " + reversalClaims + " TO " + role,
		"GRANT SELECT, INSERT, UPDATE ON " + journalSequences + " TO " + role,
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return fmt.Errorf("apply accounting runtime tenant grants: %w", err)
		}
	}
	var canCreate bool
	if err := tx.QueryRow(ctx, `SELECT has_schema_privilege($1,$2,'CREATE')`,
		p.runtimeRole, schemaName).Scan(&canCreate); err != nil {
		return err
	}
	if canCreate {
		return errors.New("accounting runtime role still has tenant schema CREATE privilege")
	}
	return nil
}

func (p *Provisioner) grantGlobalRuntime(ctx context.Context, tx pgx.Tx) error {
	role, _ := quotedRole(p.runtimeRole)
	var databaseName string
	if err := tx.QueryRow(ctx, `SELECT current_database()`).Scan(&databaseName); err != nil {
		return err
	}
	database := pgx.Identifier{databaseName}.Sanitize()
	statements := []string{
		"REVOKE CREATE ON DATABASE " + database + " FROM " + role,
		"REVOKE CREATE ON SCHEMA public FROM " + role,
		"REVOKE ALL PRIVILEGES ON public.pymes_accounting_organizations, " +
			"public.pymes_accounting_commands, public.pymes_accounting_audit_events, " +
			"public.pymes_accounting_provision_commands, " +
			"public.pymes_headless_schema_migrations FROM " + role,
		"GRANT USAGE ON SCHEMA public TO " + role,
		"GRANT SELECT ON public.pymes_accounting_organizations TO " + role,
		"GRANT SELECT ON public.pymes_headless_schema_migrations TO " + role,
		"GRANT SELECT, INSERT ON public.pymes_accounting_commands TO " + role,
		"GRANT SELECT, INSERT ON public.pymes_accounting_audit_events TO " + role,
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return fmt.Errorf("apply accounting runtime global grants: %w", err)
		}
	}
	var superuser, createDB, createRole, bypassRLS, databaseCreate, publicCreate bool
	if err := tx.QueryRow(ctx, `
		SELECT rolsuper, rolcreatedb, rolcreaterole, rolbypassrls
		FROM pg_roles
		WHERE rolname=$1`, p.runtimeRole).
		Scan(&superuser, &createDB, &createRole, &bypassRLS); err != nil {
		return fmt.Errorf("inspect accounting runtime role: %w", err)
	}
	if superuser || createDB || createRole || bypassRLS {
		return errors.New("accounting runtime role has an unsafe role attribute")
	}
	if err := tx.QueryRow(ctx, `
		SELECT
			has_database_privilege($1,current_database(),'CREATE'),
			has_schema_privilege($1,'public','CREATE')`,
		p.runtimeRole).Scan(&databaseCreate, &publicCreate); err != nil {
		return err
	}
	if databaseCreate || publicCreate {
		return errors.New("accounting runtime role still has DDL privileges")
	}
	return nil
}

func (p *Provisioner) recordProvisionAudit(
	ctx context.Context,
	tx pgx.Tx,
	command ProvisionCommand,
	tenantID string,
) error {
	commandID := uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("pymes-v3:accounting-provision-command:"+command.OrganizationID),
	).String()
	auditID := uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("pymes-v3:accounting-provision-audit:"+command.OrganizationID),
	).String()
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.pymes_accounting_audit_events
			(id, organization_id, action, command_id, resource_type,
			 resource_id, actor_ref, workload_ref, request_id, correlation_id,
			 token_id, outcome, created_at)
		VALUES ($1,$2,'organization.provisioned',$3,'tenant',$4,$5,$6,$7,$8,$9,'succeeded',$10)
		ON CONFLICT DO NOTHING`,
		auditID,
		command.OrganizationID,
		commandID,
		tenantID,
		command.ActorRef,
		command.WorkloadRef,
		command.RequestID,
		command.CorrelationID,
		command.TokenID,
		p.now().UTC(),
	); err != nil {
		return fmt.Errorf("record accounting provision audit: %w", err)
	}
	return nil
}

func validProvisionCommand(command ProvisionCommand) bool {
	return command.OrganizationID != "" &&
		len(command.OrganizationID) <= maxOrganizationIDLength &&
		command.DisplayName != "" &&
		len(command.DisplayName) <= maxDisplayNameLength &&
		len(command.IdempotencyKey) >= 16 &&
		len(command.IdempotencyKey) <= 128 &&
		len(command.PayloadHash) == sha256.Size*2 &&
		isLowerHex(command.PayloadHash) &&
		command.RequestID != "" &&
		len(command.RequestID) <= 255 &&
		command.CorrelationID != "" &&
		len(command.CorrelationID) <= 255 &&
		command.ActorRef != "" &&
		len(command.ActorRef) <= 255 &&
		command.WorkloadRef != "" &&
		len(command.WorkloadRef) <= 255 &&
		command.TokenID != "" &&
		len(command.TokenID) <= 255
}

func provisionPayloadHash(organizationID, displayName string) (string, error) {
	payload := struct {
		OrganizationID string `json:"organization_id"`
		DisplayName    string `json:"display_name"`
	}{
		OrganizationID: organizationID,
		DisplayName:    displayName,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func isLowerHex(value string) bool {
	for _, character := range value {
		if (character < '0' || character > '9') &&
			(character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func quotedRole(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("database role is required")
	}
	for index, character := range value {
		isLetter := (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z')
		isDigit := character >= '0' && character <= '9'
		if (!isLetter && !isDigit && character != '_' && character != '-') ||
			(index == 0 && !isLetter) {
			return "", fmt.Errorf("invalid database role %q", value)
		}
	}
	return pgx.Identifier{value}.Sanitize(), nil
}
