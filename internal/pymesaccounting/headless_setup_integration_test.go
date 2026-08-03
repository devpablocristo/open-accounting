//go:build integration

package pymesaccounting_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	pymesaccountingadmin "github.com/HMB-research/open-accounting/internal/database/pymesaccountingadmin"
	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	pymesaccountingadminhttp "github.com/HMB-research/open-accounting/internal/pymesaccountingadminhttp"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type integrationProvisionAuthorizer struct{}

func (integrationProvisionAuthorizer) AuthorizeCredential(
	_ context.Context,
	authorization string,
	audience string,
	organizationID string,
) (pymesaccounting.InternalIdentity, error) {
	if audience != "accounting-provisioning" ||
		authorization != "Bearer provision-"+organizationID {
		return pymesaccounting.InternalIdentity{}, errors.New("invalid integration identity")
	}
	return pymesaccounting.InternalIdentity{
		Subject:        "worker:pymes-provision-org",
		OrganizationID: organizationID,
		Roles:          []string{"service"},
		RequestID:      "request-admin-integration",
		CorrelationID:  "correlation-admin-integration",
		TokenID:        "token-admin-integration",
	}, nil
}

func provisionHeadlessOrganization(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	organizationID string,
	displayName string,
) (*pymesaccountingdb.BoundaryStore, *pymesaccountingdb.TenantRegistry, pymesaccounting.Tenant, string) {
	t.Helper()
	migrationDirectory := filepath.Join("..", "..", "migrations", "pymes-accounting")
	globalSQL, err := os.ReadFile(filepath.Join(migrationDirectory, "001_headless_global.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(globalSQL)); err != nil {
		t.Fatalf("apply headless global migration: %v", err)
	}
	provisioningControlSQL, err := os.ReadFile(
		filepath.Join(migrationDirectory, "003_headless_provisioning_control.up.sql"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(provisioningControlSQL)); err != nil {
		t.Fatalf("apply headless provisioning-control migration: %v", err)
	}
	identityMetadataSQL, err := os.ReadFile(
		filepath.Join(migrationDirectory, "004_verified_identity_metadata.up.sql"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(identityMetadataSQL)); err != nil {
		t.Fatalf("apply verified identity metadata migration: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS public.pymes_headless_schema_migrations (
			version varchar(255) PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		);
		INSERT INTO public.pymes_headless_schema_migrations(version)
		VALUES ('001_headless_global'), ('002_headless_tenant_schema'),
		       ('003_headless_provisioning_control'),
		       ('004_verified_identity_metadata'),
		       ('005_headless_reversal_integrity_reporting')
		ON CONFLICT (version) DO NOTHING`); err != nil {
		t.Fatalf("record headless test migrations: %v", err)
	}
	tenantSQL, err := pymesaccountingadmin.LoadTenantSchemaMigration(
		filepath.Join(migrationDirectory, "002_headless_tenant_schema.up.sql"),
	)
	if err != nil {
		t.Fatal(err)
	}
	runtimeRole := "pymes_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:20]
	role := pgx.Identifier{runtimeRole}.Sanitize()
	if _, err := pool.Exec(ctx,
		"CREATE ROLE "+role+" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS"); err != nil {
		t.Fatalf("create restricted runtime role: %v", err)
	}
	t.Cleanup(func() {
		cleanupContext := context.Background()
		_, _ = pool.Exec(cleanupContext, "DROP OWNED BY "+role)
		_, _ = pool.Exec(cleanupContext, "DROP ROLE IF EXISTS "+role)
	})
	admin, err := pymesaccountingadmin.New(pymesaccountingadmin.Config{
		Pool: pool, RuntimeRole: runtimeRole, TenantSchemaSQL: tenantSQL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Provision(ctx, organizationID, displayName); err != nil {
		t.Fatalf("administrative provision: %v", err)
	}
	store := pymesaccountingdb.NewBoundaryStore(pool)
	registry := pymesaccountingdb.NewTenantRegistry(pool)
	tenant, err := registry.Resolve(ctx, organizationID)
	if err != nil {
		t.Fatal(err)
	}
	return store, registry, tenant, runtimeRole
}

func TestPrivateAdminProvisioningReplaysAndIsolatesOrganizations(t *testing.T) {
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_TEST_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		t.Fatal("ACCOUNTING_DATABASE_TEST_URL or DATABASE_URL is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	organizationA := "org_admin_a_" + suffix
	organizationB := "org_admin_b_" + suffix
	organizationC := "org_admin_c_" + suffix
	_, _, _, runtimeRole := provisionHeadlessOrganization(
		t,
		ctx,
		pool,
		organizationA,
		"Admin Organization A",
	)
	tenantSQL, err := pymesaccountingadmin.LoadTenantSchemaMigration(
		filepath.Join("..", "..", "migrations", "pymes-accounting", "002_headless_tenant_schema.up.sql"),
	)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pymesaccountingadmin.New(pymesaccountingadmin.Config{
		Pool:            pool,
		RuntimeRole:     runtimeRole,
		TenantSchemaSQL: tenantSQL,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(pymesaccountingadminhttp.NewHandler(
		admin,
		integrationProvisionAuthorizer{},
	))
	defer server.Close()

	status := performAdminProvision(
		t,
		server.URL,
		organizationA,
		"Admin Organization A",
		"admin-integration-idempotency-a",
		"Bearer provision-"+organizationA,
	)
	if status != http.StatusCreated {
		t.Fatalf("first provision status=%d", status)
	}
	status = performAdminProvision(
		t,
		server.URL,
		organizationA,
		"Admin Organization A",
		"admin-integration-idempotency-a",
		"Bearer provision-"+organizationA,
	)
	if status != http.StatusOK {
		t.Fatalf("replay status=%d", status)
	}
	status = performAdminProvision(
		t,
		server.URL,
		organizationA,
		"Mutated Organization A",
		"admin-integration-idempotency-a",
		"Bearer provision-"+organizationA,
	)
	if status != http.StatusConflict {
		t.Fatalf("changed replay status=%d", status)
	}
	status = performAdminProvision(
		t,
		server.URL,
		organizationB,
		"Admin Organization B",
		"admin-integration-idempotency-b",
		"Bearer provision-"+organizationB,
	)
	if status != http.StatusCreated {
		t.Fatalf("second organization status=%d", status)
	}
	const concurrentWorkers = 8
	start := make(chan struct{})
	results := make(chan int, concurrentWorkers)
	errs := make(chan error, concurrentWorkers)
	var wait sync.WaitGroup
	wait.Add(concurrentWorkers)
	for range concurrentWorkers {
		go func() {
			defer wait.Done()
			<-start
			status, err := doAdminProvision(
				server.URL,
				organizationC,
				"Admin Organization C",
				"admin-integration-idempotency-c",
				"Bearer provision-"+organizationC,
			)
			results <- status
			errs <- err
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	close(errs)
	created, replayed := 0, 0
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for result := range results {
		switch result {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		default:
			t.Fatalf("concurrent provision status=%d", result)
		}
	}
	if created != 1 || replayed != concurrentWorkers-1 {
		t.Fatalf("concurrent created=%d replayed=%d", created, replayed)
	}
	status = performAdminProvision(
		t,
		server.URL,
		organizationB,
		"Unauthorized mutation",
		"admin-integration-idempotency-c",
		"Bearer provision-"+organizationA,
	)
	if status != http.StatusUnauthorized {
		t.Fatalf("cross-organization credential status=%d", status)
	}

	registry := pymesaccountingdb.NewTenantRegistry(pool)
	tenantA, err := registry.Resolve(ctx, organizationA)
	if err != nil {
		t.Fatal(err)
	}
	tenantB, err := registry.Resolve(ctx, organizationB)
	if err != nil {
		t.Fatal(err)
	}
	if tenantA.TenantID == tenantB.TenantID ||
		tenantA.SchemaName == tenantB.SchemaName {
		t.Fatalf("tenant A=%+v tenant B=%+v", tenantA, tenantB)
	}
	if _, err := registry.Resolve(ctx, "org_unknown_"+suffix); !errors.Is(
		err,
		pymesaccounting.ErrOrganizationNotProvisioned,
	) {
		t.Fatalf("unknown organization resolved: %v", err)
	}

	var displayName string
	if err := pool.QueryRow(ctx, `
		SELECT display_name
		FROM public.pymes_accounting_organizations
		WHERE organization_id=$1`,
		organizationA,
	).Scan(&displayName); err != nil {
		t.Fatal(err)
	}
	if displayName != "Admin Organization A" {
		t.Fatalf("conflicting replay changed display name to %q", displayName)
	}
	var actorRef, workloadRef, requestID, correlationID, tokenID string
	if err := pool.QueryRow(ctx, `
		SELECT actor_ref, workload_ref, request_id, correlation_id, token_id
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1
		  AND action='organization.provisioned'`,
		organizationB,
	).Scan(&actorRef, &workloadRef, &requestID, &correlationID, &tokenID); err != nil {
		t.Fatal(err)
	}
	if actorRef != "worker:pymes-provision-org" ||
		workloadRef != "worker:pymes-provision-org" ||
		requestID != "request-admin-integration" ||
		correlationID != "correlation-admin-integration" ||
		tokenID != "token-admin-integration" {
		t.Fatalf(
			"audit actor=%q workload=%q request=%q correlation=%q token=%q",
			actorRef,
			workloadRef,
			requestID,
			correlationID,
			tokenID,
		)
	}
	for _, candidate := range []struct {
		organizationID string
		key            string
	}{
		{organizationA, "admin-integration-idempotency-a"},
		{organizationB, "admin-integration-idempotency-b"},
		{organizationC, "admin-integration-idempotency-c"},
	} {
		var receipts int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			FROM public.pymes_accounting_provision_commands
			WHERE organization_id=$1
			  AND idempotency_key=$2`,
			candidate.organizationID,
			candidate.key,
		).Scan(&receipts); err != nil {
			t.Fatal(err)
		}
		if receipts != 1 {
			t.Fatalf("organization=%s receipts=%d", candidate.organizationID, receipts)
		}
	}

	for _, schemaName := range []string{tenantA.SchemaName, tenantB.SchemaName} {
		var databaseCreate, publicCreate, tenantCreate bool
		if err := pool.QueryRow(ctx, `
			SELECT
				has_database_privilege($1,current_database(),'CREATE'),
				has_schema_privilege($1,'public','CREATE'),
				has_schema_privilege($1,$2,'CREATE')`,
			runtimeRole,
			schemaName,
		).Scan(&databaseCreate, &publicCreate, &tenantCreate); err != nil {
			t.Fatal(err)
		}
		if databaseCreate || publicCreate || tenantCreate {
			t.Fatalf(
				"runtime role=%s has DDL db=%v public=%v tenant=%v",
				runtimeRole,
				databaseCreate,
				publicCreate,
				tenantCreate,
			)
		}
	}
	var provisionSelect, provisionInsert, provisionUpdate, provisionDelete, commandUpdate bool
	var migrationSelect, migrationInsert, migrationUpdate, migrationDelete bool
	if err := pool.QueryRow(ctx, `
		SELECT
			has_table_privilege($1,'public.pymes_accounting_provision_commands','SELECT'),
			has_table_privilege($1,'public.pymes_accounting_provision_commands','INSERT'),
			has_table_privilege($1,'public.pymes_accounting_provision_commands','UPDATE'),
			has_table_privilege($1,'public.pymes_accounting_provision_commands','DELETE'),
			has_table_privilege($1,'public.pymes_accounting_commands','UPDATE'),
			has_table_privilege($1,'public.pymes_headless_schema_migrations','SELECT'),
			has_table_privilege($1,'public.pymes_headless_schema_migrations','INSERT'),
			has_table_privilege($1,'public.pymes_headless_schema_migrations','UPDATE'),
			has_table_privilege($1,'public.pymes_headless_schema_migrations','DELETE')`,
		runtimeRole,
	).Scan(
		&provisionSelect,
		&provisionInsert,
		&provisionUpdate,
		&provisionDelete,
		&commandUpdate,
		&migrationSelect,
		&migrationInsert,
		&migrationUpdate,
		&migrationDelete,
	); err != nil {
		t.Fatal(err)
	}
	if provisionSelect || provisionInsert || provisionUpdate || provisionDelete || commandUpdate ||
		!migrationSelect || migrationInsert || migrationUpdate || migrationDelete {
		t.Fatalf(
			"runtime control privileges provision=(%v,%v,%v,%v) command_update=%v migration=(%v,%v,%v,%v)",
			provisionSelect,
			provisionInsert,
			provisionUpdate,
			provisionDelete,
			commandUpdate,
			migrationSelect,
			migrationInsert,
			migrationUpdate,
			migrationDelete,
		)
	}
}

func TestHeadlessProvisioningAndUpgradeMigrationProvideIntegrityShape(t *testing.T) {
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_TEST_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		t.Fatal("ACCOUNTING_DATABASE_TEST_URL or DATABASE_URL is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	_, _, tenant, _ := provisionHeadlessOrganization(
		t,
		ctx,
		pool,
		"org_integrity_shape_"+suffix,
		"Integrity Shape Organization",
	)

	// The administrative provisioner creates new schemas directly at the final
	// shape from migration 002.
	assertHeadlessIntegrityShape(t, ctx, pool, tenant.SchemaName)

	schema := pgx.Identifier{tenant.SchemaName}.Sanitize()
	if _, err := pool.Exec(
		ctx,
		"DROP INDEX "+schema+".pymes_journal_entries_tenant_date_created_idx",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(
		ctx,
		"DROP INDEX "+schema+".pymes_journal_lines_tenant_entry_idx",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(
		ctx,
		"ALTER TABLE "+schema+".pymes_open_item_applications "+
			"DROP COLUMN reversal_reason_hash",
	); err != nil {
		t.Fatal(err)
	}

	upgradeSQL, err := os.ReadFile(filepath.Join(
		"..",
		"..",
		"migrations",
		"pymes-accounting",
		"005_headless_reversal_integrity_reporting.up.sql",
	))
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := pool.Exec(ctx, string(upgradeSQL)); err != nil {
			t.Fatalf("apply repeatable headless integrity migration attempt %d: %v", attempt+1, err)
		}
	}
	assertHeadlessIntegrityShape(t, ctx, pool, tenant.SchemaName)
}

func TestHeadlessReversalIntegrityMigrationRejectsUnverifiableHistoryAtomically(t *testing.T) {
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_TEST_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		t.Fatal("ACCOUNTING_DATABASE_TEST_URL or DATABASE_URL is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	organizationID := "org_invalid_reversal_history_" + suffix
	_, _, tenant, _ := provisionHeadlessOrganization(
		t,
		ctx,
		pool,
		organizationID,
		"Invalid Reversal History Organization",
	)
	schema := pgx.Identifier{tenant.SchemaName}.Sanitize()
	t.Cleanup(func() {
		cleanupContext := context.Background()
		_, _ = pool.Exec(cleanupContext, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		_, _ = pool.Exec(cleanupContext, `
			DELETE FROM public.pymes_accounting_audit_events WHERE organization_id=$1;
			DELETE FROM public.pymes_accounting_provision_commands WHERE organization_id=$1;
			DELETE FROM public.pymes_accounting_commands WHERE organization_id=$1;
			DELETE FROM public.pymes_accounting_organizations WHERE organization_id=$1`,
			organizationID,
		)
	})

	entries := schema + ".journal_entries"
	openItems := schema + ".pymes_open_items"
	applications := schema + ".pymes_open_item_applications"
	entryID := uuid.NewString()
	debitOpenItemID := uuid.NewString()
	creditOpenItemID := uuid.NewString()
	applicationID := uuid.NewString()
	applicationCommandID := uuid.NewString()
	reversalCommandID := uuid.NewString()
	if _, err := pool.Exec(ctx, "ALTER TABLE "+applications+" "+
		"DROP CONSTRAINT pymes_application_reversal_reason_hash_check; "+
		"ALTER TABLE "+applications+" DROP COLUMN reversal_reason_hash; "+
		"DROP INDEX "+schema+".pymes_journal_entries_tenant_date_created_idx; "+
		"DROP INDEX "+schema+".pymes_journal_lines_tenant_entry_idx"); err != nil {
		t.Fatalf("prepare historical schema shape: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO "+entries+` (
			id, tenant_id, entry_number, entry_date, description, status, created_by
		) VALUES ($1, $2, $3, current_date, 'historical reversal fixture', 'POSTED', $4)`,
		entryID,
		tenant.TenantID,
		"HIST-REV-"+suffix,
		tenant.ActorID,
	); err != nil {
		t.Fatalf("prepare historical journal entry: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO "+openItems+` (
			id, party_ref, kind, original_amount, remaining_amount, currency,
			journal_entry_id, created_at
		) VALUES
			($1, 'party-debit', 'debit', 100, 50, 'ARS', $3, now()),
			($2, 'party-credit', 'credit', 100, 50, 'ARS', $3, now())`,
		debitOpenItemID,
		creditOpenItemID,
		entryID,
	); err != nil {
		t.Fatalf("prepare historical open items: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO "+applications+` (
			id, command_id, debit_open_item_id, credit_open_item_id, amount,
			currency, applied_at, reversal_command_id, reversed_at
		) VALUES ($1, $2, $3, $4, 50, 'ARS', now(), $5, now())`,
		applicationID,
		applicationCommandID,
		debitOpenItemID,
		creditOpenItemID,
		reversalCommandID,
	); err != nil {
		t.Fatalf("prepare unverifiable historical reversal: %v", err)
	}

	upgradeSQL, err := os.ReadFile(filepath.Join(
		"..",
		"..",
		"migrations",
		"pymes-accounting",
		"005_headless_reversal_integrity_reporting.up.sql",
	))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(upgradeSQL)); err == nil {
		t.Fatal("migration accepted a reversed application without a reversal reason hash")
	} else if !strings.Contains(
		err.Error(),
		"cannot enforce application reversal integrity in schema "+tenant.SchemaName,
	) || !strings.Contains(err.Error(), "reversed application(s) have no reversal reason hash") {
		t.Fatalf("migration error=%v", err)
	}

	var reasonHashColumns, reasonHashConstraints, journalIndexes, lineIndexes int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM information_schema.columns
			 WHERE table_schema=$1
			   AND table_name='pymes_open_item_applications'
			   AND column_name='reversal_reason_hash'),
			(SELECT count(*)
			 FROM pg_constraint AS check_constraint
			 JOIN pg_class AS relation ON relation.oid=check_constraint.conrelid
			 JOIN pg_namespace AS namespace ON namespace.oid=relation.relnamespace
			 WHERE namespace.nspname=$1
			   AND relation.relname='pymes_open_item_applications'
			   AND check_constraint.conname='pymes_application_reversal_reason_hash_check'),
			(SELECT count(*) FROM pg_indexes
			 WHERE schemaname=$1
			   AND indexname='pymes_journal_entries_tenant_date_created_idx'),
			(SELECT count(*) FROM pg_indexes
			 WHERE schemaname=$1
			   AND indexname='pymes_journal_lines_tenant_entry_idx')`,
		tenant.SchemaName,
	).Scan(
		&reasonHashColumns,
		&reasonHashConstraints,
		&journalIndexes,
		&lineIndexes,
	); err != nil {
		t.Fatal(err)
	}
	if reasonHashColumns != 0 || reasonHashConstraints != 0 || journalIndexes != 0 || lineIndexes != 0 {
		t.Fatalf(
			"failed migration changed schema: hash_columns=%d constraints=%d journal_indexes=%d line_indexes=%d",
			reasonHashColumns,
			reasonHashConstraints,
			journalIndexes,
			lineIndexes,
		)
	}

	var persistedReversalCommandID string
	if err := pool.QueryRow(
		ctx,
		"SELECT reversal_command_id::text FROM "+applications+" WHERE id=$1",
		applicationID,
	).Scan(&persistedReversalCommandID); err != nil {
		t.Fatal(err)
	}
	if persistedReversalCommandID != reversalCommandID {
		t.Fatalf(
			"historical reversal command=%s want=%s",
			persistedReversalCommandID,
			reversalCommandID,
		)
	}
}

func TestBoundaryReadinessRequiresLatestHeadlessMigration(t *testing.T) {
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_TEST_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		t.Fatal("ACCOUNTING_DATABASE_TEST_URL or DATABASE_URL is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store, _, _, _ := provisionHeadlessOrganization(
		t,
		ctx,
		pool,
		"org_readiness_"+strings.ReplaceAll(uuid.NewString(), "-", ""),
		"Readiness Organization",
	)
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("fully migrated store is not ready: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		DELETE FROM public.pymes_headless_schema_migrations
		WHERE version='005_headless_reversal_integrity_reporting'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `
			INSERT INTO public.pymes_headless_schema_migrations(version)
			VALUES ('005_headless_reversal_integrity_reporting')
			ON CONFLICT (version) DO NOTHING`)
	})
	if err := store.Ping(ctx); err == nil ||
		!strings.Contains(err.Error(), "005_headless_reversal_integrity_reporting") {
		t.Fatalf("readiness without 005 error=%v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.pymes_headless_schema_migrations(version)
		VALUES ('005_headless_reversal_integrity_reporting')
		ON CONFLICT (version) DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("restored migration did not restore readiness: %v", err)
	}
}

func assertHeadlessIntegrityShape(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	schemaName string,
) {
	t.Helper()
	var reasonHashColumnCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*)
		FROM information_schema.columns
		WHERE table_schema=$1
		  AND table_name='pymes_open_item_applications'
		  AND column_name='reversal_reason_hash'
		  AND data_type='character'
		  AND character_maximum_length=64`,
		schemaName,
	).Scan(&reasonHashColumnCount); err != nil {
		t.Fatal(err)
	}
	if reasonHashColumnCount != 1 {
		t.Fatalf("schema=%s reversal_reason_hash columns=%d", schemaName, reasonHashColumnCount)
	}
	var reasonHashConstraintCount int
	var reasonHashConstraintDefinition string
	if err := pool.QueryRow(ctx, `
		SELECT count(*), min(pg_get_constraintdef(check_constraint.oid))
		FROM pg_constraint AS check_constraint
		JOIN pg_class AS relation ON relation.oid=check_constraint.conrelid
		JOIN pg_namespace AS namespace ON namespace.oid=relation.relnamespace
		WHERE namespace.nspname=$1
		  AND relation.relname='pymes_open_item_applications'
		  AND check_constraint.conname='pymes_application_reversal_reason_hash_check'`,
		schemaName,
	).Scan(&reasonHashConstraintCount, &reasonHashConstraintDefinition); err != nil {
		t.Fatal(err)
	}
	if reasonHashConstraintCount != 1 {
		t.Fatalf(
			"schema=%s reversal reason hash constraints=%d",
			schemaName,
			reasonHashConstraintCount,
		)
	}
	for _, fragment := range []string{
		"reversal_command_id IS NULL",
		"reversed_at IS NULL",
		"reversal_reason_hash IS NULL",
		"reversal_command_id IS NOT NULL",
		"reversed_at IS NOT NULL",
		"reversal_reason_hash IS NOT NULL",
		"^[0-9a-f]{64}$",
	} {
		if !strings.Contains(reasonHashConstraintDefinition, fragment) {
			t.Fatalf(
				"schema=%s reversal reason constraint=%q missing %q",
				schemaName,
				reasonHashConstraintDefinition,
				fragment,
			)
		}
	}

	indexes := map[string]string{
		"pymes_journal_entries_tenant_date_created_idx": "(tenant_id, entry_date DESC, created_at DESC, id DESC)",
		"pymes_journal_lines_tenant_entry_idx":          "(tenant_id, journal_entry_id)",
	}
	for indexName, columns := range indexes {
		var definition string
		if err := pool.QueryRow(ctx, `
			SELECT indexdef
			FROM pg_indexes
			WHERE schemaname=$1 AND indexname=$2`,
			schemaName,
			indexName,
		).Scan(&definition); err != nil {
			t.Fatalf("schema=%s index=%s: %v", schemaName, indexName, err)
		}
		if !strings.Contains(definition, columns) {
			t.Fatalf(
				"schema=%s index=%s definition=%q want columns %q",
				schemaName,
				indexName,
				definition,
				columns,
			)
		}
	}
}

func performAdminProvision(
	t *testing.T,
	serverURL string,
	organizationID string,
	displayName string,
	idempotencyKey string,
	authorization string,
) int {
	t.Helper()
	status, err := doAdminProvision(
		serverURL,
		organizationID,
		displayName,
		idempotencyKey,
		authorization,
	)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func doAdminProvision(
	serverURL string,
	organizationID string,
	displayName string,
	idempotencyKey string,
	authorization string,
) (int, error) {
	body := `{"organization_id":"` + organizationID +
		`","display_name":"` + displayName + `"}`
	sum := sha256.Sum256([]byte(body))
	request, err := http.NewRequest(
		http.MethodPut,
		serverURL+"/internal/v1/organizations/"+organizationID,
		strings.NewReader(body),
	)
	if err != nil {
		return 0, err
	}
	request.Header.Set("Authorization", authorization)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)
	request.Header.Set("X-Payload-Digest", hex.EncodeToString(sum[:]))
	request.Header.Set("X-Request-ID", "request-admin-integration")
	request.Header.Set("X-Correlation-ID", "correlation-admin-integration")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	return response.StatusCode, nil
}
