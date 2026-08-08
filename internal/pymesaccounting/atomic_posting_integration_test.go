//go:build integration

package pymesaccounting_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type integrationAuthorizer struct {
	correlationID string
}

func (a integrationAuthorizer) AuthorizeCredential(
	_ context.Context,
	_ string,
	_ string,
	organizationID string,
) (pymesaccounting.InternalIdentity, error) {
	return pymesaccounting.InternalIdentity{
		Subject:        "worker:integration",
		OrganizationID: organizationID,
		Roles:          []string{"service"},
		RequestID:      "request-integration",
		CorrelationID:  a.correlationID,
		TokenID:        "token-integration",
	}, nil
}

type atomicPostingFixture struct {
	ctx         context.Context
	pool        *pgxpool.Pool
	store       *pymesaccountingdb.BoundaryStore
	registry    *pymesaccountingdb.TenantRegistry
	tenant      pymesaccounting.Tenant
	bridge      *pymesaccounting.Bridge
	orgID       string
	runtimeRole string
}

func newAtomicPostingFixture(t *testing.T) atomicPostingFixture {
	t.Helper()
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
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	orgID := "org_atomic_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	store, registry, tenant, runtimeRole := provisionHeadlessOrganization(
		t, ctx, pool, orgID, "Atomic Posting Organization",
	)
	return atomicPostingFixture{
		ctx: ctx, pool: pool, store: store, registry: registry, tenant: tenant,
		bridge: pymesaccounting.NewBridge(registry, store, store),
		orgID:  orgID, runtimeRole: runtimeRole,
	}
}

func (f atomicPostingFixture) command(sourceType, sourceID string, at time.Time) pymesaccounting.PostingCommand {
	correlationID := "correlation:" + sourceType + ":" + sourceID
	return pymesaccounting.PostingCommand{
		CommandID: uuid.NewString(), OrganizationID: f.orgID,
		IdempotencyKey:  "atomic:" + sourceType + ":" + sourceID,
		IdempotencyHash: strings.Repeat("f", 64),
		CorrelationID:   correlationID,
		Audit:           integrationAuditMetadata(correlationID),
		SourceType:      sourceType, SourceID: sourceID, SourceVersion: 1,
		SnapshotDigest: strings.Repeat("c", 64), EffectiveAt: at.UTC(),
		Description: "Atomic integration posting",
		Lines: []pymesaccounting.MoneyLine{
			{AccountCode: "1200", Debit: "121.00", Credit: "0", Currency: "ARS", OpenItem: true, PartyRef: "party-atomic"},
			{AccountCode: "4100", Debit: "0", Credit: "121.00", Currency: "ARS"},
		},
	}
}

func integrationAuditMetadata(correlationID string) pymesaccounting.AuditMetadata {
	return pymesaccounting.AuditMetadata{
		ActorRef: "actor:integration", WorkloadRef: "worker:integration",
		RequestID: "request:integration", CorrelationID: correlationID,
		TokenID: "token:integration",
	}
}

func TestPostingCommandIsAtomicAndConcurrentRetriesConverge(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	command := fixture.command("sales_invoice", "sale-concurrent", time.Now())

	const workers = 16
	results := make(chan pymesaccounting.PostingResult, workers)
	errs := make(chan error, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			result, err := fixture.bridge.Post(fixture.ctx, command)
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	wait.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent post: %v", err)
	}

	var journalEntryID string
	posted, duplicates, returned := 0, 0, 0
	for result := range results {
		returned++
		if journalEntryID == "" {
			journalEntryID = result.JournalEntryID
		}
		if result.JournalEntryID != journalEntryID {
			t.Fatalf("retry returned journal %s, want %s", result.JournalEntryID, journalEntryID)
		}
		switch result.Status {
		case "posted":
			posted++
		case "duplicate":
			duplicates++
		default:
			t.Fatalf("unexpected status %q", result.Status)
		}
	}
	if returned != workers || posted != 1 || duplicates != workers-1 {
		t.Fatalf("returned=%d posted=%d duplicates=%d", returned, posted, duplicates)
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_posting_claims")
	var entryCount, lineCount, openItemCount, claimCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE id=$1),
			(SELECT count(*) FROM %s WHERE journal_entry_id=$1),
			(SELECT count(*) FROM %s WHERE journal_entry_id=$1),
			(SELECT count(*) FROM %s WHERE journal_entry_id=$1)`,
		entries, lines, openItems, claims), journalEntryID).
		Scan(&entryCount, &lineCount, &openItemCount, &claimCount); err != nil {
		t.Fatal(err)
	}
	if entryCount != 1 || lineCount != 2 || openItemCount != 1 || claimCount != 1 {
		t.Fatalf("entry=%d lines=%d open_items=%d claims=%d", entryCount, lineCount, openItemCount, claimCount)
	}

	changed := command
	changed.Description = "same source with changed payload"
	changed.IdempotencyHash = strings.Repeat("e", 64)
	if _, err := fixture.bridge.Post(fixture.ctx, changed); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed payload accepted: %v", err)
	}

	otherContext := command
	otherContext.CommandID = uuid.NewString()
	otherContext.SourceType = "purchase_invoice"
	otherContext.Description = "same external ID in another bounded context"
	otherContext.IdempotencyKey = "atomic:purchase_invoice:" + otherContext.SourceID
	otherContext.IdempotencyHash = strings.Repeat("d", 64)
	otherContext.CorrelationID = "correlation:purchase_invoice:" + otherContext.SourceID
	otherContext.Audit = integrationAuditMetadata(otherContext.CorrelationID)
	distinct, err := fixture.bridge.Post(fixture.ctx, otherContext)
	if err != nil {
		t.Fatal(err)
	}
	if distinct.JournalEntryID == journalEntryID {
		t.Fatal("SourceType was not included in the journal source identity")
	}

	first := fixture.command("sales_invoice", "idempotency-source-a", time.Now())
	second := fixture.command("sales_invoice", "idempotency-source-b", time.Now())
	first.IdempotencyKey = "shared-concurrent-idempotency-key"
	second.IdempotencyKey = first.IdempotencyKey
	first.IdempotencyHash = strings.Repeat("1", 64)
	second.IdempotencyHash = strings.Repeat("2", 64)
	idempotencyErrs := make(chan error, 2)
	for _, candidate := range []pymesaccounting.PostingCommand{first, second} {
		candidate := candidate
		go func() {
			_, err := fixture.bridge.Post(fixture.ctx, candidate)
			idempotencyErrs <- err
		}()
	}
	successes, conflicts := 0, 0
	for range 2 {
		err := <-idempotencyErrs
		switch {
		case err == nil:
			successes++
		case errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused):
			conflicts++
		default:
			t.Fatalf("unexpected idempotency result: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("idempotency successes=%d conflicts=%d", successes, conflicts)
	}
}

func TestConcurrentHTTPRetriesReturnOneCanonicalEvent(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	server := httptest.NewServer(pymesaccounting.NewHTTPHandler(
		fixture.bridge,
		integrationAuthorizer{correlationID: "correlation-http-concurrent"},
	))
	defer server.Close()

	commandID := uuid.NewString()
	body := fmt.Sprintf(`{
		"command_id":"%s",
		"organization_id":"%s",
		"idempotency_key":"http-concurrent-idempotency-key",
		"correlation_id":"correlation-http-concurrent",
		"source_version":1,
		"snapshot_digest":"%s",
		"source":{"type":"sales_invoice","id":"sale-http-concurrent","version":1,"digest":"%s"},
		"effective_at":"%s",
		"description":"Concurrent HTTP sale",
		"lines":[
			{"account_code":"1200","debit":"121.00","credit":"0","currency":"ARS","open_item":true,"party_ref":"party-http"},
			{"account_code":"4100","debit":"0","credit":"121.00","currency":"ARS"}
		]
	}`, commandID, fixture.orgID, strings.Repeat("d", 64), strings.Repeat("d", 64), time.Now().UTC().Format(time.RFC3339Nano))

	type response struct {
		status int
		event  struct {
			EventID        string `json:"event_id"`
			JournalEntryID string `json:"journal_entry_id"`
			Status         string `json:"status"`
			OccurredAt     string `json:"occurred_at"`
		}
		body []byte
		err  error
	}
	const workers = 12
	responses := make(chan response, workers)
	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			<-start
			request, err := http.NewRequest(
				http.MethodPost,
				server.URL+"/internal/v1/organizations/"+fixture.orgID+"/posting-commands",
				strings.NewReader(body),
			)
			if err != nil {
				responses <- response{err: err}
				return
			}
			request.Header.Set("Authorization", "Bearer integration")
			request.Header.Set("Idempotency-Key", "http-concurrent-idempotency-key")
			request.Header.Set("X-Correlation-ID", "correlation-http-concurrent")
			httpResponse, err := http.DefaultClient.Do(request)
			if err != nil {
				responses <- response{err: err}
				return
			}
			defer httpResponse.Body.Close()
			value := response{status: httpResponse.StatusCode}
			value.body, err = io.ReadAll(httpResponse.Body)
			if err == nil {
				err = json.Unmarshal(value.body, &value.event)
			}
			if err != nil && !errors.Is(err, io.EOF) {
				value.err = err
			}
			responses <- value
		}()
	}
	close(start)
	wait.Wait()
	close(responses)

	created, replayed := 0, 0
	var eventID, journalEntryID, occurredAt string
	var canonicalBody []byte
	for value := range responses {
		if value.err != nil {
			t.Fatal(value.err)
		}
		switch value.status {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		default:
			t.Fatalf("unexpected HTTP status %d", value.status)
		}
		if eventID == "" {
			eventID, journalEntryID, occurredAt = value.event.EventID,
				value.event.JournalEntryID, value.event.OccurredAt
			canonicalBody = append([]byte(nil), value.body...)
		}
		if value.event.EventID != eventID || value.event.JournalEntryID != journalEntryID ||
			value.event.Status != "posted" || value.event.OccurredAt != occurredAt ||
			!bytes.Equal(value.body, canonicalBody) {
			t.Fatalf("non-canonical response=%+v want event=%s journal=%s", value, eventID, journalEntryID)
		}
	}
	if created != 1 || replayed != workers-1 || eventID == "" || journalEntryID == "" {
		t.Fatalf("created=%d replayed=%d event=%q journal=%q", created, replayed, eventID, journalEntryID)
	}
	var receiptStatus, receiptEventID, receiptJournalID, receiptOccurredAt string
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT result->>'status', result->>'event_id', result->>'journal_entry_id',
		       result->>'occurred_at'
		FROM public.pymes_accounting_commands
		WHERE organization_id=$1 AND operation='posting' AND idempotency_key=$2`,
		fixture.orgID, "http-concurrent-idempotency-key",
	).Scan(&receiptStatus, &receiptEventID, &receiptJournalID, &receiptOccurredAt); err != nil {
		t.Fatal(err)
	}
	if receiptStatus != "posted" || receiptEventID != eventID ||
		receiptJournalID != journalEntryID || receiptOccurredAt != occurredAt {
		t.Fatalf(
			"receipt status=%q event=%q journal=%q occurred=%q",
			receiptStatus, receiptEventID, receiptJournalID, receiptOccurredAt,
		)
	}
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	var journalCount int
	if err := fixture.pool.QueryRow(
		fixture.ctx,
		"SELECT count(*) FROM "+entries+" WHERE id=$1",
		journalEntryID,
	).Scan(&journalCount); err != nil {
		t.Fatal(err)
	}
	if journalCount != 1 {
		t.Fatalf("journal count=%d want=1", journalCount)
	}
	var actorRef, workloadRef, requestID, correlationID, tokenID, resourceID string
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT actor_ref, workload_ref, request_id, correlation_id, token_id,
		       resource_id
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1 AND action='posting.completed'
		  AND command_id=$2`,
		fixture.orgID,
		commandID,
	).Scan(
		&actorRef,
		&workloadRef,
		&requestID,
		&correlationID,
		&tokenID,
		&resourceID,
	); err != nil {
		t.Fatal(err)
	}
	if actorRef != "worker:integration" ||
		workloadRef != "worker:integration" ||
		requestID != "request-integration" ||
		correlationID != "correlation-http-concurrent" ||
		tokenID != "token-integration" ||
		resourceID != journalEntryID {
		t.Fatalf(
			"completed audit actor=%q workload=%q request=%q correlation=%q token=%q resource=%q",
			actorRef,
			workloadRef,
			requestID,
			correlationID,
			tokenID,
			resourceID,
		)
	}
}

func TestPostingFailureRollsBackJournalLinesOpenItemsAndClaim(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
	constraint := pgx.Identifier{"test_force_open_item_failure"}.Sanitize()
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		ALTER TABLE %s
		ADD CONSTRAINT %s CHECK (party_ref IS DISTINCT FROM 'force-rollback')`,
		openItems, constraint)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = fixture.pool.Exec(context.Background(), fmt.Sprintf(`
			ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s`, openItems, constraint))
	})

	command := fixture.command("sales_invoice", "sale-force-rollback", time.Now())
	command.Lines[0].PartyRef = "force-rollback"
	if _, err := fixture.bridge.Post(fixture.ctx, command); err == nil {
		t.Fatal("posting unexpectedly succeeded")
	}

	sourceID := pymesaccounting.PostingSourceUUID(command.SourceType, command.SourceID, command.SourceVersion)
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_posting_claims")
	var entryCount, lineCount, openItemCount, claimCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE source_type=$1 AND source_id=$2),
			(SELECT count(*) FROM %s l JOIN %s e ON e.id=l.journal_entry_id
			 WHERE e.source_type=$1 AND e.source_id=$2),
			(SELECT count(*) FROM %s WHERE source_document_id=$3),
			(SELECT count(*) FROM %s WHERE journal_source_type=$1 AND journal_source_id=$2)`,
		entries, lines, entries, openItems, claims),
		pymesaccounting.PostingJournalSourceType, sourceID, command.SourceID).
		Scan(&entryCount, &lineCount, &openItemCount, &claimCount); err != nil {
		t.Fatal(err)
	}
	if entryCount != 0 || lineCount != 0 || openItemCount != 0 || claimCount != 0 {
		t.Fatalf("rollback leaked entry=%d lines=%d open_items=%d claims=%d",
			entryCount, lineCount, openItemCount, claimCount)
	}
}

func TestConcurrentSourcesGetUniqueJournalNumbers(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	const workers = 20
	errs := make(chan error, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for index := range workers {
		index := index
		go func() {
			defer wait.Done()
			command := fixture.command("sales_invoice", fmt.Sprintf("numbering-%02d", index), time.Now())
			_, err := fixture.bridge.Post(fixture.ctx, command)
			errs <- err
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent numbered posting: %v", err)
		}
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	var total, distinct int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT count(*), count(DISTINCT entry_number)
		FROM %s
		WHERE source_type=$1`, entries), pymesaccounting.PostingJournalSourceType).
		Scan(&total, &distinct); err != nil {
		t.Fatal(err)
	}
	if total != workers || distinct != workers {
		t.Fatalf("journal numbers total=%d distinct=%d", total, distinct)
	}
}

func TestHeadlessChartPostsPurchaseWithVATReceivable(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	command := pymesaccounting.PostingCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "purchase-vat-receivable-command",
		IdempotencyHash: strings.Repeat("8", 64),
		CorrelationID:   "correlation-purchase-vat-receivable",
		Audit:           integrationAuditMetadata("correlation-purchase-vat-receivable"),
		SourceType:      "purchase_invoice", SourceID: "purchase-vat-receivable",
		SourceVersion: 1, SnapshotDigest: strings.Repeat("9", 64),
		EffectiveAt: time.Now().UTC(), Description: "Purchase with VAT credit",
		Lines: []pymesaccounting.MoneyLine{
			{AccountCode: "5100", Debit: "100.00", Credit: "0", Currency: "ARS"},
			{AccountCode: "1300", Debit: "21.00", Credit: "0", Currency: "ARS"},
			{AccountCode: "2100", Debit: "0", Credit: "121.00", Currency: "ARS", OpenItem: true, PartyRef: "supplier"},
		},
	}
	result, err := fixture.bridge.Post(fixture.ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	accounts := integrationTable(fixture.tenant.SchemaName, "accounts")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	var lineCount, accountCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE journal_entry_id=$1),
			(SELECT count(DISTINCT account.code)
			 FROM %s AS line
			 JOIN %s AS account ON account.id=line.account_id
			 WHERE line.journal_entry_id=$1
			   AND account.code IN ('5100','1300','2100'))`,
		lines, lines, accounts), result.JournalEntryID).
		Scan(&lineCount, &accountCount); err != nil {
		t.Fatal(err)
	}
	if result.Status != "posted" || lineCount != 3 || accountCount != 3 ||
		len(result.OpenItemIDs) != 1 {
		t.Fatalf("result=%+v lines=%d accounts=%d", result, lineCount, accountCount)
	}
}

func TestRestrictedRuntimePostsWithoutDDLPrivileges(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	config, err := pgxpool.ParseConfig(fixture.pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{fixture.runtimeRole}.Sanitize()
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		_, err := connection.Exec(ctx, "SET ROLE "+role)
		return err
	}
	runtimePool, err := pgxpool.NewWithConfig(fixture.ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtimePool.Close)
	store := pymesaccountingdb.NewBoundaryStore(runtimePool)
	if err := store.Ping(fixture.ctx); err != nil {
		t.Fatalf("restricted runtime readiness: %v", err)
	}
	registry := pymesaccountingdb.NewTenantRegistry(runtimePool)
	bridge := pymesaccounting.NewBridge(
		registry, store, store,
	)
	command := fixture.command("sales_invoice", "restricted-runtime-post", time.Now())
	result, err := bridge.Post(fixture.ctx, command)
	if err != nil {
		t.Fatalf("restricted runtime post: %v", err)
	}
	if result.Status != "posted" {
		t.Fatalf("restricted runtime result=%+v", result)
	}
	var superuser, createDB, createRole, bypassRLS, databaseCreate, publicCreate, tenantCreate bool
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT
			role.rolsuper,
			role.rolcreatedb,
			role.rolcreaterole,
			role.rolbypassrls,
			has_database_privilege(role.rolname,current_database(),'CREATE'),
			has_schema_privilege(role.rolname,'public','CREATE'),
			has_schema_privilege(role.rolname,$2,'CREATE')
		FROM pg_roles AS role
		WHERE role.rolname=$1`, fixture.runtimeRole, fixture.tenant.SchemaName).
		Scan(&superuser, &createDB, &createRole, &bypassRLS, &databaseCreate, &publicCreate, &tenantCreate); err != nil {
		t.Fatal(err)
	}
	if superuser || createDB || createRole || bypassRLS || databaseCreate || publicCreate || tenantCreate {
		t.Fatalf(
			"unsafe runtime super=%v createdb=%v createrole=%v bypassrls=%v db_create=%v public_create=%v tenant_create=%v",
			superuser, createDB, createRole, bypassRLS, databaseCreate, publicCreate, tenantCreate,
		)
	}
	if _, err := runtimePool.Exec(fixture.ctx, `CREATE TABLE public.runtime_must_not_create(id int)`); err == nil {
		t.Fatal("restricted accounting runtime executed public DDL")
	}
	if _, err := runtimePool.Exec(
		fixture.ctx,
		fmt.Sprintf(`CREATE TABLE %s.runtime_must_not_create(id int)`,
			pgx.Identifier{fixture.tenant.SchemaName}.Sanitize()),
	); err == nil {
		t.Fatal("restricted accounting runtime executed tenant DDL")
	}
}

func TestPeriodTransitionAndOverlapAreSerializedWithPosting(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	year := time.Now().UTC().Year() + 2
	start := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(year, time.December, 31, 0, 0, 0, 0, time.UTC)
	period, err := fixture.bridge.CreatePeriod(fixture.ctx, fixture.orgID, start, end)
	if err != nil {
		t.Fatal(err)
	}
	preClose := fixture.command("sales_invoice", "sale-before-period-lock", start)
	preCloseResult, err := fixture.bridge.Post(fixture.ctx, preClose)
	if err != nil {
		t.Fatal(err)
	}

	tx, err := fixture.pool.Begin(fixture.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(fixture.ctx) }()
	if _, err := tx.Exec(fixture.ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		"pymes-v3:period:"+fixture.tenant.TenantID); err != nil {
		t.Fatal(err)
	}
	periods := integrationTable(fixture.tenant.SchemaName, "pymes_periods")
	if _, err := tx.Exec(fixture.ctx, fmt.Sprintf(`
		UPDATE %s SET status='locked' WHERE id=$1`, periods), period.ID); err != nil {
		t.Fatal(err)
	}

	postResult := make(chan error, 1)
	command := fixture.command("sales_invoice", "sale-period-race", start)
	go func() {
		_, err := fixture.bridge.Post(fixture.ctx, command)
		postResult <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if err := tx.Commit(fixture.ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-postResult; !errors.Is(err, pymesaccounting.ErrPeriodLocked) {
		t.Fatalf("posting crossed period lock: %v", err)
	}
	replay, err := fixture.bridge.Post(fixture.ctx, preClose)
	if err != nil {
		t.Fatalf("retry of a committed posting was blocked by period close: %v", err)
	}
	if replay.Status != "duplicate" || replay.JournalEntryID != preCloseResult.JournalEntryID {
		t.Fatalf("period-close replay=%+v original=%+v", replay, preCloseResult)
	}

	overlapYear := year + 1
	overlapStart := time.Date(overlapYear, time.January, 1, 0, 0, 0, 0, time.UTC)
	overlapEnd := time.Date(overlapYear, time.December, 31, 0, 0, 0, 0, time.UTC)
	periodErrs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := fixture.bridge.CreatePeriod(fixture.ctx, fixture.orgID, overlapStart, overlapEnd)
			periodErrs <- err
		}()
	}
	first, second := <-periodErrs, <-periodErrs
	successes, overlaps := 0, 0
	for _, err := range []error{first, second} {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, pymesaccounting.ErrPeriodOverlap):
			overlaps++
		default:
			t.Fatalf("unexpected period result: %v", err)
		}
	}
	if successes != 1 || overlaps != 1 {
		t.Fatalf("period successes=%d overlaps=%d", successes, overlaps)
	}

}

func integrationTable(schema, table string) string {
	return pgx.Identifier{schema, table}.Sanitize()
}
