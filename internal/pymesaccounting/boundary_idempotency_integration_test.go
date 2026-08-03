//go:build integration

package pymesaccounting_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestBoundaryMutationsCommitOneConcurrentReceipt(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	start := time.Date(time.Now().UTC().Year()+4, time.January, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(start.Year(), time.December, 31, 0, 0, 0, 0, time.UTC)
	periodMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "period-create-concurrent",
		PayloadHash:    strings.Repeat("1", 64),
		Audit:          integrationAuditMetadata("correlation-period-create-concurrent"),
	}

	const workers = 12
	type periodResult struct {
		period   pymesaccounting.Period
		replayed bool
		err      error
	}
	periodResults := make(chan periodResult, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			period, replayed, err := bridge.CreatePeriodIdempotent(
				fixture.ctx, periodMetadata, start, end,
			)
			periodResults <- periodResult{period: period, replayed: replayed, err: err}
		}()
	}
	wait.Wait()
	close(periodResults)

	var periodID string
	created, replayed := 0, 0
	for result := range periodResults {
		if result.err != nil {
			t.Fatalf("concurrent period creation: %v", result.err)
		}
		if periodID == "" {
			periodID = result.period.ID
		}
		if result.period.ID != periodID {
			t.Fatalf("period=%s want=%s", result.period.ID, periodID)
		}
		if result.replayed {
			replayed++
		} else {
			created++
		}
	}
	if created != 1 || replayed != workers-1 {
		t.Fatalf("created=%d replayed=%d", created, replayed)
	}

	changedPeriod := periodMetadata
	changedPeriod.PayloadHash = strings.Repeat("2", 64)
	if _, _, err := bridge.CreatePeriodIdempotent(
		fixture.ctx,
		changedPeriod,
		start.AddDate(1, 0, 0),
		end.AddDate(1, 0, 0),
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("period hash conflict=%v", err)
	}

	periods := integrationTable(fixture.tenant.SchemaName, "pymes_periods")
	var periodCount, receiptCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE id=$1),
			(SELECT count(*) FROM public.pymes_accounting_commands
			 WHERE organization_id=$2 AND operation='create_period'
			   AND idempotency_key=$3)`, periods),
		periodID, fixture.orgID, periodMetadata.IdempotencyKey,
	).Scan(&periodCount, &receiptCount); err != nil {
		t.Fatal(err)
	}
	if periodCount != 1 || receiptCount != 1 {
		t.Fatalf("periods=%d receipts=%d", periodCount, receiptCount)
	}

	transitionMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "period-transition-concurrent",
		PayloadHash:    strings.Repeat("3", 64),
		Audit:          integrationAuditMetadata("correlation-period-transition-concurrent"),
	}
	transitionResults := make(chan periodResult, workers)
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			period, wasReplay, err := bridge.TransitionPeriodIdempotent(
				fixture.ctx, transitionMetadata, periodID, "soft_closed",
			)
			transitionResults <- periodResult{period: period, replayed: wasReplay, err: err}
		}()
	}
	wait.Wait()
	close(transitionResults)
	transitioned, replayed := 0, 0
	for result := range transitionResults {
		if result.err != nil {
			t.Fatalf("concurrent period transition: %v", result.err)
		}
		if result.period.Status != "soft_closed" {
			t.Fatalf("period status=%s", result.period.Status)
		}
		if result.replayed {
			replayed++
		} else {
			transitioned++
		}
	}
	if transitioned != 1 || replayed != workers-1 {
		t.Fatalf("transitioned=%d replayed=%d", transitioned, replayed)
	}
	changedTransition := transitionMetadata
	changedTransition.PayloadHash = strings.Repeat("4", 64)
	if _, _, err := bridge.TransitionPeriodIdempotent(
		fixture.ctx, changedTransition, periodID, "locked",
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("transition hash conflict=%v", err)
	}
}

func TestOpenItemApplicationAndReversalAreConcurrentAndAtomic(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	now := time.Now().UTC().Truncate(time.Second).Add(123456789 * time.Nanosecond)
	sale := fixture.command("sales_invoice", "application-sale", now)
	sale.IdempotencyHash = strings.Repeat("5", 64)
	saleResult, err := fixture.bridge.Post(fixture.ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	payment := fixture.command("payment", "application-payment", now)
	payment.IdempotencyHash = strings.Repeat("6", 64)
	payment.Lines = []pymesaccounting.MoneyLine{
		{
			AccountCode: "1100", Debit: "50.00", Credit: "0", Currency: "ARS",
		},
		{
			AccountCode: "1200", Debit: "0", Credit: "50.00", Currency: "ARS",
			OpenItem: true, PartyRef: "party-atomic",
		},
	}
	paymentResult, err := fixture.bridge.Post(fixture.ctx, payment)
	if err != nil {
		t.Fatal(err)
	}

	command := pymesaccounting.ApplicationCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "application-concurrent",
		IdempotencyHash: strings.Repeat("7", 64),
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("8", 64),
		DebitOpenItemID: saleResult.OpenItemIDs[0], CreditOpenItemID: paymentResult.OpenItemIDs[0],
		Amount: "50.00", Currency: "ARS", AppliedAt: now,
		CorrelationID: "correlation-application-concurrent",
		Audit:         integrationAuditMetadata("correlation-application-concurrent"),
	}
	type applicationResult struct {
		application pymesaccounting.OpenItemApplication
		replayed    bool
		err         error
	}
	const workers = 12
	results := make(chan applicationResult, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			application, replayed, err := bridge.ApplyOpenItemsIdempotent(
				fixture.ctx, command,
			)
			results <- applicationResult{application: application, replayed: replayed, err: err}
		}()
	}
	wait.Wait()
	close(results)

	var application pymesaccounting.OpenItemApplication
	applied, replayed := 0, 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent application: %v", result.err)
		}
		if application.ID == "" {
			application = result.application
		}
		if result.application.ID != application.ID ||
			!result.application.DebitRemainingAmount.Equal(application.DebitRemainingAmount) ||
			!result.application.CreditRemainingAmount.Equal(application.CreditRemainingAmount) {
			t.Fatalf("non-canonical application=%+v want=%+v", result.application, application)
		}
		if result.replayed {
			replayed++
		} else {
			applied++
		}
	}
	if applied != 1 || replayed != workers-1 {
		t.Fatalf("applied=%d replayed=%d", applied, replayed)
	}
	canonicalAppliedAt := time.UnixMicro(now.UnixMicro()).UTC()
	if !application.AppliedAt.Equal(canonicalAppliedAt) {
		t.Fatalf(
			"applied_at=%s want PostgreSQL precision %s",
			application.AppliedAt,
			canonicalAppliedAt,
		)
	}
	newApplicationKey := command
	newApplicationKey.IdempotencyKey = "application-same-command-new-key"
	newApplicationKey.IdempotencyHash = strings.Repeat("d", 64)
	newApplicationKey.AppliedAt = canonicalAppliedAt.Add(time.Nanosecond)
	sameApplication, wasReplay, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		newApplicationKey,
	)
	if err != nil {
		t.Fatalf("same application command with new key: %v", err)
	}
	if !wasReplay || sameApplication.ID != application.ID {
		t.Fatalf(
			"same application command replayed=%v application=%+v want id=%s",
			wasReplay,
			sameApplication,
			application.ID,
		)
	}

	changed := command
	changed.CommandID = uuid.NewString()
	changed.IdempotencyHash = strings.Repeat("9", 64)
	changed.Amount = "1.00"
	if _, _, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx, changed,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("application hash conflict=%v", err)
	}

	reversal := pymesaccounting.ApplicationReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "application-reversal-concurrent",
		IdempotencyHash: strings.Repeat("a", 64),
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("b", 64),
		ApplicationID:   application.ID,
		ReversedAt:      now.Add(time.Minute),
		Reason:          "integration reversal",
		CorrelationID:   "correlation-application-reversal",
		Audit:           integrationAuditMetadata("correlation-application-reversal"),
	}
	reversalResults := make(chan applicationResult, workers)
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			value, wasReplay, err := bridge.ReverseOpenItemApplicationIdempotent(
				fixture.ctx, reversal,
			)
			reversalResults <- applicationResult{
				application: value, replayed: wasReplay, err: err,
			}
		}()
	}
	wait.Wait()
	close(reversalResults)
	reversed, replayed := 0, 0
	for result := range reversalResults {
		if result.err != nil {
			t.Fatalf("concurrent application reversal: %v", result.err)
		}
		if result.application.ID != application.ID ||
			result.application.ReversedAt == nil {
			t.Fatalf("reversal=%+v", result.application)
		}
		if result.replayed {
			replayed++
		} else {
			reversed++
		}
	}
	if reversed != 1 || replayed != workers-1 {
		t.Fatalf("reversed=%d replayed=%d", reversed, replayed)
	}
	canonicalReversedAt := time.UnixMicro(reversal.ReversedAt.UnixMicro()).UTC()
	newReversalKey := reversal
	newReversalKey.IdempotencyKey = "application-reversal-same-command-new-key"
	newReversalKey.IdempotencyHash = strings.Repeat("e", 64)
	newReversalKey.ReversedAt = canonicalReversedAt.Add(time.Nanosecond)
	sameReversal, wasReplay, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		newReversalKey,
	)
	if err != nil {
		t.Fatalf("same application reversal with new key: %v", err)
	}
	if !wasReplay || sameReversal.ID != application.ID ||
		sameReversal.ReversedAt == nil ||
		!sameReversal.ReversedAt.Equal(canonicalReversedAt) {
		t.Fatalf(
			"same reversal replayed=%v reversal=%+v want application=%s at=%s",
			wasReplay,
			sameReversal,
			application.ID,
			canonicalReversedAt,
		)
	}

	changedReversal := reversal
	changedReversal.IdempotencyKey = "application-reversal-changed-reason"
	changedReversal.IdempotencyHash = strings.Repeat("f", 64)
	changedReversal.Reason = "changed"
	if _, _, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx, changedReversal,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("application reversal reason conflict=%v", err)
	}
	changedReversalTime := reversal
	changedReversalTime.IdempotencyKey = "application-reversal-changed-time"
	changedReversalTime.IdempotencyHash = strings.Repeat("0", 64)
	changedReversalTime.ReversedAt = canonicalReversedAt.Add(time.Microsecond)
	if _, _, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx, changedReversalTime,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("application reversal timestamp conflict=%v", err)
	}

	openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
	applications := integrationTable(fixture.tenant.SchemaName, "pymes_open_item_applications")
	var debitRemaining, creditRemaining string
	var applicationCount, applicationReceiptCount, reversalReceiptCount int
	var reversalReasonHashLength int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT remaining_amount::text FROM %s WHERE id=$1),
			(SELECT remaining_amount::text FROM %s WHERE id=$2),
			(SELECT count(*) FROM %s WHERE command_id=$3),
			(SELECT count(*) FROM public.pymes_accounting_commands
			 WHERE organization_id=$4
			   AND operation='mutation:open_item_application'
			   AND idempotency_key=$5),
			(SELECT count(*) FROM public.pymes_accounting_commands
			 WHERE organization_id=$4
			   AND operation='mutation:open_item_application_reversal'
			   AND idempotency_key=$6),
			(SELECT length(reversal_reason_hash) FROM %s WHERE id=$7)`,
		openItems, openItems, applications, applications),
		command.DebitOpenItemID, command.CreditOpenItemID, command.CommandID,
		fixture.orgID, command.IdempotencyKey, reversal.IdempotencyKey, application.ID,
	).Scan(
		&debitRemaining, &creditRemaining, &applicationCount,
		&applicationReceiptCount, &reversalReceiptCount, &reversalReasonHashLength,
	); err != nil {
		t.Fatal(err)
	}
	assertDecimalEqual(t, debitRemaining, "121.00")
	assertDecimalEqual(t, creditRemaining, "50.00")
	if applicationCount != 1 || applicationReceiptCount != 1 || reversalReceiptCount != 1 {
		t.Fatalf(
			"applications=%d application_receipts=%d reversal_receipts=%d",
			applicationCount, applicationReceiptCount, reversalReceiptCount,
		)
	}
	if reversalReasonHashLength != 64 {
		t.Fatalf("reversal reason hash length=%d want=64", reversalReasonHashLength)
	}
}

func restrictedRuntimeBridge(
	t *testing.T,
	fixture atomicPostingFixture,
) *pymesaccounting.Bridge {
	t.Helper()
	config, err := pgxpool.ParseConfig(fixture.pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	if config.ConnConfig.RuntimeParams == nil {
		config.ConnConfig.RuntimeParams = make(map[string]string)
	}
	config.ConnConfig.RuntimeParams["role"] = fixture.runtimeRole
	pool, err := pgxpool.NewWithConfig(fixture.ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(fixture.ctx); err != nil {
		t.Fatalf("connect with restricted accounting runtime role: %v", err)
	}
	store := pymesaccountingdb.NewBoundaryStore(pool)
	registry := pymesaccountingdb.NewTenantRegistry(pool)
	return pymesaccounting.NewBridge(registry, store, store)
}
