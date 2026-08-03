//go:build integration

package pymesaccounting_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestAtomicMutationsCommitCompletedAuditWithoutHTTPResponseReceipt(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	now := time.Now().UTC()

	sale := fixture.command("sales_invoice", "audit-sale", now)
	saleResult, err := bridge.Post(fixture.ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	assertCompletedAudit(
		t, fixture, "posting.completed", sale.CommandID,
		"journal_entry", saleResult.JournalEntryID, sale.Audit, "succeeded",
	)
	assertNoHTTPResponseReceipt(t, fixture, "posting", sale.IdempotencyKey)

	payment := fixture.command("payment", "audit-payment", now)
	payment.Lines = []pymesaccounting.MoneyLine{
		{AccountCode: "1100", Debit: "50.00", Credit: "0", Currency: "ARS"},
		{
			AccountCode: "1200", Debit: "0", Credit: "50.00", Currency: "ARS",
			OpenItem: true, PartyRef: "party-atomic",
		},
	}
	paymentResult, err := bridge.Post(fixture.ctx, payment)
	if err != nil {
		t.Fatal(err)
	}

	applicationCorrelationID := "correlation:audit:application"
	applicationCommand := pymesaccounting.ApplicationCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:   "atomic-audit-application",
		IdempotencyHash:  strings.Repeat("1", 64),
		SourceVersion:    1,
		SnapshotDigest:   strings.Repeat("2", 64),
		DebitOpenItemID:  saleResult.OpenItemIDs[0],
		CreditOpenItemID: paymentResult.OpenItemIDs[0],
		Amount:           "50.00",
		Currency:         "ARS",
		AppliedAt:        now,
		CorrelationID:    applicationCorrelationID,
		Audit:            integrationAuditMetadata(applicationCorrelationID),
	}
	application, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		applicationCommand,
	)
	if err != nil || replayed {
		t.Fatalf("application=%+v replayed=%v err=%v", application, replayed, err)
	}
	assertCompletedAudit(
		t, fixture, "open_item_application.completed", applicationCommand.CommandID,
		"application", application.ID, applicationCommand.Audit, "succeeded",
	)
	assertNoHTTPResponseReceipt(
		t, fixture, "open_item_application", applicationCommand.IdempotencyKey,
	)

	applicationReversalCorrelationID := "correlation:audit:application-reversal"
	applicationReversalCommand := pymesaccounting.ApplicationReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "atomic-audit-application-reversal",
		IdempotencyHash: strings.Repeat("3", 64),
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("4", 64),
		ApplicationID:   application.ID,
		ReversedAt:      now.Add(time.Minute),
		Reason:          "atomic audit integration reversal",
		CorrelationID:   applicationReversalCorrelationID,
		Audit:           integrationAuditMetadata(applicationReversalCorrelationID),
	}
	reversedApplication, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		applicationReversalCommand,
	)
	if err != nil || replayed {
		t.Fatalf(
			"application reversal=%+v replayed=%v err=%v",
			reversedApplication,
			replayed,
			err,
		)
	}
	assertCompletedAudit(
		t, fixture, "open_item_application_reversal.completed",
		applicationReversalCommand.CommandID,
		"application", reversedApplication.ID,
		applicationReversalCommand.Audit, "succeeded",
	)
	assertNoHTTPResponseReceipt(
		t,
		fixture,
		"open_item_application_reversal",
		applicationReversalCommand.IdempotencyKey,
	)

	original := fixture.command("sales_invoice", "audit-reversal-original", now)
	original.Lines[0].OpenItem = false
	original.Lines[0].PartyRef = ""
	originalResult, err := bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	reversalCorrelationID := "correlation:audit:journal-reversal"
	reversalCommand := pymesaccounting.ReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:         "atomic-audit-journal-reversal",
		IdempotencyHash:        strings.Repeat("5", 64),
		SourceVersion:          1,
		SnapshotDigest:         strings.Repeat("6", 64),
		OriginalJournalEntryID: originalResult.JournalEntryID,
		EffectiveAt:            now.Add(2 * time.Minute),
		Reason:                 "atomic audit journal reversal",
		CorrelationID:          reversalCorrelationID,
		Audit:                  integrationAuditMetadata(reversalCorrelationID),
	}
	reversal, err := bridge.Reverse(fixture.ctx, reversalCommand)
	if err != nil {
		t.Fatal(err)
	}
	assertCompletedAudit(
		t, fixture, "reversal.completed", reversalCommand.CommandID,
		"journal_entry", reversal.JournalEntryID, reversalCommand.Audit, "succeeded",
	)
	assertNoHTTPResponseReceipt(
		t, fixture, "reversal", reversalCommand.IdempotencyKey,
	)

	periodCorrelationID := "correlation:audit:period-create"
	periodMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "atomic-audit-period-create",
		PayloadHash:    strings.Repeat("7", 64),
		Audit:          integrationAuditMetadata(periodCorrelationID),
	}
	periodStart := time.Date(now.Year()+20, time.January, 1, 0, 0, 0, 0, time.UTC)
	periodEnd := time.Date(now.Year()+20, time.December, 31, 0, 0, 0, 0, time.UTC)
	period, replayed, err := bridge.CreatePeriodIdempotent(
		fixture.ctx,
		periodMetadata,
		periodStart,
		periodEnd,
	)
	if err != nil || replayed {
		t.Fatalf("period=%+v replayed=%v err=%v", period, replayed, err)
	}
	assertCompletedAudit(
		t, fixture, "period.create.completed", periodMetadata.CommandID,
		"period", period.ID, periodMetadata.Audit, "succeeded",
	)

	transitionCorrelationID := "correlation:audit:period-transition"
	transitionMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "atomic-audit-period-transition",
		PayloadHash:    strings.Repeat("8", 64),
		Audit:          integrationAuditMetadata(transitionCorrelationID),
	}
	transitionedPeriod, replayed, err := bridge.TransitionPeriodIdempotent(
		fixture.ctx,
		transitionMetadata,
		period.ID,
		"soft_closed",
	)
	if err != nil || replayed {
		t.Fatalf(
			"period transition=%+v replayed=%v err=%v",
			transitionedPeriod,
			replayed,
			err,
		)
	}
	assertCompletedAudit(
		t, fixture, "period.transition.completed", transitionMetadata.CommandID,
		"period", transitionedPeriod.ID, transitionMetadata.Audit, "succeeded",
	)
}

func TestAtomicPostingRollsBackMutationAndReceiptWhenAuditInsertFails(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	command := fixture.command("sales_invoice", "audit-insert-failure", time.Now().UTC())
	command.Description = "audit insert failure " + command.CommandID
	installAuditFailureTrigger(t, fixture, command.CommandID)

	if _, err := bridge.Post(fixture.ctx, command); err == nil ||
		!strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("posting error=%v want injected audit failure", err)
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	receipts := integrationTable(fixture.tenant.SchemaName, "pymes_posting_idempotency")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_posting_claims")
	var entryCount, receiptCount, claimCount, auditCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE description=$1),
			(SELECT count(*) FROM %s WHERE idempotency_key=$2),
			(SELECT count(*) FROM %s WHERE external_source_type=$3
				AND external_source_id=$4 AND source_version=$5),
			(SELECT count(*) FROM public.pymes_accounting_audit_events
				WHERE organization_id=$6 AND action='posting.completed'
					AND command_id=$7)`,
		entries,
		receipts,
		claims,
	),
		command.Description,
		command.IdempotencyKey,
		command.SourceType,
		command.SourceID,
		command.SourceVersion,
		fixture.orgID,
		command.CommandID,
	).Scan(&entryCount, &receiptCount, &claimCount, &auditCount); err != nil {
		t.Fatal(err)
	}
	if entryCount != 0 || receiptCount != 0 || claimCount != 0 || auditCount != 0 {
		t.Fatalf(
			"rollback incomplete entries=%d receipts=%d claims=%d audits=%d",
			entryCount,
			receiptCount,
			claimCount,
			auditCount,
		)
	}
}

func TestEveryAtomicBoundaryRollsBackWhenCompletedAuditInsertFails(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	now := time.Now().UTC()

	sale := fixture.command("sales_invoice", "audit-rollback-sale", now)
	saleResult, err := bridge.Post(fixture.ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	payment := fixture.command("payment", "audit-rollback-payment", now)
	payment.Lines = []pymesaccounting.MoneyLine{
		{AccountCode: "1100", Debit: "50.00", Credit: "0", Currency: "ARS"},
		{
			AccountCode: "1200", Debit: "0", Credit: "50.00", Currency: "ARS",
			OpenItem: true, PartyRef: "party-atomic",
		},
	}
	paymentResult, err := bridge.Post(fixture.ctx, payment)
	if err != nil {
		t.Fatal(err)
	}

	applicationCorrelationID := "correlation:audit:rollback-application"
	failedApplication := pymesaccounting.ApplicationCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:   "audit-rollback-application",
		IdempotencyHash:  strings.Repeat("1", 64),
		SourceVersion:    1,
		SnapshotDigest:   strings.Repeat("2", 64),
		DebitOpenItemID:  saleResult.OpenItemIDs[0],
		CreditOpenItemID: paymentResult.OpenItemIDs[0],
		Amount:           "50.00",
		Currency:         "ARS",
		AppliedAt:        now,
		CorrelationID:    applicationCorrelationID,
		Audit:            integrationAuditMetadata(applicationCorrelationID),
	}
	installAuditFailureTrigger(t, fixture, failedApplication.CommandID)
	if _, _, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		failedApplication,
	); err == nil || !strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("application error=%v want injected audit failure", err)
	}
	assertOpenItemAmounts(
		t,
		fixture,
		saleResult.OpenItemIDs[0],
		paymentResult.OpenItemIDs[0],
		"121.00",
		"50.00",
	)
	assertAtomicBoundaryRollback(
		t,
		fixture,
		"mutation:open_item_application",
		failedApplication.IdempotencyKey,
		"open_item_application.completed",
		failedApplication.CommandID,
		integrationTable(fixture.tenant.SchemaName, "pymes_open_item_applications"),
		"command_id",
		failedApplication.CommandID,
	)

	successfulApplication := failedApplication
	successfulApplication.CommandID = uuid.NewString()
	successfulApplication.IdempotencyKey = "audit-success-application"
	successfulApplication.IdempotencyHash = strings.Repeat("3", 64)
	successfulApplication.CorrelationID = "correlation:audit:success-application"
	successfulApplication.Audit = integrationAuditMetadata(successfulApplication.CorrelationID)
	application, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		successfulApplication,
	)
	if err != nil || replayed {
		t.Fatalf("successful application=%+v replayed=%v err=%v", application, replayed, err)
	}

	applicationReversalCorrelationID := "correlation:audit:rollback-application-reversal"
	failedApplicationReversal := pymesaccounting.ApplicationReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "audit-rollback-application-reversal",
		IdempotencyHash: strings.Repeat("4", 64),
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("5", 64),
		ApplicationID:   application.ID,
		ReversedAt:      now.Add(time.Minute),
		Reason:          "injected audit rollback",
		CorrelationID:   applicationReversalCorrelationID,
		Audit:           integrationAuditMetadata(applicationReversalCorrelationID),
	}
	installAuditFailureTrigger(t, fixture, failedApplicationReversal.CommandID)
	if _, _, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		failedApplicationReversal,
	); err == nil || !strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("application reversal error=%v want injected audit failure", err)
	}
	applications := integrationTable(
		fixture.tenant.SchemaName,
		"pymes_open_item_applications",
	)
	var reversalCommandID, reversedAt, reversalReasonHash *string
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT reversal_command_id::text, reversed_at::text,
		       reversal_reason_hash::text
		FROM %s WHERE id=$1`, applications), application.ID).
		Scan(&reversalCommandID, &reversedAt, &reversalReasonHash); err != nil {
		t.Fatal(err)
	}
	if reversalCommandID != nil || reversedAt != nil || reversalReasonHash != nil {
		t.Fatalf(
			"application reversal rollback command=%v at=%v reason_hash=%v",
			reversalCommandID,
			reversedAt,
			reversalReasonHash,
		)
	}
	assertOpenItemAmounts(
		t,
		fixture,
		saleResult.OpenItemIDs[0],
		paymentResult.OpenItemIDs[0],
		"71.00",
		"0.00",
	)
	assertAtomicBoundaryRollback(
		t,
		fixture,
		"mutation:open_item_application_reversal",
		failedApplicationReversal.IdempotencyKey,
		"open_item_application_reversal.completed",
		failedApplicationReversal.CommandID,
		"",
		"",
		"",
	)

	original := fixture.command("sales_invoice", "audit-rollback-reversal-original", now)
	original.Lines[0].OpenItem = false
	original.Lines[0].PartyRef = ""
	originalResult, err := bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	reversalCorrelationID := "correlation:audit:rollback-journal-reversal"
	failedReversal := pymesaccounting.ReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:         "audit-rollback-journal-reversal",
		IdempotencyHash:        strings.Repeat("6", 64),
		SourceVersion:          1,
		SnapshotDigest:         strings.Repeat("7", 64),
		OriginalJournalEntryID: originalResult.JournalEntryID,
		EffectiveAt:            now.Add(2 * time.Minute),
		Reason:                 "injected audit rollback",
		CorrelationID:          reversalCorrelationID,
		Audit:                  integrationAuditMetadata(reversalCorrelationID),
	}
	installAuditFailureTrigger(t, fixture, failedReversal.CommandID)
	if _, err := bridge.Reverse(fixture.ctx, failedReversal); err == nil ||
		!strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("journal reversal error=%v want injected audit failure", err)
	}
	reversalClaims := integrationTable(fixture.tenant.SchemaName, "pymes_reversal_claims")
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	var reversalEntryCount, reversalClaimCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE original_journal_entry_id=$1),
			(SELECT count(*) FROM %s WHERE command_id=$2)`,
		entries,
		reversalClaims,
	), originalResult.JournalEntryID, failedReversal.CommandID).
		Scan(&reversalEntryCount, &reversalClaimCount); err != nil {
		t.Fatal(err)
	}
	if reversalEntryCount != 0 || reversalClaimCount != 0 {
		t.Fatalf(
			"reversal rollback entries=%d claims=%d",
			reversalEntryCount,
			reversalClaimCount,
		)
	}
	assertAtomicBoundaryRollback(
		t,
		fixture,
		"mutation:reversal",
		failedReversal.IdempotencyKey,
		"reversal.completed",
		failedReversal.CommandID,
		"",
		"",
		"",
	)

	periodCreateCorrelationID := "correlation:audit:rollback-period-create"
	failedPeriodMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "audit-rollback-period-create",
		PayloadHash:    strings.Repeat("8", 64),
		Audit:          integrationAuditMetadata(periodCreateCorrelationID),
	}
	periodStart := time.Date(now.Year()+30, time.January, 1, 0, 0, 0, 0, time.UTC)
	periodEnd := time.Date(now.Year()+30, time.December, 31, 0, 0, 0, 0, time.UTC)
	installAuditFailureTrigger(t, fixture, failedPeriodMetadata.CommandID)
	if _, _, err := bridge.CreatePeriodIdempotent(
		fixture.ctx,
		failedPeriodMetadata,
		periodStart,
		periodEnd,
	); err == nil || !strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("period creation error=%v want injected audit failure", err)
	}
	periods := integrationTable(fixture.tenant.SchemaName, "pymes_periods")
	assertAtomicBoundaryRollback(
		t,
		fixture,
		"create_period",
		failedPeriodMetadata.IdempotencyKey,
		"period.create.completed",
		failedPeriodMetadata.CommandID,
		periods,
		"starts_on",
		periodStart.Format("2006-01-02"),
	)

	successfulPeriodMetadata := failedPeriodMetadata
	successfulPeriodMetadata.CommandID = uuid.NewString()
	successfulPeriodMetadata.IdempotencyKey = "audit-success-period-create"
	successfulPeriodMetadata.PayloadHash = strings.Repeat("9", 64)
	successfulPeriodMetadata.Audit = integrationAuditMetadata(
		"correlation:audit:success-period-create",
	)
	period, replayed, err := bridge.CreatePeriodIdempotent(
		fixture.ctx,
		successfulPeriodMetadata,
		periodStart,
		periodEnd,
	)
	if err != nil || replayed {
		t.Fatalf("successful period=%+v replayed=%v err=%v", period, replayed, err)
	}

	periodTransitionCorrelationID := "correlation:audit:rollback-period-transition"
	failedTransitionMetadata := pymesaccounting.BoundaryCommandMetadata{
		OrganizationID: fixture.orgID,
		CommandID:      uuid.NewString(),
		IdempotencyKey: "audit-rollback-period-transition",
		PayloadHash:    strings.Repeat("a", 64),
		Audit:          integrationAuditMetadata(periodTransitionCorrelationID),
	}
	installAuditFailureTrigger(t, fixture, failedTransitionMetadata.CommandID)
	if _, _, err := bridge.TransitionPeriodIdempotent(
		fixture.ctx,
		failedTransitionMetadata,
		period.ID,
		"soft_closed",
	); err == nil || !strings.Contains(err.Error(), "injected accounting audit failure") {
		t.Fatalf("period transition error=%v want injected audit failure", err)
	}
	var periodStatus string
	if err := fixture.pool.QueryRow(
		fixture.ctx,
		fmt.Sprintf("SELECT status FROM %s WHERE id=$1", periods),
		period.ID,
	).Scan(&periodStatus); err != nil {
		t.Fatal(err)
	}
	if periodStatus != "open" {
		t.Fatalf("period status=%s want open after rollback", periodStatus)
	}
	assertAtomicBoundaryRollback(
		t,
		fixture,
		"transition_period:"+period.ID,
		failedTransitionMetadata.IdempotencyKey,
		"period.transition.completed",
		failedTransitionMetadata.CommandID,
		"",
		"",
		"",
	)
}

func installAuditFailureTrigger(
	t *testing.T,
	fixture atomicPostingFixture,
	commandID string,
) {
	t.Helper()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	functionName := pgx.Identifier{"public", "test_fail_accounting_audit_" + suffix}.Sanitize()
	triggerName := pgx.Identifier{"test_fail_accounting_audit_" + suffix}.Sanitize()
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		CREATE FUNCTION %s() RETURNS trigger
		LANGUAGE plpgsql
		AS $trigger$
		BEGIN
			IF NEW.command_id = '%s' THEN
				RAISE EXCEPTION 'injected accounting audit failure';
			END IF;
			RETURN NEW;
		END
		$trigger$;
		CREATE TRIGGER %s
		BEFORE INSERT ON public.pymes_accounting_audit_events
		FOR EACH ROW EXECUTE FUNCTION %s()`,
		functionName,
		commandID,
		triggerName,
		functionName,
	)); err != nil {
		t.Fatalf("install audit failure trigger: %v", err)
	}
	t.Cleanup(func() {
		_, _ = fixture.pool.Exec(
			fixture.ctx,
			fmt.Sprintf(
				"DROP TRIGGER IF EXISTS %s ON public.pymes_accounting_audit_events",
				triggerName,
			),
		)
		_, _ = fixture.pool.Exec(
			fixture.ctx,
			fmt.Sprintf("DROP FUNCTION IF EXISTS %s()", functionName),
		)
	})
}

func assertOpenItemAmounts(
	t *testing.T,
	fixture atomicPostingFixture,
	debitOpenItemID string,
	creditOpenItemID string,
	wantDebit string,
	wantCredit string,
) {
	t.Helper()
	openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
	var debit, credit string
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT remaining_amount::text FROM %s WHERE id=$1),
			(SELECT remaining_amount::text FROM %s WHERE id=$2)`,
		openItems,
		openItems,
	), debitOpenItemID, creditOpenItemID).Scan(&debit, &credit); err != nil {
		t.Fatal(err)
	}
	assertDecimalEqual(t, debit, wantDebit)
	assertDecimalEqual(t, credit, wantCredit)
}

func assertAtomicBoundaryRollback(
	t *testing.T,
	fixture atomicPostingFixture,
	operation string,
	idempotencyKey string,
	auditAction string,
	commandID string,
	mutationTable string,
	mutationColumn string,
	mutationValue string,
) {
	t.Helper()
	var receiptCount, auditCount int
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT
			(SELECT count(*) FROM public.pymes_accounting_commands
				WHERE organization_id=$1 AND operation=$2
					AND idempotency_key=$3),
			(SELECT count(*) FROM public.pymes_accounting_audit_events
				WHERE organization_id=$1 AND action=$4 AND command_id=$5)`,
		fixture.orgID,
		operation,
		idempotencyKey,
		auditAction,
		commandID,
	).Scan(&receiptCount, &auditCount); err != nil {
		t.Fatal(err)
	}
	if receiptCount != 0 || auditCount != 0 {
		t.Fatalf(
			"rollback operation=%s receipts=%d audits=%d",
			operation,
			receiptCount,
			auditCount,
		)
	}
	if mutationTable == "" {
		return
	}
	var mutationCount int
	if err := fixture.pool.QueryRow(
		fixture.ctx,
		fmt.Sprintf(
			"SELECT count(*) FROM %s WHERE %s=$1",
			mutationTable,
			mutationColumn,
		),
		mutationValue,
	).Scan(&mutationCount); err != nil {
		t.Fatal(err)
	}
	if mutationCount != 0 {
		t.Fatalf(
			"rollback operation=%s mutation_rows=%d",
			operation,
			mutationCount,
		)
	}
}

func assertCompletedAudit(
	t *testing.T,
	fixture atomicPostingFixture,
	action string,
	commandID string,
	resourceType string,
	resourceID string,
	metadata pymesaccounting.AuditMetadata,
	outcome string,
) {
	t.Helper()
	var actualResourceType, actualResourceID string
	var actorRef, workloadRef, requestID, correlationID, tokenID, actualOutcome string
	err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT resource_type, resource_id, actor_ref, workload_ref,
		       request_id, correlation_id, token_id, outcome
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1 AND action=$2 AND command_id=$3`,
		fixture.orgID,
		action,
		commandID,
	).Scan(
		&actualResourceType,
		&actualResourceID,
		&actorRef,
		&workloadRef,
		&requestID,
		&correlationID,
		&tokenID,
		&actualOutcome,
	)
	if err != nil {
		t.Fatalf("load audit %s/%s: %v", action, commandID, err)
	}
	if actualResourceType != resourceType ||
		actualResourceID != resourceID ||
		actorRef != metadata.ActorRef ||
		workloadRef != metadata.WorkloadRef ||
		requestID != metadata.RequestID ||
		correlationID != metadata.CorrelationID ||
		tokenID != metadata.TokenID ||
		actualOutcome != outcome {
		t.Fatalf(
			"audit=%s/%s/%s/%s/%s/%s/%s/%s want=%s/%s/%s/%s/%s/%s/%s/%s",
			actualResourceType,
			actualResourceID,
			actorRef,
			workloadRef,
			requestID,
			correlationID,
			tokenID,
			actualOutcome,
			resourceType,
			resourceID,
			metadata.ActorRef,
			metadata.WorkloadRef,
			metadata.RequestID,
			metadata.CorrelationID,
			metadata.TokenID,
			outcome,
		)
	}
}

func assertNoHTTPResponseReceipt(
	t *testing.T,
	fixture atomicPostingFixture,
	operation string,
	idempotencyKey string,
) {
	t.Helper()
	var count int
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT count(*)
		FROM public.pymes_accounting_commands
		WHERE organization_id=$1 AND operation=$2 AND idempotency_key=$3`,
		fixture.orgID,
		operation,
		idempotencyKey,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf(
			"unexpected HTTP response receipt operation=%s key=%s count=%d",
			operation,
			idempotencyKey,
			count,
		)
	}
}
