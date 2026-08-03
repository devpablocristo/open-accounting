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

func TestAtomicReversalIsImmutableConcurrentIdempotentAndFXExact(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	original := usdPostingCommand(
		fixture,
		"sales_invoice",
		"sale-reversal-fx",
		strings.Repeat("a", 64),
	)
	original.IdempotencyHash = strings.Repeat("1", 64)
	posted, err := fixture.bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_reversal_claims")
	var originalStatus string
	var originalVoidedAt, originalVoidedBy, originalVoidReason *string
	var originalLineFingerprint string
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT status, voided_at::text, voided_by::text, NULLIF(void_reason,'')
		FROM %s WHERE id=$1`, entries), posted.JournalEntryID).
		Scan(&originalStatus, &originalVoidedAt, &originalVoidedBy, &originalVoidReason); err != nil {
		t.Fatal(err)
	}
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT md5(string_agg(
			account_id::text || ':' || debit_amount::text || ':' || credit_amount::text ||
			':' || currency || ':' || exchange_rate::text || ':' ||
			base_debit::text || ':' || base_credit::text,
			'|' ORDER BY id
		))
		FROM %s WHERE journal_entry_id=$1`, lines), posted.JournalEntryID).
		Scan(&originalLineFingerprint); err != nil {
		t.Fatal(err)
	}

	var runtimeCanUpdate bool
	if err := fixture.pool.QueryRow(
		fixture.ctx,
		`SELECT has_table_privilege($1,$2,'UPDATE')`,
		fixture.runtimeRole,
		fixture.tenant.SchemaName+".journal_entries",
	).Scan(&runtimeCanUpdate); err != nil {
		t.Fatal(err)
	}
	if runtimeCanUpdate {
		t.Fatal("restricted runtime role unexpectedly has UPDATE on immutable journal entries")
	}
	runtimeConfig, err := pgxpool.ParseConfig(fixture.pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	if runtimeConfig.ConnConfig.RuntimeParams == nil {
		runtimeConfig.ConnConfig.RuntimeParams = make(map[string]string)
	}
	runtimeConfig.ConnConfig.RuntimeParams["role"] = fixture.runtimeRole
	runtimePool, err := pgxpool.NewWithConfig(fixture.ctx, runtimeConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtimePool.Close)
	if err := runtimePool.Ping(fixture.ctx); err != nil {
		t.Fatalf("connect with restricted runtime role: %v", err)
	}
	runtimeStore := pymesaccountingdb.NewBoundaryStore(runtimePool)
	runtimeRegistry := pymesaccountingdb.NewTenantRegistry(runtimePool)
	runtimeBridge := pymesaccounting.NewBridge(runtimeRegistry, runtimeStore, runtimeStore)

	command := pymesaccounting.ReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey:  "reversal-concurrent-command",
		IdempotencyHash: strings.Repeat("2", 64),
		SourceVersion:   1, SnapshotDigest: strings.Repeat("b", 64),
		OriginalJournalEntryID: posted.JournalEntryID,
		EffectiveAt:            time.Now().UTC(), Reason: "test-only reversal",
		CorrelationID: "correlation-reversal-concurrent",
		Audit:         integrationAuditMetadata("correlation-reversal-concurrent"),
	}
	const workers = 12
	results := make(chan pymesaccounting.PostingResult, workers)
	errs := make(chan error, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			result, err := runtimeBridge.Reverse(fixture.ctx, command)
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
		t.Fatalf("concurrent reversal: %v", err)
	}
	var reversalID string
	reversed, duplicates := 0, 0
	for result := range results {
		if reversalID == "" {
			reversalID = result.JournalEntryID
		}
		if result.JournalEntryID != reversalID {
			t.Fatalf("non-canonical reversal=%+v expected=%s", result, reversalID)
		}
		switch result.Status {
		case "reversed":
			reversed++
		case "duplicate":
			duplicates++
		default:
			t.Fatalf("unexpected reversal result=%+v", result)
		}
	}
	if reversed != 1 || duplicates != workers-1 {
		t.Fatalf("reversed=%d duplicates=%d", reversed, duplicates)
	}

	var status string
	var voidedAt, voidedBy, voidReason *string
	var lineFingerprint string
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT status, voided_at::text, voided_by::text, NULLIF(void_reason,'')
		FROM %s WHERE id=$1`, entries), posted.JournalEntryID).
		Scan(&status, &voidedAt, &voidedBy, &voidReason); err != nil {
		t.Fatal(err)
	}
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT md5(string_agg(
			account_id::text || ':' || debit_amount::text || ':' || credit_amount::text ||
			':' || currency || ':' || exchange_rate::text || ':' ||
			base_debit::text || ':' || base_credit::text,
			'|' ORDER BY id
		))
		FROM %s WHERE journal_entry_id=$1`, lines), posted.JournalEntryID).
		Scan(&lineFingerprint); err != nil {
		t.Fatal(err)
	}
	if originalStatus != "POSTED" || status != originalStatus ||
		originalVoidedAt != nil || originalVoidedBy != nil || originalVoidReason != nil ||
		voidedAt != nil || voidedBy != nil || voidReason != nil ||
		lineFingerprint != originalLineFingerprint {
		t.Fatalf(
			"original mutated status=%s voided_at=%v voided_by=%v reason=%v fingerprint=%s want=%s",
			status, voidedAt, voidedBy, voidReason, lineFingerprint, originalLineFingerprint,
		)
	}

	var reversalStatus, originalLink string
	var reversalCount, claimCount, exactSwappedLines int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT status FROM %s WHERE id=$1),
			(SELECT original_journal_entry_id::text FROM %s WHERE id=$1),
			(SELECT count(*) FROM %s WHERE source_type='PYMES_V3_REVERSAL' AND source_id=$2),
			(SELECT count(*) FROM %s WHERE reversal_journal_entry_id=$1),
			(SELECT count(*)
			 FROM %s AS reversal
			 JOIN %s AS original
			   ON original.journal_entry_id=$2
			  AND original.account_id=reversal.account_id
			  AND original.debit_amount=reversal.credit_amount
			  AND original.credit_amount=reversal.debit_amount
			  AND original.currency=reversal.currency
			  AND original.exchange_rate=reversal.exchange_rate
			  AND original.base_debit=reversal.base_credit
			  AND original.base_credit=reversal.base_debit
			 WHERE reversal.journal_entry_id=$1)`,
		entries, entries, entries, claims, lines, lines),
		reversalID, posted.JournalEntryID).
		Scan(&reversalStatus, &originalLink, &reversalCount, &claimCount, &exactSwappedLines); err != nil {
		t.Fatal(err)
	}
	if reversalStatus != "POSTED" || originalLink != posted.JournalEntryID ||
		reversalCount != 1 || claimCount != 1 || exactSwappedLines != len(original.Lines) {
		t.Fatalf(
			"reversal status=%s link=%s entries=%d claims=%d exact_lines=%d",
			reversalStatus, originalLink, reversalCount, claimCount, exactSwappedLines,
		)
	}

	changed := command
	changed.Reason = "changed request"
	changed.IdempotencyHash = strings.Repeat("3", 64)
	if _, err := runtimeBridge.Reverse(fixture.ctx, changed); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed reversal payload accepted: %v", err)
	}
	secondCommand := command
	secondCommand.CommandID = uuid.NewString()
	secondCommand.IdempotencyKey = "second-reversal-command"
	secondCommand.IdempotencyHash = strings.Repeat("4", 64)
	if _, err := runtimeBridge.Reverse(fixture.ctx, secondCommand); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("second compensating entry accepted: %v", err)
	}
}

func TestAtomicReversalIdempotencyKeyCannotClaimTwoOriginals(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	runtimeBridge := restrictedRuntimeBridge(t, fixture)
	effectiveAt := time.Now().UTC()
	firstOriginal := fixture.command(
		"sales_invoice",
		"reversal-key-first-original",
		effectiveAt,
	)
	firstOriginal.IdempotencyHash = strings.Repeat("5", 64)
	firstPosted, err := fixture.bridge.Post(fixture.ctx, firstOriginal)
	if err != nil {
		t.Fatal(err)
	}
	secondOriginal := fixture.command(
		"sales_invoice",
		"reversal-key-second-original",
		effectiveAt,
	)
	secondOriginal.IdempotencyHash = strings.Repeat("6", 64)
	secondPosted, err := fixture.bridge.Post(fixture.ctx, secondOriginal)
	if err != nil {
		t.Fatal(err)
	}

	sharedKey := "reversal-shared-two-originals"
	commands := []pymesaccounting.ReversalCommand{
		{
			CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
			IdempotencyKey: sharedKey, IdempotencyHash: strings.Repeat("7", 64),
			SourceVersion: 1, SnapshotDigest: strings.Repeat("8", 64),
			OriginalJournalEntryID: firstPosted.JournalEntryID,
			EffectiveAt:            effectiveAt,
			Reason:                 "first competing reversal",
			CorrelationID:          "correlation-first-competing-reversal",
			Audit:                  integrationAuditMetadata("correlation-first-competing-reversal"),
		},
		{
			CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
			IdempotencyKey: sharedKey, IdempotencyHash: strings.Repeat("9", 64),
			SourceVersion: 1, SnapshotDigest: strings.Repeat("a", 64),
			OriginalJournalEntryID: secondPosted.JournalEntryID,
			EffectiveAt:            effectiveAt,
			Reason:                 "second competing reversal",
			CorrelationID:          "correlation-second-competing-reversal",
			Audit:                  integrationAuditMetadata("correlation-second-competing-reversal"),
		},
	}

	start := make(chan struct{})
	errs := make(chan error, len(commands))
	var wait sync.WaitGroup
	wait.Add(len(commands))
	for _, command := range commands {
		command := command
		go func() {
			defer wait.Done()
			<-start
			_, err := runtimeBridge.Reverse(fixture.ctx, command)
			errs <- err
		}()
	}
	close(start)
	wait.Wait()
	close(errs)

	succeeded, conflicted := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused):
			conflicted++
		default:
			t.Fatalf("competing reversal error=%v", err)
		}
	}
	if succeeded != 1 || conflicted != 1 {
		t.Fatalf("succeeded=%d conflicted=%d", succeeded, conflicted)
	}

	claims := integrationTable(fixture.tenant.SchemaName, "pymes_reversal_claims")
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	var receiptCount, claimCount, reversalCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*)
			 FROM public.pymes_accounting_commands
			 WHERE organization_id=$1
			   AND operation='mutation:reversal'
			   AND idempotency_key=$2),
			(SELECT count(*)
			 FROM %s
			 WHERE original_journal_entry_id IN ($3,$4)),
			(SELECT count(*)
			 FROM %s
			 WHERE source_type='PYMES_V3_REVERSAL'
			   AND source_id IN ($3,$4))`,
		claims,
		entries,
	), fixture.orgID, sharedKey, firstPosted.JournalEntryID, secondPosted.JournalEntryID).
		Scan(&receiptCount, &claimCount, &reversalCount); err != nil {
		t.Fatal(err)
	}
	if receiptCount != 1 || claimCount != 1 || reversalCount != 1 {
		t.Fatalf(
			"receipts=%d claims=%d reversal_entries=%d",
			receiptCount,
			claimCount,
			reversalCount,
		)
	}
}
