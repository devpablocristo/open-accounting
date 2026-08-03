//go:build integration

package pymesaccounting_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shopspring/decimal"
)

func usdPostingCommand(
	fixture atomicPostingFixture,
	sourceType, sourceID, digest string,
) pymesaccounting.PostingCommand {
	correlationID := "correlation:fx:" + sourceID
	return pymesaccounting.PostingCommand{
		CommandID: uuid.NewString(), OrganizationID: fixture.orgID,
		IdempotencyKey: "fx:" + sourceID, IdempotencyHash: strings.Repeat("f", 64),
		CorrelationID: correlationID,
		Audit:         integrationAuditMetadata(correlationID),
		SourceType:    sourceType, SourceID: sourceID, SourceVersion: 1,
		SnapshotDigest: digest, EffectiveAt: time.Now().UTC(),
		Description: "USD posting " + sourceID, ExchangeRate: "1250.123457",
		Lines: []pymesaccounting.MoneyLine{
			{
				AccountCode: "1200", Debit: "121.01", Credit: "0", Currency: "USD",
				FunctionalAmount: "151277.44", OpenItem: true, PartyRef: "party-fx",
			},
			{
				AccountCode: "4100", Debit: "0", Credit: "100.01", Currency: "USD",
				FunctionalAmount: "125024.85",
			},
			{
				AccountCode: "2200", Debit: "0", Credit: "21.00", Currency: "USD",
				FunctionalAmount: "26252.59",
			},
		},
	}
}

func TestFXPostingPersistsExactAmountsLinksAndReplay(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	original := usdPostingCommand(
		fixture,
		"sales_invoice",
		"sale-fx-original",
		strings.Repeat("a", 64),
	)
	originalResult, err := fixture.bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := fixture.bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	if replay.Status != "duplicate" || replay.JournalEntryID != originalResult.JournalEntryID {
		t.Fatalf("replay=%+v original=%+v", replay, originalResult)
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	accounts := integrationTable(fixture.tenant.SchemaName, "accounts")
	rows, err := fixture.pool.Query(fixture.ctx, fmt.Sprintf(`
		SELECT account.code, line.debit_amount::text, line.credit_amount::text,
		       line.currency, line.exchange_rate::text,
		       line.base_debit::text, line.base_credit::text
		FROM %s AS line
		JOIN %s AS account ON account.id=line.account_id
		WHERE line.journal_entry_id=$1`, lines, accounts), originalResult.JournalEntryID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type persistedLine struct {
		debit, credit, currency, rate, baseDebit, baseCredit string
	}
	persisted := map[string]persistedLine{}
	for rows.Next() {
		var code string
		var line persistedLine
		if err := rows.Scan(
			&code, &line.debit, &line.credit, &line.currency,
			&line.rate, &line.baseDebit, &line.baseCredit,
		); err != nil {
			t.Fatal(err)
		}
		persisted[code] = line
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	assertDecimalEqual(t, persisted["1200"].debit, "121.01")
	assertDecimalEqual(t, persisted["1200"].rate, "1250.123457")
	assertDecimalEqual(t, persisted["1200"].baseDebit, "151277.44")
	assertDecimalEqual(t, persisted["4100"].baseCredit, "125024.85")
	assertDecimalEqual(t, persisted["2200"].baseCredit, "26252.59")
	if persisted["1200"].currency != "USD" {
		t.Fatalf("persisted=%+v", persisted)
	}

	var entriesForSource int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT count(*) FROM %s WHERE id=$1`, entries), originalResult.JournalEntryID).
		Scan(&entriesForSource); err != nil {
		t.Fatal(err)
	}
	if entriesForSource != 1 {
		t.Fatalf("entries=%d", entriesForSource)
	}

	euro := fixture.command("sales_invoice", "sale-fx-eur", time.Now())
	euro.SnapshotDigest = strings.Repeat("e", 64)
	euro.IdempotencyKey = "fx:sale-fx-eur"
	euro.ExchangeRate = "1300.125"
	euro.Lines = []pymesaccounting.MoneyLine{
		{
			AccountCode: "1200", Debit: "10.00", Credit: "0", Currency: "EUR",
			FunctionalAmount: "13001.25",
		},
		{
			AccountCode: "4100", Debit: "0", Credit: "10.00", Currency: "EUR",
			FunctionalAmount: "13001.25",
		},
	}
	euroResult, err := fixture.bridge.Post(fixture.ctx, euro)
	if err != nil {
		t.Fatal(err)
	}
	var euroCurrency, euroRate, euroBaseDebit, euroBaseCredit string
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT min(currency), min(exchange_rate)::text,
		       sum(base_debit)::text, sum(base_credit)::text
		FROM %s WHERE journal_entry_id=$1`, lines), euroResult.JournalEntryID).
		Scan(&euroCurrency, &euroRate, &euroBaseDebit, &euroBaseCredit); err != nil {
		t.Fatal(err)
	}
	if euroCurrency != "EUR" {
		t.Fatalf("currency=%q", euroCurrency)
	}
	assertDecimalEqual(t, euroRate, "1300.125")
	assertDecimalEqual(t, euroBaseDebit, "13001.25")
	assertDecimalEqual(t, euroBaseCredit, "13001.25")

	note := usdPostingCommand(
		fixture,
		"sales_credit_note",
		"sale-fx-credit-note",
		strings.Repeat("c", 64),
	)
	note.RelatedSource = &pymesaccounting.SourceReference{
		Type: original.SourceType, ID: original.SourceID, Version: original.SourceVersion,
		Digest: original.SnapshotDigest,
	}
	note.OriginalJournalEntryID = originalResult.JournalEntryID
	note.Lines[0].Debit, note.Lines[0].Credit = "0", "121.01"
	note.Lines[1].Debit, note.Lines[1].Credit = "100.01", "0"
	note.Lines[2].Debit, note.Lines[2].Credit = "21.00", "0"
	noteResult, err := fixture.bridge.Post(fixture.ctx, note)
	if err != nil {
		t.Fatal(err)
	}
	noteReplay, err := fixture.bridge.Post(fixture.ctx, note)
	if err != nil {
		t.Fatal(err)
	}
	if noteReplay.Status != "duplicate" || noteReplay.JournalEntryID != noteResult.JournalEntryID {
		t.Fatalf("note replay=%+v original=%+v", noteReplay, noteResult)
	}

	var relatedType, relatedID, relatedDigest, originalJournal string
	var relatedVersion int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT related_source_type, related_source_id, related_source_version,
		       related_source_digest, original_journal_entry_id::text
		FROM %s WHERE id=$1`, entries), noteResult.JournalEntryID).
		Scan(&relatedType, &relatedID, &relatedVersion, &relatedDigest, &originalJournal); err != nil {
		t.Fatal(err)
	}
	if relatedType != original.SourceType || relatedID != original.SourceID ||
		relatedVersion != original.SourceVersion || relatedDigest != original.SnapshotDigest ||
		originalJournal != originalResult.JournalEntryID {
		t.Fatalf(
			"related=%s/%s/%d digest=%q original=%q",
			relatedType, relatedID, relatedVersion, relatedDigest, originalJournal,
		)
	}
}

func TestFXPostingRollsBackAmountsLinksClaimsAndReceipt(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	original := usdPostingCommand(
		fixture,
		"sales_invoice",
		"sale-fx-rollback-original",
		strings.Repeat("d", 64),
	)
	originalResult, err := fixture.bridge.Post(fixture.ctx, original)
	if err != nil {
		t.Fatal(err)
	}

	openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
	constraint := pgx.Identifier{"test_force_fx_open_item_failure"}.Sanitize()
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		ALTER TABLE %s
		ADD CONSTRAINT %s CHECK (party_ref IS DISTINCT FROM 'force-fx-rollback')`,
		openItems, constraint)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = fixture.pool.Exec(context.Background(), fmt.Sprintf(`
			ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s`, openItems, constraint))
	})

	note := usdPostingCommand(
		fixture,
		"sales_debit_note",
		"sale-fx-force-rollback",
		strings.Repeat("f", 64),
	)
	note.RelatedSource = &pymesaccounting.SourceReference{
		Type: original.SourceType, ID: original.SourceID, Version: original.SourceVersion,
		Digest: original.SnapshotDigest,
	}
	note.OriginalJournalEntryID = originalResult.JournalEntryID
	note.Lines[0].PartyRef = "force-fx-rollback"
	if _, err := fixture.bridge.Post(fixture.ctx, note); err == nil {
		t.Fatal("FX posting unexpectedly succeeded")
	}

	sourceID := pymesaccounting.PostingSourceUUID(note.SourceType, note.SourceID, note.SourceVersion)
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_posting_claims")
	receipts := integrationTable(fixture.tenant.SchemaName, "pymes_posting_idempotency")
	var entryCount, lineCount, openItemCount, claimCount, receiptCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s WHERE source_type=$1 AND source_id=$2),
			(SELECT count(*) FROM %s AS line JOIN %s AS entry ON entry.id=line.journal_entry_id
			 WHERE entry.source_type=$1 AND entry.source_id=$2),
			(SELECT count(*) FROM %s WHERE source_document_id=$3),
			(SELECT count(*) FROM %s WHERE journal_source_type=$1 AND journal_source_id=$2),
			(SELECT count(*) FROM %s WHERE idempotency_key=$4)`,
		entries, lines, entries, openItems, claims, receipts),
		pymesaccounting.PostingJournalSourceType, sourceID, note.SourceID, note.IdempotencyKey).
		Scan(&entryCount, &lineCount, &openItemCount, &claimCount, &receiptCount); err != nil {
		t.Fatal(err)
	}
	if entryCount != 0 || lineCount != 0 || openItemCount != 0 ||
		claimCount != 0 || receiptCount != 0 {
		t.Fatalf(
			"rollback leaked entry=%d lines=%d open_items=%d claims=%d receipts=%d",
			entryCount, lineCount, openItemCount, claimCount, receiptCount,
		)
	}

	mismatched := note
	mismatched.CommandID = uuid.NewString()
	mismatched.IdempotencyKey = "fx:mismatched-link"
	mismatched.SourceID = "sale-fx-mismatched-link"
	mismatched.Lines[0].PartyRef = "party-fx"
	mismatched.RelatedSource = &pymesaccounting.SourceReference{
		Type: original.SourceType, ID: "another-sale", Version: original.SourceVersion,
		Digest: original.SnapshotDigest,
	}
	if _, err := fixture.bridge.Post(fixture.ctx, mismatched); err == nil ||
		errors.Is(err, pymesaccounting.ErrUnbalancedPosting) {
		t.Fatalf("mismatched original link err=%v", err)
	}
}

func assertDecimalEqual(t *testing.T, actual, expected string) {
	t.Helper()
	actualDecimal, err := decimal.NewFromString(actual)
	if err != nil {
		t.Fatalf("parse actual %q: %v", actual, err)
	}
	if !actualDecimal.Equal(decimal.RequireFromString(expected)) {
		t.Fatalf("actual=%s expected=%s", actual, expected)
	}
}
