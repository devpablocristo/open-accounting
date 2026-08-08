//go:build integration

package pymesaccounting_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
)

func TestFinalInvariantNumeric28ScaleAndPrecisionAreRejectedBeforePersistence(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	at := time.Date(time.Now().UTC().Year(), time.June, 17, 12, 0, 0, 0, time.UTC)

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	applications := integrationTable(
		fixture.tenant.SchemaName,
		"pymes_open_item_applications",
	)
	var entriesBefore, applicationsBefore int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s),
			(SELECT count(*) FROM %s)`, entries, applications)).
		Scan(&entriesBefore, &applicationsBefore); err != nil {
		t.Fatal(err)
	}

	invalidAmounts := []struct {
		name   string
		amount string
	}{
		{name: "scale", amount: "1.000000000"},
		{name: "precision", amount: "100000000000000000000"},
	}
	for _, testCase := range invalidAmounts {
		testCase := testCase
		t.Run("posting_"+testCase.name, func(t *testing.T) {
			command := fixture.command(
				"final_numeric",
				"invalid-posting-"+testCase.name,
				at,
			)
			command.IdempotencyHash = strings.Repeat("9", 64)
			command.Lines = []pymesaccounting.MoneyLine{
				{
					AccountCode: "1200",
					Debit:       testCase.amount,
					Credit:      "0",
					Currency:    "ARS",
				},
				{
					AccountCode: "4100",
					Debit:       "0",
					Credit:      testCase.amount,
					Currency:    "ARS",
				},
			}
			if _, err := bridge.Post(fixture.ctx, command); err == nil ||
				!strings.Contains(err.Error(), "VALIDATION_ERROR") {
				t.Fatalf("posting amount %q error=%v", testCase.amount, err)
			}
		})
	}

	debit := finalPostOpenItem(
		t,
		fixture,
		"invalid-application-debit",
		"1200",
		"debit",
		"party-numeric",
		"10.00",
		at,
	)
	credit := finalPostOpenItem(
		t,
		fixture,
		"invalid-application-credit",
		"1200",
		"credit",
		"party-numeric",
		"10.00",
		at,
	)
	for _, testCase := range invalidAmounts {
		testCase := testCase
		t.Run("application_"+testCase.name, func(t *testing.T) {
			command := finalApplicationCommand(
				fixture,
				uuid.NewString(),
				"invalid-application-"+testCase.name,
				debit.OpenItemIDs[0],
				credit.OpenItemIDs[0],
				testCase.amount,
				at.Add(time.Hour),
			)
			if _, _, err := bridge.ApplyOpenItemsIdempotent(
				fixture.ctx,
				command,
			); err == nil || err.Error() != "VALIDATION_ERROR" {
				t.Fatalf("application amount %q error=%v", testCase.amount, err)
			}
		})
	}

	var entriesAfter, applicationsAfter int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s),
			(SELECT count(*) FROM %s)`, entries, applications)).
		Scan(&entriesAfter, &applicationsAfter); err != nil {
		t.Fatal(err)
	}
	if entriesAfter-entriesBefore != 2 || applicationsAfter != applicationsBefore {
		t.Fatalf(
			"invalid numerics persisted: entry delta=%d applications before=%d after=%d",
			entriesAfter-entriesBefore,
			applicationsBefore,
			applicationsAfter,
		)
	}
}

func TestFinalInvariantApplicationCommandReplayIsCanonicalAndSemantic(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	at := time.Date(time.Now().UTC().Year(), time.June, 18, 12, 0, 0, 0, time.UTC)
	debit := finalPostOpenItem(
		t,
		fixture,
		"canonical-application-debit",
		"1200",
		"debit",
		"party-canonical",
		"100.00",
		at,
	)
	firstCredit := finalPostOpenItem(
		t,
		fixture,
		"canonical-application-credit-first",
		"1200",
		"credit",
		"party-canonical",
		"30.00",
		at,
	)
	secondCredit := finalPostOpenItem(
		t,
		fixture,
		"canonical-application-credit-second",
		"1200",
		"credit",
		"party-canonical",
		"20.00",
		at,
	)

	commandID := uuid.NewString()
	firstCommand := finalApplicationCommand(
		fixture,
		commandID,
		"canonical-application-first-key",
		debit.OpenItemIDs[0],
		firstCredit.OpenItemIDs[0],
		"30.00",
		at.Add(time.Hour),
	)
	first, replayed, err := bridge.ApplyOpenItemsIdempotent(fixture.ctx, firstCommand)
	if err != nil {
		t.Fatal(err)
	}
	if replayed || first.DebitRemainingAmount.String() != "70" ||
		!first.CreditRemainingAmount.IsZero() {
		t.Fatalf("first application=%+v replayed=%v", first, replayed)
	}

	secondCommand := finalApplicationCommand(
		fixture,
		uuid.NewString(),
		"canonical-application-second-command",
		debit.OpenItemIDs[0],
		secondCredit.OpenItemIDs[0],
		"20.00",
		at.Add(2*time.Hour),
	)
	second, replayed, err := bridge.ApplyOpenItemsIdempotent(fixture.ctx, secondCommand)
	if err != nil {
		t.Fatal(err)
	}
	if replayed || second.DebitRemainingAmount.String() != "50" {
		t.Fatalf("second application=%+v replayed=%v", second, replayed)
	}

	replay := firstCommand
	replay.IdempotencyKey = "canonical-application-new-key"
	replay.IdempotencyHash = strings.Repeat("a", 64)
	canonical, replayed, err := bridge.ApplyOpenItemsIdempotent(fixture.ctx, replay)
	if err != nil {
		t.Fatalf("same command with new key: %v", err)
	}
	if !replayed || canonical.ID != first.ID ||
		!canonical.DebitRemainingAmount.Equal(first.DebitRemainingAmount) ||
		!canonical.CreditRemainingAmount.Equal(first.CreditRemainingAmount) {
		t.Fatalf(
			"canonical replay=%+v replayed=%v want=%+v",
			canonical,
			replayed,
			first,
		)
	}

	changedVersion := replay
	changedVersion.IdempotencyKey = "canonical-application-changed-version"
	changedVersion.IdempotencyHash = strings.Repeat("b", 64)
	changedVersion.SourceVersion++
	if _, _, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		changedVersion,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed source_version error=%v", err)
	}

	changedDigest := replay
	changedDigest.IdempotencyKey = "canonical-application-changed-digest"
	changedDigest.IdempotencyHash = strings.Repeat("c", 64)
	changedDigest.SnapshotDigest = strings.Repeat("d", 64)
	if _, _, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		changedDigest,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed snapshot_digest error=%v", err)
	}

	applicationTable := integrationTable(
		fixture.tenant.SchemaName,
		"pymes_open_item_applications",
	)
	claimTable := integrationTable(fixture.tenant.SchemaName, "pymes_application_claims")
	var applicationCount, claimCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s),
			(SELECT count(*) FROM %s)`, applicationTable, claimTable)).
		Scan(&applicationCount, &claimCount); err != nil {
		t.Fatal(err)
	}
	if applicationCount != 2 || claimCount != 2 {
		t.Fatalf("applications=%d claims=%d", applicationCount, claimCount)
	}
}

func TestFinalInvariantApplicationReversalReplayIsCanonicalAndSemantic(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	at := time.Date(time.Now().UTC().Year(), time.June, 20, 12, 0, 0, 0, time.UTC)
	debit := finalPostOpenItem(
		t,
		fixture,
		"canonical-reversal-debit",
		"1200",
		"debit",
		"party-canonical-reversal",
		"100.00",
		at,
	)
	firstCredit := finalPostOpenItem(
		t,
		fixture,
		"canonical-reversal-credit-first",
		"1200",
		"credit",
		"party-canonical-reversal",
		"30.00",
		at,
	)
	secondCredit := finalPostOpenItem(
		t,
		fixture,
		"canonical-reversal-credit-second",
		"1200",
		"credit",
		"party-canonical-reversal",
		"20.00",
		at,
	)

	applicationCommand := finalApplicationCommand(
		fixture,
		uuid.NewString(),
		"canonical-reversal-application",
		debit.OpenItemIDs[0],
		firstCredit.OpenItemIDs[0],
		"30.00",
		at.Add(time.Hour),
	)
	application, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		applicationCommand,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed {
		t.Fatal("first application was reported as replayed")
	}

	reversal := finalApplicationReversalCommand(
		fixture,
		application.ID,
		"canonical-semantic-reversal",
		at.Add(2*time.Hour),
	)
	canonical, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		reversal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed || canonical.ReversedAt == nil ||
		canonical.DebitRemainingAmount.String() != "100" ||
		canonical.CreditRemainingAmount.String() != "30" {
		t.Fatalf("canonical reversal=%+v replayed=%v", canonical, replayed)
	}

	secondApplication := finalApplicationCommand(
		fixture,
		uuid.NewString(),
		"canonical-reversal-later-application",
		debit.OpenItemIDs[0],
		secondCredit.OpenItemIDs[0],
		"20.00",
		at.Add(3*time.Hour),
	)
	later, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		secondApplication,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed || later.DebitRemainingAmount.String() != "80" {
		t.Fatalf("later application=%+v replayed=%v", later, replayed)
	}

	replay := reversal
	replay.IdempotencyKey = "canonical-semantic-reversal-new-key"
	replay.IdempotencyHash = strings.Repeat("1", 64)
	replayedResult, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		replay,
	)
	if err != nil {
		t.Fatalf("same reversal command with new key: %v", err)
	}
	if !replayed || replayedResult.ID != canonical.ID ||
		!replayedResult.DebitRemainingAmount.Equal(canonical.DebitRemainingAmount) ||
		!replayedResult.CreditRemainingAmount.Equal(canonical.CreditRemainingAmount) ||
		replayedResult.ReversedAt == nil ||
		!replayedResult.ReversedAt.Equal(*canonical.ReversedAt) {
		t.Fatalf(
			"canonical reversal replay=%+v replayed=%v want=%+v",
			replayedResult,
			replayed,
			canonical,
		)
	}

	changedVersion := replay
	changedVersion.IdempotencyKey = "canonical-semantic-reversal-changed-version"
	changedVersion.IdempotencyHash = strings.Repeat("2", 64)
	changedVersion.SourceVersion++
	if _, _, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		changedVersion,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed reversal source_version error=%v", err)
	}

	changedDigest := replay
	changedDigest.IdempotencyKey = "canonical-semantic-reversal-changed-digest"
	changedDigest.IdempotencyHash = strings.Repeat("3", 64)
	changedDigest.SnapshotDigest = strings.Repeat("a", 64)
	if _, _, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		changedDigest,
	); !errors.Is(err, pymesaccounting.ErrIdempotencyKeyReused) {
		t.Fatalf("changed reversal snapshot_digest error=%v", err)
	}

	claims := integrationTable(
		fixture.tenant.SchemaName,
		"pymes_application_reversal_claims",
	)
	var claimCount int
	if err := fixture.pool.QueryRow(
		fixture.ctx,
		fmt.Sprintf(`SELECT count(*) FROM %s WHERE command_id=$1`, claims),
		reversal.CommandID,
	).Scan(&claimCount); err != nil {
		t.Fatal(err)
	}
	if claimCount != 1 {
		t.Fatalf("application reversal claims=%d", claimCount)
	}
}

func TestFinalInvariantPostingCommandCannotChangeSourceOrDuplicateJournal(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	at := time.Date(time.Now().UTC().Year(), time.June, 19, 12, 0, 0, 0, time.UTC)
	first := fixture.command("sales_invoice", "posting-command-source-a", at)
	first.IdempotencyHash = strings.Repeat("e", 64)
	posted, err := bridge.Post(fixture.ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if posted.Status != "posted" || posted.JournalEntryID == "" {
		t.Fatalf("posting result=%+v", posted)
	}

	changedSource := first
	changedSource.SourceID = "posting-command-source-b"
	changedSource.IdempotencyKey = "posting-command-different-source"
	changedSource.IdempotencyHash = strings.Repeat("f", 64)
	changedSource.CorrelationID = "correlation:posting-command-different-source"
	changedSource.Audit = integrationAuditMetadata(changedSource.CorrelationID)
	if _, err := bridge.Post(fixture.ctx, changedSource); !errors.Is(
		err,
		pymesaccounting.ErrIdempotencyKeyReused,
	) {
		t.Fatalf("same command with changed source error=%v", err)
	}

	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	claims := integrationTable(fixture.tenant.SchemaName, "pymes_posting_claims")
	var entryCount, claimCount int
	if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
		SELECT
			(SELECT count(*) FROM %s),
			(SELECT count(*) FROM %s WHERE command_id=$1)`, entries, claims),
		first.CommandID,
	).Scan(&entryCount, &claimCount); err != nil {
		t.Fatal(err)
	}
	if entryCount != 1 || claimCount != 1 {
		t.Fatalf("entries=%d claims=%d", entryCount, claimCount)
	}
}
