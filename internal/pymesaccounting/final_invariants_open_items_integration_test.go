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

func TestFinalInvariantJournalReversalRequiresApplicationsToBeReversed(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		invoiceAmount string
		paymentAmount string
		appliedAmount string
	}{
		{
			name:          "partially applied",
			invoiceAmount: "100.00",
			paymentAmount: "40.00",
			appliedAmount: "40.00",
		},
		{
			name:          "fully applied",
			invoiceAmount: "100.00",
			paymentAmount: "100.00",
			appliedAmount: "100.00",
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newAtomicPostingFixture(t)
			bridge := restrictedRuntimeBridge(t, fixture)
			postedAt := time.Date(
				time.Now().UTC().Year(),
				time.June,
				15,
				12,
				0,
				0,
				0,
				time.UTC,
			)
			invoice := finalPostOpenItem(
				t,
				fixture,
				"journal-reversal-invoice-"+testCase.name,
				"1200",
				"debit",
				"party-journal-reversal",
				testCase.invoiceAmount,
				postedAt,
			)
			payment := finalPostOpenItem(
				t,
				fixture,
				"journal-reversal-payment-"+testCase.name,
				"1200",
				"credit",
				"party-journal-reversal",
				testCase.paymentAmount,
				postedAt,
			)
			applicationCommand := finalApplicationCommand(
				fixture,
				uuid.NewString(),
				"journal-reversal-application-"+testCase.name,
				invoice.OpenItemIDs[0],
				payment.OpenItemIDs[0],
				testCase.appliedAmount,
				postedAt.Add(time.Hour),
			)
			application, replayed, err := bridge.ApplyOpenItemsIdempotent(
				fixture.ctx,
				applicationCommand,
			)
			if err != nil {
				t.Fatal(err)
			}
			if replayed {
				t.Fatal("first open-item application was reported as replayed")
			}

			journalReversal := finalJournalReversalCommand(
				fixture,
				invoice.JournalEntryID,
				strings.ReplaceAll(testCase.name, " ", "-"),
				postedAt.Add(4*time.Hour),
			)
			if _, err := bridge.Reverse(fixture.ctx, journalReversal); !errors.Is(
				err,
				pymesaccounting.ErrOpenItemApplicationActive,
			) {
				t.Fatalf("journal reversal with active application error=%v", err)
			}

			entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
			claims := integrationTable(fixture.tenant.SchemaName, "pymes_reversal_claims")
			var reversalEntries, reversalClaims int
			if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
				SELECT
					(SELECT count(*) FROM %s
					 WHERE original_journal_entry_id=$1),
					(SELECT count(*) FROM %s
					 WHERE original_journal_entry_id=$1)`, entries, claims),
				invoice.JournalEntryID,
			).Scan(&reversalEntries, &reversalClaims); err != nil {
				t.Fatal(err)
			}
			if reversalEntries != 0 || reversalClaims != 0 {
				t.Fatalf(
					"rejected reversal left entries=%d claims=%d",
					reversalEntries,
					reversalClaims,
				)
			}

			applicationReversal := finalApplicationReversalCommand(
				fixture,
				application.ID,
				strings.ReplaceAll(testCase.name, " ", "-"),
				postedAt.Add(3*time.Hour),
			)
			if _, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
				fixture.ctx,
				applicationReversal,
			); err != nil {
				t.Fatalf("reverse open-item application: %v", err)
			} else if replayed {
				t.Fatal("first application reversal was reported as replayed")
			}

			result, err := bridge.Reverse(fixture.ctx, journalReversal)
			if err != nil {
				t.Fatalf("journal reversal after application reversal: %v", err)
			}
			if result.Status != "reversed" || result.JournalEntryID == "" {
				t.Fatalf("journal reversal result=%+v", result)
			}
		})
	}
}

func TestFinalInvariantApplicationRequiresSamePartyAndAccount(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		debitParty    string
		creditParty   string
		debitAccount  string
		creditAccount string
		want          error
	}{
		{
			name:          "cross party",
			debitParty:    "party-a",
			creditParty:   "party-b",
			debitAccount:  "1200",
			creditAccount: "1200",
			want:          pymesaccounting.ErrOpenItemParty,
		},
		{
			name:          "cross account",
			debitParty:    "party-same",
			creditParty:   "party-same",
			debitAccount:  "1200",
			creditAccount: "1100",
			want:          pymesaccounting.ErrOpenItemAccount,
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newAtomicPostingFixture(t)
			bridge := restrictedRuntimeBridge(t, fixture)
			at := time.Date(
				time.Now().UTC().Year(),
				time.June,
				16,
				12,
				0,
				0,
				0,
				time.UTC,
			)
			debit := finalPostOpenItem(
				t,
				fixture,
				"application-debit-"+testCase.name,
				testCase.debitAccount,
				"debit",
				testCase.debitParty,
				"25.00",
				at,
			)
			credit := finalPostOpenItem(
				t,
				fixture,
				"application-credit-"+testCase.name,
				testCase.creditAccount,
				"credit",
				testCase.creditParty,
				"25.00",
				at,
			)
			command := finalApplicationCommand(
				fixture,
				uuid.NewString(),
				"application-rejected-"+testCase.name,
				debit.OpenItemIDs[0],
				credit.OpenItemIDs[0],
				"25.00",
				at.Add(time.Hour),
			)
			if _, _, err := bridge.ApplyOpenItemsIdempotent(
				fixture.ctx,
				command,
			); !errors.Is(err, testCase.want) {
				t.Fatalf("application error=%v want=%v", err, testCase.want)
			}

			openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
			applications := integrationTable(
				fixture.tenant.SchemaName,
				"pymes_open_item_applications",
			)
			var debitRemaining, creditRemaining string
			var applicationCount int
			if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
				SELECT
					(SELECT remaining_amount::text FROM %s WHERE id=$1),
					(SELECT remaining_amount::text FROM %s WHERE id=$2),
					(SELECT count(*) FROM %s WHERE command_id=$3)`,
				openItems,
				openItems,
				applications,
			), debit.OpenItemIDs[0], credit.OpenItemIDs[0], command.CommandID).
				Scan(&debitRemaining, &creditRemaining, &applicationCount); err != nil {
				t.Fatal(err)
			}
			if debitRemaining != "25.00000000" || creditRemaining != "25.00000000" ||
				applicationCount != 0 {
				t.Fatalf(
					"rejected application mutated debit=%s credit=%s applications=%d",
					debitRemaining,
					creditRemaining,
					applicationCount,
				)
			}
		})
	}
}

func TestFinalInvariantApplicationCannotPrecedeEitherJournalEntryDate(t *testing.T) {
	year := time.Now().UTC().Year()
	earlierEntryDate := time.Date(year, time.June, 21, 12, 0, 0, 0, time.UTC)
	laterEntryDate := earlierEntryDate.AddDate(0, 0, 1)
	appliedAt := earlierEntryDate
	for _, testCase := range []struct {
		name            string
		debitEntryDate  time.Time
		creditEntryDate time.Time
	}{
		{
			name:            "before debit journal entry",
			debitEntryDate:  laterEntryDate,
			creditEntryDate: earlierEntryDate,
		},
		{
			name:            "before credit journal entry",
			debitEntryDate:  earlierEntryDate,
			creditEntryDate: laterEntryDate,
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newAtomicPostingFixture(t)
			bridge := restrictedRuntimeBridge(t, fixture)
			debit := finalPostOpenItem(
				t,
				fixture,
				"timeline-debit-"+testCase.name,
				"1200",
				"debit",
				"party-application-timeline",
				"25.00",
				testCase.debitEntryDate,
			)
			credit := finalPostOpenItem(
				t,
				fixture,
				"timeline-credit-"+testCase.name,
				"1200",
				"credit",
				"party-application-timeline",
				"25.00",
				testCase.creditEntryDate,
			)
			command := finalApplicationCommand(
				fixture,
				uuid.NewString(),
				"timeline-application-"+testCase.name,
				debit.OpenItemIDs[0],
				credit.OpenItemIDs[0],
				"25.00",
				appliedAt,
			)
			if _, _, err := bridge.ApplyOpenItemsIdempotent(
				fixture.ctx,
				command,
			); !errors.Is(err, pymesaccounting.ErrInvalidPeriod) {
				t.Fatalf("application preceding an entry error=%v", err)
			}

			openItems := integrationTable(fixture.tenant.SchemaName, "pymes_open_items")
			applications := integrationTable(
				fixture.tenant.SchemaName,
				"pymes_open_item_applications",
			)
			claims := integrationTable(fixture.tenant.SchemaName, "pymes_application_claims")
			var debitRemaining, creditRemaining string
			var applicationCount, claimCount, receiptCount int
			if err := fixture.pool.QueryRow(fixture.ctx, fmt.Sprintf(`
				SELECT
					(SELECT remaining_amount::text FROM %s WHERE id=$1),
					(SELECT remaining_amount::text FROM %s WHERE id=$2),
					(SELECT count(*) FROM %s WHERE command_id=$3),
					(SELECT count(*) FROM %s WHERE command_id=$3),
					(SELECT count(*) FROM public.pymes_accounting_commands
					 WHERE organization_id=$4
					   AND operation='mutation:open_item_application'
					   AND idempotency_key=$5)`,
				openItems,
				openItems,
				applications,
				claims,
			),
				debit.OpenItemIDs[0],
				credit.OpenItemIDs[0],
				command.CommandID,
				fixture.orgID,
				command.IdempotencyKey,
			).Scan(
				&debitRemaining,
				&creditRemaining,
				&applicationCount,
				&claimCount,
				&receiptCount,
			); err != nil {
				t.Fatal(err)
			}
			if debitRemaining != "25.00000000" || creditRemaining != "25.00000000" ||
				applicationCount != 0 || claimCount != 0 || receiptCount != 0 {
				t.Fatalf(
					"rejected timeline mutated debit=%s credit=%s applications=%d claims=%d receipts=%d",
					debitRemaining,
					creditRemaining,
					applicationCount,
					claimCount,
					receiptCount,
				)
			}
		})
	}
}
