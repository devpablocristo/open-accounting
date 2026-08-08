//go:build integration

package pymesaccounting_test

import (
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func TestFinalInvariantAgingIsHistoricalForRetroactivePostingApplicationAndReversal(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	year := time.Now().UTC().Year()
	invoiceDate := time.Date(year, time.January, 10, 12, 0, 0, 0, time.UTC)
	applicationDate := time.Date(year, time.January, 20, 12, 0, 0, 0, time.UTC)
	reversalDate := time.Date(year, time.January, 30, 12, 0, 0, 0, time.UTC)

	invoice := finalPostOpenItem(
		t,
		fixture,
		"historical-aging-retroactive-invoice",
		"1200",
		"debit",
		"party-historical-aging",
		"100.00",
		invoiceDate,
	)
	payment := finalPostOpenItem(
		t,
		fixture,
		"historical-aging-payment",
		"1200",
		"credit",
		"party-historical-aging",
		"40.00",
		applicationDate,
	)
	applicationCommand := finalApplicationCommand(
		fixture,
		uuid.NewString(),
		"historical-aging-application",
		invoice.OpenItemIDs[0],
		payment.OpenItemIDs[0],
		"40.00",
		applicationDate,
	)
	application, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		applicationCommand,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed {
		t.Fatal("historical application was reported as replayed")
	}
	applicationReversal := finalApplicationReversalCommand(
		fixture,
		application.ID,
		"historical-aging",
		reversalDate,
	)
	if _, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		applicationReversal,
	); err != nil {
		t.Fatal(err)
	} else if replayed {
		t.Fatal("historical application reversal was reported as replayed")
	}

	for _, testCase := range []struct {
		name          string
		asOf          time.Time
		wantItems     int
		wantRemaining string
	}{
		{
			name:      "before retroactive invoice",
			asOf:      invoiceDate.AddDate(0, 0, -1),
			wantItems: 0,
		},
		{
			name:          "after invoice before application",
			asOf:          applicationDate.AddDate(0, 0, -1),
			wantItems:     1,
			wantRemaining: "100.00",
		},
		{
			name:          "on application date",
			asOf:          applicationDate,
			wantItems:     1,
			wantRemaining: "60.00",
		},
		{
			name:          "before application reversal",
			asOf:          reversalDate.AddDate(0, 0, -1),
			wantItems:     1,
			wantRemaining: "60.00",
		},
		{
			name:          "on application reversal date",
			asOf:          reversalDate,
			wantItems:     1,
			wantRemaining: "100.00",
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			reportValue, err := bridge.Report(
				fixture.ctx,
				fixture.orgID,
				"aging_receivables",
				testCase.asOf,
			)
			if err != nil {
				t.Fatal(err)
			}
			report, ok := reportValue.(map[string]any)
			if !ok {
				t.Fatalf("report type=%T", reportValue)
			}
			items, ok := report["items"].([]pymesaccounting.OpenItem)
			if !ok {
				t.Fatalf("items type=%T", report["items"])
			}
			if len(items) != testCase.wantItems {
				t.Fatalf("items=%+v want count=%d", items, testCase.wantItems)
			}
			totals, ok := report["totals"].(map[string]decimal.Decimal)
			if !ok {
				t.Fatalf("totals type=%T", report["totals"])
			}
			if testCase.wantItems == 0 {
				if len(totals) != 0 {
					t.Fatalf("totals=%+v want empty", totals)
				}
				return
			}
			want := decimal.RequireFromString(testCase.wantRemaining)
			if items[0].ID != invoice.OpenItemIDs[0] ||
				!items[0].RemainingAmount.Equal(want) ||
				!totals["ARS"].Equal(want) {
				t.Fatalf(
					"item=%+v totals=%+v want id=%s remaining=%s",
					items[0],
					totals,
					invoice.OpenItemIDs[0],
					want,
				)
			}
		})
	}
}

func TestFinalInvariantAgingUsesExclusiveUTCMidnightCutoffs(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	year := time.Now().UTC().Year()
	invoiceDate := time.Date(year, time.February, 10, 12, 0, 0, 0, time.UTC)
	applicationMidnight := time.Date(year, time.February, 21, 0, 0, 0, 0, time.UTC)
	reversalMidnight := time.Date(year, time.March, 1, 0, 0, 0, 0, time.UTC)

	invoice := finalPostOpenItem(
		t,
		fixture,
		"midnight-aging-invoice",
		"1200",
		"debit",
		"party-midnight-aging",
		"100.00",
		invoiceDate,
	)
	payment := finalPostOpenItem(
		t,
		fixture,
		"midnight-aging-payment",
		"1200",
		"credit",
		"party-midnight-aging",
		"40.00",
		invoiceDate,
	)
	applicationCommand := finalApplicationCommand(
		fixture,
		uuid.NewString(),
		"midnight-aging-application",
		invoice.OpenItemIDs[0],
		payment.OpenItemIDs[0],
		"40.00",
		applicationMidnight,
	)
	application, replayed, err := bridge.ApplyOpenItemsIdempotent(
		fixture.ctx,
		applicationCommand,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed {
		t.Fatal("midnight application was reported as replayed")
	}
	reversalCommand := finalApplicationReversalCommand(
		fixture,
		application.ID,
		"midnight-aging",
		reversalMidnight,
	)
	if _, replayed, err := bridge.ReverseOpenItemApplicationIdempotent(
		fixture.ctx,
		reversalCommand,
	); err != nil {
		t.Fatal(err)
	} else if replayed {
		t.Fatal("midnight reversal was reported as replayed")
	}

	for _, testCase := range []struct {
		name          string
		asOf          time.Time
		wantRemaining string
	}{
		{
			name:          "application at next midnight is excluded from prior date",
			asOf:          applicationMidnight.AddDate(0, 0, -1),
			wantRemaining: "100.00",
		},
		{
			name:          "application is included on its UTC date",
			asOf:          applicationMidnight,
			wantRemaining: "60.00",
		},
		{
			name:          "reversal at cutoff keeps application active for prior date",
			asOf:          reversalMidnight.AddDate(0, 0, -1),
			wantRemaining: "60.00",
		},
		{
			name:          "reversal is effective on its UTC date",
			asOf:          reversalMidnight,
			wantRemaining: "100.00",
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			reportValue, err := bridge.Report(
				fixture.ctx,
				fixture.orgID,
				"aging_receivables",
				testCase.asOf,
			)
			if err != nil {
				t.Fatal(err)
			}
			report, ok := reportValue.(map[string]any)
			if !ok {
				t.Fatalf("report type=%T", reportValue)
			}
			items, ok := report["items"].([]pymesaccounting.OpenItem)
			if !ok {
				t.Fatalf("items type=%T", report["items"])
			}
			want := decimal.RequireFromString(testCase.wantRemaining)
			if len(items) != 1 || items[0].ID != invoice.OpenItemIDs[0] ||
				!items[0].RemainingAmount.Equal(want) {
				t.Fatalf(
					"items=%+v want invoice=%s remaining=%s",
					items,
					invoice.OpenItemIDs[0],
					want,
				)
			}
			totals, ok := report["totals"].(map[string]decimal.Decimal)
			if !ok || !totals["ARS"].Equal(want) {
				t.Fatalf("totals=%+v want ARS=%s", report["totals"], want)
			}
		})
	}
}
