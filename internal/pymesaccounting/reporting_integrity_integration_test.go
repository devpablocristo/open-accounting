//go:build integration

package pymesaccounting_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/shopspring/decimal"
)

func TestTrialBalanceUsesFunctionalCurrencyAmounts(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	command := usdPostingCommand(
		fixture,
		"sales_invoice",
		"trial-balance-base-currency",
		"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
	)
	result, err := fixture.bridge.Post(fixture.ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	if result.JournalEntryID == "" {
		t.Fatal("posting did not return a journal entry")
	}

	reportValue, err := fixture.bridge.Report(
		fixture.ctx,
		fixture.orgID,
		"trial_balance",
		command.EffectiveAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	report, ok := reportValue.(map[string]any)
	if !ok {
		t.Fatalf("report type=%T", reportValue)
	}
	accounts, ok := report["accounts"].([]pymesaccounting.AccountBalance)
	if !ok {
		t.Fatalf("accounts type=%T", report["accounts"])
	}
	byCode := make(map[string]pymesaccounting.AccountBalance, len(accounts))
	for _, account := range accounts {
		byCode[account.AccountCode] = account
	}
	assertBalance := func(code, debit, credit string) {
		t.Helper()
		account, found := byCode[code]
		if !found {
			t.Fatalf("account %s missing from trial balance", code)
		}
		if !account.DebitBalance.Equal(decimal.RequireFromString(debit)) ||
			!account.CreditBalance.Equal(decimal.RequireFromString(credit)) {
			t.Fatalf(
				"account %s debit=%s credit=%s want debit=%s credit=%s",
				code,
				account.DebitBalance,
				account.CreditBalance,
				debit,
				credit,
			)
		}
	}
	assertBalance("1200", "151277.44", "0")
	assertBalance("4100", "0", "125024.85")
	assertBalance("2200", "0", "26252.59")

	totalDebits, ok := report["total_debits"].(decimal.Decimal)
	if !ok {
		t.Fatalf("total_debits type=%T", report["total_debits"])
	}
	totalCredits, ok := report["total_credits"].(decimal.Decimal)
	if !ok {
		t.Fatalf("total_credits type=%T", report["total_credits"])
	}
	if !totalDebits.Equal(decimal.RequireFromString("151277.44")) ||
		!totalCredits.Equal(decimal.RequireFromString("151277.44")) ||
		report["is_balanced"] != true {
		t.Fatalf(
			"debits=%s credits=%s balanced=%v",
			totalDebits,
			totalCredits,
			report["is_balanced"],
		)
	}
}

func TestGeneralLedgerRepositoryRejectsUnboundedAndOversizedFetches(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	asOf := time.Date(2032, time.June, 30, 0, 0, 0, 0, time.UTC)
	for _, limit := range []int{-1, 0, 502} {
		if _, err := fixture.store.ListJournalEntries(
			fixture.ctx,
			fixture.tenant.SchemaName,
			fixture.tenant.TenantID,
			pymesaccounting.JournalEntryPageRequest{AsOfDate: asOf, Limit: limit},
		); err == nil {
			t.Fatalf("repository accepted fetch limit=%d", limit)
		}
	}
	for _, limit := range []int{1, 501} {
		if _, err := fixture.store.ListJournalEntries(
			fixture.ctx,
			fixture.tenant.SchemaName,
			fixture.tenant.TenantID,
			pymesaccounting.JournalEntryPageRequest{AsOfDate: asOf, Limit: limit},
		); err != nil {
			t.Fatalf("repository rejected fetch limit=%d: %v", limit, err)
		}
	}
}

func TestGeneralLedgerPaginationReadsEveryEligibleEntryOnce(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	asOf := time.Date(2032, time.June, 30, 0, 0, 0, 0, time.UTC)
	entries := integrationTable(fixture.tenant.SchemaName, "journal_entries")
	lines := integrationTable(fixture.tenant.SchemaName, "journal_entry_lines")
	accounts := integrationTable(fixture.tenant.SchemaName, "accounts")

	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, entry_number, entry_date, description, status,
			 posted_at, posted_by, post_reason, created_at, created_by)
		SELECT
			md5($1::text || ':general-ledger:eligible:' || value::text)::uuid,
			$1::uuid,
			'GL-ELIGIBLE-' || value::text,
			$2::date,
			'general ledger eligible',
			'POSTED',
			$2::date,
			$3::uuid,
			'integrity test',
			$2::date + ((value / 3) || ' microseconds')::interval,
			$3::uuid
		FROM generate_series(1, 1005) AS value`,
		entries,
	), fixture.tenant.TenantID, asOf, fixture.tenant.ActorID); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, entry_number, entry_date, description, status,
			 posted_at, posted_by, post_reason, created_at, created_by)
		SELECT
			md5($1::text || ':general-ledger:future:' || value::text)::uuid,
			$1::uuid,
			'GL-FUTURE-' || value::text,
			($2::date + interval '1 day')::date,
			'general ledger future',
			'POSTED',
			$2::date + interval '1 day',
			$3::uuid,
			'integrity test',
			$2::date + interval '1 day' + (value || ' microseconds')::interval,
			$3::uuid
		FROM generate_series(1, 25) AS value`,
		entries,
	), fixture.tenant.TenantID, asOf, fixture.tenant.ActorID); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, journal_entry_id, account_id, description,
			 debit_amount, credit_amount, currency, exchange_rate,
			 base_debit, base_credit)
		SELECT
			md5(entry.id::text || ':debit')::uuid,
			$1::uuid,
			entry.id,
			account.id,
			'general ledger debit',
			1, 0, 'ARS', 1, 1, 0
		FROM %s AS entry
		JOIN %s AS account ON account.tenant_id=$1::uuid AND account.code='1100'
		WHERE entry.tenant_id=$1::uuid
		  AND entry.entry_number LIKE 'GL-%%'`,
		lines,
		entries,
		accounts,
	), fixture.tenant.TenantID); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.pool.Exec(fixture.ctx, fmt.Sprintf(`
		INSERT INTO %s
			(id, tenant_id, journal_entry_id, account_id, description,
			 debit_amount, credit_amount, currency, exchange_rate,
			 base_debit, base_credit)
		SELECT
			md5(entry.id::text || ':credit')::uuid,
			$1::uuid,
			entry.id,
			account.id,
			'general ledger credit',
			0, 1, 'ARS', 1, 0, 1
		FROM %s AS entry
		JOIN %s AS account ON account.tenant_id=$1::uuid AND account.code='4100'
		WHERE entry.tenant_id=$1::uuid
		  AND entry.entry_number LIKE 'GL-%%'`,
		lines,
		entries,
		accounts,
	), fixture.tenant.TenantID); err != nil {
		t.Fatal(err)
	}

	correlationID := "correlation-general-ledger-pagination"
	server := httptest.NewServer(pymesaccounting.NewHTTPHandler(
		fixture.bridge,
		integrationAuthorizer{correlationID: correlationID},
	))
	t.Cleanup(server.Close)
	type pageResponse struct {
		AsOf       string                         `json:"as_of"`
		Entries    []pymesaccounting.JournalEntry `json:"entries"`
		NextCursor *string                        `json:"next_cursor"`
		HasMore    bool                           `json:"has_more"`
	}

	seen := make(map[string]struct{}, 1005)
	pageSizes := make([]int, 0, 6)
	cursor := ""
	var previous *pymesaccounting.JournalEntry
	for pageNumber := 1; pageNumber <= 10; pageNumber++ {
		endpoint := server.URL + "/internal/v1/organizations/" + fixture.orgID +
			"/reports/general_ledger?as_of=2032-06-30"
		if cursor != "" {
			endpoint += "&cursor=" + url.QueryEscape(cursor)
		}
		request, err := http.NewRequestWithContext(fixture.ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer integration")
		request.Header.Set("X-Correlation-ID", correlationID)
		request.Header.Set("X-Request-ID", "request-integration")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var page pageResponse
		decodeErr := json.NewDecoder(response.Body).Decode(&page)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("page=%d status=%d", pageNumber, response.StatusCode)
		}
		if decodeErr != nil {
			t.Fatalf("page=%d decode: %v", pageNumber, decodeErr)
		}
		if page.AsOf != "2032-06-30" {
			t.Fatalf("page=%d as_of=%q", pageNumber, page.AsOf)
		}
		if len(page.Entries) == 0 || len(page.Entries) > 200 {
			t.Fatalf("page=%d entries=%d", pageNumber, len(page.Entries))
		}
		pageSizes = append(pageSizes, len(page.Entries))
		for index := range page.Entries {
			entry := page.Entries[index]
			if _, duplicate := seen[entry.ID]; duplicate {
				t.Fatalf("page=%d duplicate entry=%s", pageNumber, entry.ID)
			}
			seen[entry.ID] = struct{}{}
			if entry.EntryDate.After(asOf) {
				t.Fatalf("future entry %s dated %s was returned", entry.ID, entry.EntryDate)
			}
			if len(entry.Lines) != 2 {
				t.Fatalf("entry %s lines=%d", entry.ID, len(entry.Lines))
			}
			if previous != nil {
				if previous.EntryDate.Before(entry.EntryDate) ||
					(previous.EntryDate.Equal(entry.EntryDate) &&
						previous.CreatedAt.Before(entry.CreatedAt)) ||
					(previous.EntryDate.Equal(entry.EntryDate) &&
						previous.CreatedAt.Equal(entry.CreatedAt) && previous.ID <= entry.ID) {
					t.Fatalf(
						"unstable order previous=(%s,%s,%s) current=(%s,%s,%s)",
						previous.EntryDate,
						previous.CreatedAt,
						previous.ID,
						entry.EntryDate,
						entry.CreatedAt,
						entry.ID,
					)
				}
			}
			entryCopy := entry
			previous = &entryCopy
		}
		if page.HasMore {
			if page.NextCursor == nil || *page.NextCursor == "" {
				t.Fatalf("page=%d has_more without cursor", pageNumber)
			}
			cursor = *page.NextCursor
			continue
		}
		if page.NextCursor != nil {
			t.Fatalf("page=%d final response included next_cursor=%q", pageNumber, *page.NextCursor)
		}
		cursor = ""
		break
	}
	if cursor != "" {
		t.Fatal("pagination did not reach its final page")
	}
	if len(seen) != 1005 {
		t.Fatalf("unique entries=%d want=1005 page_sizes=%v", len(seen), pageSizes)
	}
	wantPageSizes := []int{200, 200, 200, 200, 200, 5}
	if fmt.Sprint(pageSizes) != fmt.Sprint(wantPageSizes) {
		t.Fatalf("page_sizes=%v want=%v", pageSizes, wantPageSizes)
	}
}
