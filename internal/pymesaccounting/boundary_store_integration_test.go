//go:build integration

package pymesaccounting_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestHeadlessBoundaryPersistsTenantJournalPeriodsAndOpenItems(t *testing.T) {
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
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	organizationID := "org_integration_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	store := pymesaccountingdb.NewBoundaryStore(pool)
	registry := pymesaccountingdb.NewTenantRegistry(pool)
	if _, err := registry.Resolve(ctx, organizationID); err == nil {
		t.Fatal("unprovisioned organization resolved")
	}
	store, registry, tenant, _ := provisionHeadlessOrganization(
		t, ctx, pool, organizationID, "Integration Organization",
	)
	resolvedTenant, err := registry.Resolve(ctx, organizationID)
	if err != nil {
		t.Fatal(err)
	}
	tenant = resolvedTenant
	if tenant.TenantID == organizationID || !strings.HasPrefix(tenant.SchemaName, "tenant_pymes_") {
		t.Fatalf("mapping=%+v", tenant)
	}

	bridge := pymesaccounting.NewBridge(registry, store, store)
	now := time.Now().UTC()
	sale := pymesaccounting.PostingCommand{
		CommandID: uuid.NewString(), OrganizationID: organizationID, SourceType: "sales_invoice",
		IdempotencyKey: "integration-sale-command", IdempotencyHash: strings.Repeat("1", 64),
		CorrelationID: "correlation-integration-sale",
		Audit:         integrationAuditMetadata("correlation-integration-sale"),
		SourceID:      "sale-integration", SourceVersion: 1,
		SnapshotDigest: strings.Repeat("a", 64), EffectiveAt: now, Description: "Integration sale",
		Lines: []pymesaccounting.MoneyLine{
			{AccountCode: "1200", Debit: "121.00", Credit: "0", Currency: "ARS", OpenItem: true, PartyRef: "party-customer"},
			{AccountCode: "4100", Debit: "0", Credit: "121.00", Currency: "ARS"},
		},
	}
	saleResult, err := bridge.Post(ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	if saleResult.Status != "posted" || len(saleResult.OpenItemIDs) != 1 {
		t.Fatalf("sale=%+v", saleResult)
	}
	restarted := pymesaccounting.NewBridge(
		pymesaccountingdb.NewTenantRegistry(pool),
		store,
		store,
	)
	duplicate, err := restarted.Post(ctx, sale)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.Status != "duplicate" || duplicate.JournalEntryID != saleResult.JournalEntryID ||
		duplicate.OpenItemIDs[0] != saleResult.OpenItemIDs[0] {
		t.Fatalf("duplicate=%+v original=%+v", duplicate, saleResult)
	}

	payment := pymesaccounting.PostingCommand{
		CommandID: uuid.NewString(), OrganizationID: organizationID, SourceType: "payment",
		IdempotencyKey: "integration-payment-command", IdempotencyHash: strings.Repeat("2", 64),
		CorrelationID: "correlation-integration-payment",
		Audit:         integrationAuditMetadata("correlation-integration-payment"),
		SourceID:      "payment-integration", SourceVersion: 1,
		SnapshotDigest: strings.Repeat("b", 64), EffectiveAt: now, Description: "Integration payment",
		Lines: []pymesaccounting.MoneyLine{
			{AccountCode: "1100", Debit: "50.00", Credit: "0", Currency: "ARS"},
			{AccountCode: "1200", Debit: "0", Credit: "50.00", Currency: "ARS", OpenItem: true, PartyRef: "party-customer"},
		},
	}
	paymentResult, err := bridge.Post(ctx, payment)
	if err != nil {
		t.Fatal(err)
	}
	application, err := bridge.ApplyOpenItems(ctx, pymesaccounting.ApplicationCommand{
		CommandID: uuid.NewString(), OrganizationID: organizationID,
		IdempotencyKey: "integration-application-command", SourceVersion: 1,
		SnapshotDigest: strings.Repeat("3", 64), CorrelationID: "correlation-integration-application",
		DebitOpenItemID: saleResult.OpenItemIDs[0], CreditOpenItemID: paymentResult.OpenItemIDs[0],
		Amount: "50.00", Currency: "ARS", AppliedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if application.DebitRemainingAmount.String() != "71" || !application.CreditRemainingAmount.IsZero() {
		t.Fatalf("application=%+v", application)
	}

	report, err := bridge.Report(ctx, organizationID, "aging_receivables", now)
	if err != nil || report == nil {
		t.Fatalf("aging=%+v err=%v", report, err)
	}
	trialBalance, err := bridge.Report(ctx, organizationID, "trial_balance", now)
	if err != nil || trialBalance == nil {
		t.Fatalf("trial balance=%+v err=%v", trialBalance, err)
	}

	nextYear := time.Date(now.Year()+1, time.January, 1, 0, 0, 0, 0, time.UTC)
	period, err := bridge.CreatePeriod(ctx, organizationID, nextYear, time.Date(now.Year()+1, time.December, 31, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bridge.TransitionPeriod(ctx, organizationID, period.ID, "locked"); err != nil {
		t.Fatal(err)
	}
	locked := sale
	locked.CommandID, locked.SourceID, locked.EffectiveAt = uuid.NewString(), "sale-locked", nextYear
	locked.IdempotencyKey = "integration-sale-locked"
	locked.IdempotencyHash = strings.Repeat("7", 64)
	locked.CorrelationID = "correlation-integration-sale-locked"
	locked.Audit = integrationAuditMetadata(locked.CorrelationID)
	if _, err := bridge.Post(ctx, locked); !errors.Is(err, pymesaccounting.ErrPeriodLocked) {
		t.Fatalf("locked period accepted: %v", err)
	}

	if _, err := bridge.ReverseOpenItemApplication(ctx, pymesaccounting.ApplicationReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: organizationID,
		IdempotencyKey: "integration-application-reversal", SourceVersion: 1,
		SnapshotDigest: strings.Repeat("4", 64), CorrelationID: "correlation-integration-application-reversal",
		ApplicationID: application.ID, ReversedAt: now, Reason: "reverse before journal",
	}); err != nil {
		t.Fatal(err)
	}
	reversal, err := bridge.Reverse(ctx, pymesaccounting.ReversalCommand{
		CommandID: uuid.NewString(), OrganizationID: organizationID,
		IdempotencyKey: "integration-journal-reversal", IdempotencyHash: strings.Repeat("5", 64),
		SourceVersion: 1, SnapshotDigest: strings.Repeat("6", 64),
		CorrelationID:          "correlation-integration-journal-reversal",
		Audit:                  integrationAuditMetadata("correlation-integration-journal-reversal"),
		OriginalJournalEntryID: saleResult.JournalEntryID, EffectiveAt: now, Reason: "integration reversal",
	})
	if err != nil || reversal.Status != "reversed" || reversal.JournalEntryID == "" {
		t.Fatalf("reversal=%+v err=%v", reversal, err)
	}
}
