package pymesaccounting

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

type resolver struct {
	tenant Tenant
	err    error
}

func (r resolver) Resolve(_ context.Context, _ string) (Tenant, error) { return r.tenant, r.err }

type ledger struct {
	accounts     []Account
	entries      []JournalEntry
	pageRequests []JournalEntryPageRequest
}

func (l *ledger) ListAccounts(context.Context, string, string, bool) ([]Account, error) {
	return l.accounts, nil
}
func (l *ledger) ListJournalEntries(
	_ context.Context,
	_ string,
	_ string,
	page JournalEntryPageRequest,
) ([]JournalEntry, error) {
	l.pageRequests = append(l.pageRequests, page)
	start := 0
	if page.After != nil {
		for index := range l.entries {
			if l.entries[index].ID == page.After.ID {
				start = index + 1
				break
			}
		}
	}
	entries := append([]JournalEntry(nil), l.entries[start:]...)
	if page.Limit > 0 && len(entries) > page.Limit {
		entries = entries[:page.Limit]
	}
	return entries, nil
}
func (l *ledger) GetTrialBalance(context.Context, string, string, time.Time) ([]AccountBalance, error) {
	return nil, nil
}

func testCommand() PostingCommand {
	correlationID := "correlation-command-1"
	return PostingCommand{
		CommandID: "command-1", OrganizationID: "org_a",
		IdempotencyKey: "posting-command-0001", IdempotencyHash: strings.Repeat("f", 64),
		CorrelationID: correlationID,
		Audit:         testAuditMetadata(correlationID),
		SourceType:    "sales_invoice", SourceID: "sale_a", SourceVersion: 1,
		SnapshotDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		EffectiveAt:    time.Date(2026, 7, 31, 0, 0, 0, 0, time.UTC),
		Description:    "Sale",
		Lines: []MoneyLine{
			{AccountCode: "1100", Debit: "121.00", Credit: "0", Currency: "ARS"},
			{AccountCode: "4100", Debit: "0", Credit: "121.00", Currency: "ARS"},
		},
	}
}

func testAuditMetadata(correlationID string) AuditMetadata {
	return AuditMetadata{
		ActorRef: "actor:test", WorkloadRef: "worker:test",
		RequestID: "request:test", CorrelationID: correlationID,
		TokenID: "token:test",
	}
}
func testLedger() *ledger {
	return &ledger{accounts: []Account{
		{ID: "cash", Code: "1100", Name: "Cash", AccountType: AccountTypeAsset, IsActive: true},
		{ID: "revenue", Code: "4100", Name: "Revenue", AccountType: AccountTypeRevenue, IsActive: true},
	}}
}

type boundary struct {
	commands                   map[string]json.RawMessage
	hashes                     map[string]string
	periods                    []Period
	items                      []OpenItem
	postings                   map[string]storedPosting
	applicationResults         map[string]OpenItemApplication
	applicationReversalResults map[string]OpenItemApplication
	posts                      int
	postErr                    error
	audits                     []AuditRecord
	auditCalls                 []string
	auditFailures              map[string]int
	reversals                  int
	applications               int
	applicationReversals       int
	periodCreateReplayed       bool
	periodTransitionReplayed   bool
}

type storedPosting struct {
	digest string
	result PostingResult
}

func newBoundary() *boundary {
	return &boundary{
		commands:                   map[string]json.RawMessage{},
		hashes:                     map[string]string{},
		postings:                   map[string]storedPosting{},
		applicationResults:         map[string]OpenItemApplication{},
		applicationReversalResults: map[string]OpenItemApplication{},
		auditFailures:              map[string]int{},
	}
}
func (*boundary) Ping(context.Context) error { return nil }
func (b *boundary) LoadCommand(_ context.Context, org, operation, key string) (string, json.RawMessage, bool, error) {
	index := org + ":" + operation + ":" + key
	result, found := b.commands[index]
	return b.hashes[index], result, found, nil
}
func (b *boundary) SaveCommand(_ context.Context, org, operation, key, hash string, result any) error {
	index := org + ":" + operation + ":" + key
	if current, found := b.hashes[index]; found && current != hash {
		return ErrIdempotencyKeyReused
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	b.hashes[index], b.commands[index] = hash, encoded
	return nil
}
func (b *boundary) ListPeriods(context.Context, Tenant) ([]Period, error) { return b.periods, nil }
func (b *boundary) CreatePeriod(_ context.Context, _ Tenant, start, end time.Time) (Period, error) {
	period := Period{ID: "period-1", StartsOn: start.Format("2006-01-02"), EndsOn: end.Format("2006-01-02"), Status: "open"}
	b.periods = append(b.periods, period)
	return period, nil
}
func (b *boundary) TransitionPeriod(_ context.Context, _ Tenant, id, target string) (Period, error) {
	for index := range b.periods {
		if b.periods[index].ID == id {
			b.periods[index].Status = target
			return b.periods[index], nil
		}
	}
	return Period{}, ErrInvalidPeriod
}
func (*boundary) ApplyOpenItems(_ context.Context, _ Tenant, commandID, debitID, creditID string, amount decimal.Decimal, currency string, appliedAt time.Time) (OpenItemApplication, error) {
	return OpenItemApplication{ID: "application-1", CommandID: commandID, DebitOpenItemID: debitID, CreditOpenItemID: creditID, Amount: amount, Currency: currency, AppliedAt: appliedAt}, nil
}
func (*boundary) ReverseOpenItemApplication(
	_ context.Context,
	_ Tenant,
	commandID, applicationID string,
	reversedAt time.Time,
	_ string,
) (OpenItemApplication, error) {
	return OpenItemApplication{ID: applicationID, CommandID: commandID, ReversedAt: &reversedAt}, nil
}
func (b *boundary) CreatePeriodAtomic(
	ctx context.Context,
	tenant Tenant,
	metadata BoundaryCommandMetadata,
	start, end time.Time,
) (Period, bool, error) {
	result, err := b.CreatePeriod(ctx, tenant, start, end)
	if err != nil {
		return Period{}, false, err
	}
	if err := b.SaveCommand(
		ctx, metadata.OrganizationID, "create_period",
		metadata.IdempotencyKey, metadata.PayloadHash, result,
	); err != nil {
		return Period{}, false, err
	}
	return result, b.periodCreateReplayed, nil
}
func (b *boundary) TransitionPeriodAtomic(
	ctx context.Context,
	tenant Tenant,
	metadata BoundaryCommandMetadata,
	periodID, target string,
) (Period, bool, error) {
	result, err := b.TransitionPeriod(ctx, tenant, periodID, target)
	if err != nil {
		return Period{}, false, err
	}
	if err := b.SaveCommand(
		ctx, metadata.OrganizationID, "transition_period:"+periodID,
		metadata.IdempotencyKey, metadata.PayloadHash, result,
	); err != nil {
		return Period{}, false, err
	}
	return result, b.periodTransitionReplayed, nil
}
func (b *boundary) ApplyOpenItemsAtomic(
	ctx context.Context,
	tenant Tenant,
	command ApplicationCommand,
	amount decimal.Decimal,
) (OpenItemApplication, bool, error) {
	if result, ok := b.applicationResults[command.CommandID]; ok {
		return result, true, nil
	}
	result, err := b.ApplyOpenItems(
		ctx, tenant, command.CommandID, command.DebitOpenItemID,
		command.CreditOpenItemID, amount, command.Currency, command.AppliedAt,
	)
	if err == nil {
		b.applications++
		b.applicationResults[command.CommandID] = result
	}
	return result, false, err
}
func (b *boundary) ReverseOpenItemApplicationAtomic(
	ctx context.Context,
	tenant Tenant,
	command ApplicationReversalCommand,
) (OpenItemApplication, bool, error) {
	if result, ok := b.applicationReversalResults[command.CommandID]; ok {
		return result, true, nil
	}
	result, err := b.ReverseOpenItemApplication(
		ctx, tenant, command.CommandID, command.ApplicationID, command.ReversedAt, command.Reason,
	)
	if err == nil {
		b.applicationReversals++
		b.applicationReversalResults[command.CommandID] = result
	}
	return result, false, err
}
func (*boundary) Aging(context.Context, Tenant, string, time.Time) (map[string]any, error) {
	return map[string]any{"items": []any{}}, nil
}
func (b *boundary) RecordAudit(_ context.Context, record AuditRecord) error {
	b.auditCalls = append(b.auditCalls, record.Action)
	if b.auditFailures[record.Action] > 0 {
		b.auditFailures[record.Action]--
		return errors.New("injected accounting audit failure")
	}
	for _, existing := range b.audits {
		if existing.OrganizationID == record.OrganizationID &&
			existing.Action == record.Action &&
			existing.CommandID == record.CommandID {
			return nil
		}
	}
	b.audits = append(b.audits, record)
	return nil
}

func (b *boundary) PostAtomic(
	_ context.Context,
	tenant Tenant,
	command PostingCommand,
) (PostingResult, error) {
	if b.postErr != nil {
		return PostingResult{}, b.postErr
	}
	key := tenant.TenantID + ":" + command.SourceType + ":" +
		command.SourceID + ":" + strconv.Itoa(command.SourceVersion)
	if stored, ok := b.postings[key]; ok {
		if stored.digest != command.SnapshotDigest {
			return PostingResult{}, ErrIdempotencyKeyReused
		}
		result := stored.result
		result.Status = "duplicate"
		return result, nil
	}
	result := PostingResult{
		JournalEntryID: PostingSourceUUID(
			command.SourceType,
			command.SourceID,
			command.SourceVersion,
		),
		Status: "posted",
	}
	for index, line := range command.Lines {
		if !line.OpenItem {
			continue
		}
		id := PostingOpenItemID(result.JournalEntryID, index)
		amount, _ := decimal.NewFromString(line.Debit)
		kind := "receivable"
		if amount.IsZero() {
			amount, _ = decimal.NewFromString(line.Credit)
			kind = "payable"
		}
		result.OpenItemIDs = append(result.OpenItemIDs, id)
		b.items = append(b.items, OpenItem{
			ID: id, PartyRef: line.PartyRef, Kind: kind,
			OriginalAmount: amount, RemainingAmount: amount,
			Currency: line.Currency, JournalEntryID: result.JournalEntryID,
			SourceDocumentID: command.SourceID, CreatedAt: command.EffectiveAt,
		})
	}
	b.posts++
	b.postings[key] = storedPosting{digest: command.SnapshotDigest, result: result}
	return result, nil
}

func (b *boundary) ReverseAtomic(
	_ context.Context,
	_ Tenant,
	command ReversalCommand,
) (PostingResult, error) {
	if b.postErr != nil {
		return PostingResult{}, b.postErr
	}
	b.reversals++
	return PostingResult{
		JournalEntryID: PostingSourceUUID(
			"reversal",
			command.OriginalJournalEntryID,
			command.SourceVersion,
		),
		Status: "posted",
	}, nil
}

func TestPostRequiresAtomicAdapterAndIsIdempotent(t *testing.T) {
	ledger := testLedger()
	state := newBoundary()
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_acme", TenantID: "tenant-1", ActorID: "worker"}},
		ledger,
		state,
	)
	result, err := bridge.Post(context.Background(), testCommand())
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != "posted" || state.posts != 1 {
		t.Fatalf("result=%+v posts=%d", result, state.posts)
	}
	duplicate, err := bridge.Post(context.Background(), testCommand())
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.Status != "duplicate" || duplicate.JournalEntryID != result.JournalEntryID || state.posts != 1 {
		t.Fatalf("duplicate=%+v posts=%d", duplicate, state.posts)
	}
}

type nonAtomicBoundary struct {
	BoundaryRepository
}

func TestPostAndReverseFailClosedWithoutAtomicAdapters(t *testing.T) {
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_acme", TenantID: "tenant-1"}},
		testLedger(),
		nonAtomicBoundary{BoundaryRepository: newBoundary()},
	)
	if _, err := bridge.Post(context.Background(), testCommand()); err == nil ||
		!strings.Contains(err.Error(), "atomic posting adapter not configured") {
		t.Fatalf("post error=%v", err)
	}
	_, err := bridge.Reverse(context.Background(), ReversalCommand{
		CommandID: "reversal-1", OrganizationID: "org_a",
		IdempotencyKey:  "reversal-command-0001",
		IdempotencyHash: strings.Repeat("f", 64), SourceVersion: 1,
		SnapshotDigest:         strings.Repeat("a", 64),
		OriginalJournalEntryID: "journal-1",
		EffectiveAt:            time.Now().UTC(),
		Reason:                 "correction",
		CorrelationID:          "correlation-reversal-1",
		Audit:                  testAuditMetadata("correlation-reversal-1"),
	})
	if err == nil ||
		!strings.Contains(err.Error(), "atomic reversal adapter not configured") {
		t.Fatalf("reversal error=%v", err)
	}
}

func TestPostRejectsUnprovisionedOrganizationAndLockedPeriod(t *testing.T) {
	command := testCommand()
	ledger := testLedger()
	state := newBoundary()
	_, err := NewBridge(resolver{err: ErrOrganizationNotProvisioned}, ledger, state).Post(context.Background(), command)
	if !errors.Is(err, ErrOrganizationNotProvisioned) {
		t.Fatalf("got %v", err)
	}
	state.postErr = ErrPeriodLocked
	_, err = NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		state,
	).Post(context.Background(), command)
	if !errors.Is(err, ErrPeriodLocked) {
		t.Fatalf("got %v", err)
	}
}

func TestBridgeDoesNotCollapseResolverFailureToOrganizationAbsence(t *testing.T) {
	databaseFailure := errors.New("database unavailable")
	_, err := NewBridge(
		resolver{err: databaseFailure},
		testLedger(),
		newBoundary(),
	).Post(context.Background(), testCommand())
	if !errors.Is(err, databaseFailure) {
		t.Fatalf("resolver error=%v want=%v", err, databaseFailure)
	}
	if errors.Is(err, ErrOrganizationNotProvisioned) {
		t.Fatalf("resolver error was collapsed to ORG_NOT_PROVISIONED: %v", err)
	}
}

func TestPostRejectsChangedSnapshotForSameSource(t *testing.T) {
	ledger := testLedger()
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		newBoundary(),
	)
	command := testCommand()
	if _, err := bridge.Post(context.Background(), command); err != nil {
		t.Fatal(err)
	}
	command.SnapshotDigest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	_, err := bridge.Post(context.Background(), command)
	if !errors.Is(err, ErrIdempotencyKeyReused) {
		t.Fatalf("got %v", err)
	}
}

func TestPostingSourceUUIDIncludesSourceType(t *testing.T) {
	sale := PostingSourceUUID("sales_invoice", "shared-id", 1)
	purchase := PostingSourceUUID("purchase_invoice", "shared-id", 1)
	if sale == purchase {
		t.Fatal("SourceType is missing from PostingSourceUUID")
	}
	if sale != PostingSourceUUID("sales_invoice", "shared-id", 1) {
		t.Fatal("PostingSourceUUID is not deterministic")
	}
}

func TestPostRejectsUnbalancedAndInactiveAccounts(t *testing.T) {
	command := testCommand()
	command.Lines[1].Credit = "120.00"
	_, err := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		testLedger(),
		newBoundary(),
	).Post(context.Background(), command)
	if err == nil || !strings.Contains(err.Error(), "UNBALANCED_POSTING") {
		t.Fatalf("got %v", err)
	}
	command = testCommand()
	ledger := testLedger()
	state := newBoundary()
	state.postErr = ErrAccountInactive
	_, err = NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		state,
	).Post(context.Background(), command)
	if !errors.Is(err, ErrAccountInactive) {
		t.Fatalf("got %v", err)
	}
}

func TestPostCreatesDeterministicOpenItemAndListsAccounts(t *testing.T) {
	ledger := testLedger()
	state := newBoundary()
	command := testCommand()
	command.Lines[0].OpenItem = true
	command.Lines[0].PartyRef = "party-1"
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		state,
	)
	result, err := bridge.Post(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.OpenItemIDs) != 1 || len(state.items) != 1 || state.items[0].ID != result.OpenItemIDs[0] {
		t.Fatalf("result=%+v items=%+v", result, state.items)
	}
	duplicate, err := bridge.Post(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	if len(duplicate.OpenItemIDs) != 1 || duplicate.OpenItemIDs[0] != result.OpenItemIDs[0] || len(state.items) != 1 {
		t.Fatalf("duplicate=%+v items=%+v", duplicate, state.items)
	}
	accounts, err := bridge.ListAccounts(context.Background(), "org_a")
	if err != nil {
		t.Fatal(err)
	}
	if accounts[0].NormalSide != "debit" || accounts[1].NormalSide != "credit" {
		t.Fatalf("accounts=%+v", accounts)
	}
}

func TestPeriodsApplicationsReportsAndCommandReceipts(t *testing.T) {
	state := newBoundary()
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		testLedger(),
		state,
	)
	period, err := bridge.CreatePeriod(context.Background(), "org_a", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 12, 31, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	period, err = bridge.TransitionPeriod(context.Background(), "org_a", period.ID, "locked")
	if err != nil || period.Status != "locked" {
		t.Fatalf("period=%+v err=%v", period, err)
	}
	application, err := bridge.ApplyOpenItems(context.Background(), ApplicationCommand{
		CommandID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", OrganizationID: "org_a",
		IdempotencyKey: "application-command-0001", SourceVersion: 1,
		SnapshotDigest: strings.Repeat("a", 64), CorrelationID: "correlation-application",
		DebitOpenItemID:  "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
		CreditOpenItemID: "cccccccc-cccc-4ccc-8ccc-cccccccccccc", Amount: "10.50", Currency: "ARS", AppliedAt: time.Now(),
	})
	if err != nil || application.ID == "" {
		t.Fatalf("application=%+v err=%v", application, err)
	}
	if _, err := bridge.Report(context.Background(), "org_a", "aging_receivables", time.Now()); err != nil {
		t.Fatal(err)
	}
	value := map[string]string{"status": "posted"}
	if err := bridge.RecordCommand(context.Background(), "org_a", "posting", "a-long-idempotency-key", "hash-a", value); err != nil {
		t.Fatal(err)
	}
	var replay map[string]string
	found, err := bridge.ReplayCommand(context.Background(), "org_a", "posting", "a-long-idempotency-key", "hash-a", &replay)
	if err != nil || !found || replay["status"] != "posted" {
		t.Fatalf("found=%v replay=%v err=%v", found, replay, err)
	}
	if _, err := bridge.ReplayCommand(context.Background(), "org_a", "posting", "a-long-idempotency-key", "hash-b", &replay); !errors.Is(err, ErrIdempotencyKeyReused) {
		t.Fatalf("got %v", err)
	}
}

func TestGeneralLedgerReportDefaultsToBoundedPage(t *testing.T) {
	asOf := time.Date(2032, time.June, 30, 0, 0, 0, 0, time.UTC)
	ledger := testLedger()
	for index := 0; index < defaultGeneralLedgerPageSize+1; index++ {
		ledger.entries = append(ledger.entries, JournalEntry{
			ID:        "00000000-0000-0000-0000-000000000001",
			EntryDate: asOf,
			CreatedAt: asOf.Add(time.Duration(index+1) * time.Microsecond),
		})
	}
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		newBoundary(),
	)
	reportValue, err := bridge.Report(context.Background(), "org_a", "general_ledger", asOf)
	if err != nil {
		t.Fatal(err)
	}
	report, ok := reportValue.(GeneralLedgerPage)
	if !ok {
		t.Fatalf("report type=%T", reportValue)
	}
	if len(report.Entries) != defaultGeneralLedgerPageSize || !report.HasMore ||
		report.NextCursor == "" {
		t.Fatalf(
			"entries=%d has_more=%v next_cursor=%q",
			len(report.Entries),
			report.HasMore,
			report.NextCursor,
		)
	}
	if len(ledger.pageRequests) != 1 ||
		ledger.pageRequests[0].Limit != defaultGeneralLedgerPageSize+1 {
		t.Fatalf("page requests=%+v", ledger.pageRequests)
	}
}
