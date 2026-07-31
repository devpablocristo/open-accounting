package pymesaccounting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/HMB-research/open-accounting/internal/accounting"
	"github.com/shopspring/decimal"
)

type resolver struct {
	tenant Tenant
	err    error
}

func (r resolver) Resolve(_ context.Context, _ string) (Tenant, error) { return r.tenant, r.err }

type guard struct{ err error }

func (g guard) AllowPosting(context.Context, Tenant, time.Time) error { return g.err }

type ledger struct {
	accounts []accounting.Account
	entries  map[string]*accounting.JournalEntry
	posts    int
}

func (l *ledger) ListAccounts(context.Context, string, string, bool) ([]accounting.Account, error) {
	return l.accounts, nil
}
func (l *ledger) GetJournalEntryBySource(_ context.Context, _ string, _ string, _ string, sourceID string) (*accounting.JournalEntry, error) {
	entry, ok := l.entries[sourceID]
	if !ok {
		return nil, errors.New("not found")
	}
	return entry, nil
}
func (l *ledger) CreateJournalEntry(_ context.Context, _ string, entry *accounting.JournalEntry) error {
	l.entries[*entry.SourceID] = entry
	return nil
}
func (l *ledger) UpdateJournalEntryStatus(_ context.Context, _ string, _ string, entryID string, status accounting.JournalEntryStatus, _ string, _ ...string) error {
	for _, entry := range l.entries {
		if entry.ID == entryID {
			entry.Status = status
			l.posts++
			return nil
		}
	}
	return errors.New("not found")
}
func (l *ledger) VoidJournalEntry(context.Context, string, string, string, string, string, *accounting.JournalEntry) error {
	return nil
}
func (l *ledger) GetJournalEntryByID(_ context.Context, _ string, _ string, entryID string) (*accounting.JournalEntry, error) {
	for _, entry := range l.entries {
		if entry.ID == entryID {
			return entry, nil
		}
	}
	return nil, errors.New("not found")
}
func (l *ledger) ListJournalEntries(context.Context, string, string, int) ([]accounting.JournalEntry, error) {
	result := make([]accounting.JournalEntry, 0, len(l.entries))
	for _, entry := range l.entries {
		result = append(result, *entry)
	}
	return result, nil
}
func (l *ledger) GetTrialBalance(context.Context, string, string, time.Time) ([]accounting.AccountBalance, error) {
	return nil, nil
}

func testCommand() PostingCommand {
	return PostingCommand{CommandID: "command-1", OrganizationID: "org_a", SourceID: "sale_a", SourceVersion: 1, SnapshotDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", EffectiveAt: time.Date(2026, 7, 31, 0, 0, 0, 0, time.UTC), Description: "Sale", Lines: []MoneyLine{{AccountCode: "1100", Debit: "121.00", Credit: "0", Currency: "ARS"}, {AccountCode: "4100", Debit: "0", Credit: "121.00", Currency: "ARS"}}}
}
func testLedger() *ledger {
	return &ledger{accounts: []accounting.Account{{ID: "cash", Code: "1100", Name: "Cash", AccountType: accounting.AccountTypeAsset, IsActive: true}, {ID: "revenue", Code: "4100", Name: "Revenue", AccountType: accounting.AccountTypeRevenue, IsActive: true}}, entries: map[string]*accounting.JournalEntry{}}
}

type boundary struct {
	commands map[string]json.RawMessage
	hashes   map[string]string
	periods  []Period
	items    []OpenItem
}

func newBoundary() *boundary {
	return &boundary{commands: map[string]json.RawMessage{}, hashes: map[string]string{}}
}
func (*boundary) Ping(context.Context) error                            { return nil }
func (*boundary) AllowPosting(context.Context, Tenant, time.Time) error { return nil }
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
func (b *boundary) CreateOpenItems(_ context.Context, _ Tenant, items []OpenItem) error {
	b.items = append(b.items, items...)
	return nil
}
func (*boundary) ApplyOpenItems(_ context.Context, _ Tenant, commandID, debitID, creditID string, amount decimal.Decimal, currency string, appliedAt time.Time) (OpenItemApplication, error) {
	return OpenItemApplication{ID: "application-1", CommandID: commandID, DebitOpenItemID: debitID, CreditOpenItemID: creditID, Amount: amount, Currency: currency, AppliedAt: appliedAt}, nil
}
func (*boundary) ReverseOpenItemApplication(_ context.Context, _ Tenant, commandID, applicationID string, reversedAt time.Time) (OpenItemApplication, error) {
	return OpenItemApplication{ID: applicationID, CommandID: commandID, ReversedAt: &reversedAt}, nil
}
func (*boundary) ReverseJournalOpenItems(context.Context, Tenant, string, string, string, time.Time) ([]string, error) {
	return nil, nil
}
func (*boundary) Aging(context.Context, Tenant, string, time.Time) (map[string]any, error) {
	return map[string]any{"items": []any{}}, nil
}

func TestPostUsesExistingAccountingCoreAndIsIdempotent(t *testing.T) {
	ledger := testLedger()
	bridge := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_acme", TenantID: "tenant-1", ActorID: "worker"}}, ledger, nil)
	result, err := bridge.Post(context.Background(), testCommand())
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != "posted" || ledger.posts != 1 {
		t.Fatalf("result=%+v posts=%d", result, ledger.posts)
	}
	duplicate, err := bridge.Post(context.Background(), testCommand())
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.Status != "duplicate" || duplicate.JournalEntryID != result.JournalEntryID || ledger.posts != 1 {
		t.Fatalf("duplicate=%+v posts=%d", duplicate, ledger.posts)
	}
}

func TestPostRejectsUnprovisionedOrganizationAndLockedPeriod(t *testing.T) {
	command := testCommand()
	ledger := testLedger()
	_, err := NewBridge(resolver{err: errors.New("missing")}, ledger, nil).Post(context.Background(), command)
	if !errors.Is(err, ErrOrganizationNotProvisioned) {
		t.Fatalf("got %v", err)
	}
	_, err = NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, ledger, guard{err: fmt.Errorf("closed")}).Post(context.Background(), command)
	if !errors.Is(err, ErrPeriodLocked) {
		t.Fatalf("got %v", err)
	}
}

func TestPostRejectsChangedSnapshotForSameSource(t *testing.T) {
	ledger := testLedger()
	bridge := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, ledger, nil)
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

func TestPostRejectsUnbalancedAndInactiveAccounts(t *testing.T) {
	command := testCommand()
	command.Lines[1].Credit = "120.00"
	_, err := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, testLedger(), nil).Post(context.Background(), command)
	if err == nil || !strings.Contains(err.Error(), "UNBALANCED_POSTING") {
		t.Fatalf("got %v", err)
	}
	command = testCommand()
	ledger := testLedger()
	ledger.accounts[1].IsActive = false
	_, err = NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, ledger, nil).Post(context.Background(), command)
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
	bridge := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, ledger, nil, state)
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
	bridge := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, testLedger(), nil, state)
	period, err := bridge.CreatePeriod(context.Background(), "org_a", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 12, 31, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	period, err = bridge.TransitionPeriod(context.Background(), "org_a", period.ID, "locked")
	if err != nil || period.Status != "locked" {
		t.Fatalf("period=%+v err=%v", period, err)
	}
	application, err := bridge.ApplyOpenItems(context.Background(), ApplicationCommand{
		CommandID: "cmd-a", OrganizationID: "org_a", DebitOpenItemID: "debit",
		CreditOpenItemID: "credit", Amount: "10.50", Currency: "ARS", AppliedAt: time.Now(),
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
