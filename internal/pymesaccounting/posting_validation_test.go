package pymesaccounting

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func postingValidationCommand() PostingCommand {
	return PostingCommand{
		CommandID:       "7d811a20-6b1a-4fa5-8510-6aa2471b15a4",
		OrganizationID:  "org_fx",
		IdempotencyKey:  "posting-validation-0001",
		IdempotencyHash: strings.Repeat("f", 64),
		CorrelationID:   "correlation-validation-1",
		Audit:           testAuditMetadata("correlation-validation-1"),
		SourceType:      "sales_invoice",
		SourceID:        "sale_fx",
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("a", 64),
		EffectiveAt:     time.Date(2026, 7, 31, 0, 0, 0, 0, time.UTC),
		Description:     "USD invoice",
		ExchangeRate:    "1250.123457",
		Lines: []MoneyLine{
			{
				AccountCode: "1200", Debit: "121.01", Credit: "0", Currency: "USD",
				FunctionalAmount: "151277.44",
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

func TestNormalizePostingCommandPreservesExplicitFXResidual(t *testing.T) {
	normalized, err := NormalizePostingCommand(postingValidationCommand())
	if err != nil {
		t.Fatal(err)
	}
	if normalized.Currency != "USD" ||
		!normalized.ExchangeRate.Equal(decimal.RequireFromString("1250.123457")) ||
		!normalized.Lines[0].BaseDebit.Equal(decimal.RequireFromString("151277.44")) ||
		!normalized.Lines[1].BaseCredit.Equal(decimal.RequireFromString("125024.85")) ||
		!normalized.Lines[2].BaseCredit.Equal(decimal.RequireFromString("26252.59")) {
		t.Fatalf("normalized=%+v", normalized)
	}
}

func TestNormalizePostingCommandKeepsLegacyARSExact(t *testing.T) {
	command := postingValidationCommand()
	command.ExchangeRate = ""
	command.Lines = []MoneyLine{
		{AccountCode: "1200", Debit: "121.00", Credit: "0", Currency: "ARS"},
		{AccountCode: "4100", Debit: "0", Credit: "121.00", Currency: "ARS"},
	}
	normalized, err := NormalizePostingCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if !normalized.ExchangeRate.Equal(decimal.NewFromInt(1)) ||
		!normalized.Lines[0].BaseDebit.Equal(decimal.RequireFromString("121.00")) ||
		!normalized.Lines[1].BaseCredit.Equal(decimal.RequireFromString("121.00")) {
		t.Fatalf("normalized=%+v", normalized)
	}
}

func TestNormalizePostingCommandRejectsImplicitOrUnbalancedFX(t *testing.T) {
	tests := []struct {
		name       string
		mutate     func(*PostingCommand)
		unbalanced bool
	}{
		{
			name: "missing exchange rate",
			mutate: func(command *PostingCommand) {
				command.ExchangeRate = ""
			},
		},
		{
			name: "missing functional amount",
			mutate: func(command *PostingCommand) {
				command.Lines[1].FunctionalAmount = ""
			},
		},
		{
			name: "transaction imbalance",
			mutate: func(command *PostingCommand) {
				command.Lines[1].Credit = "100.00"
				command.Lines[1].FunctionalAmount = "125012.35"
			},
			unbalanced: true,
		},
		{
			name: "functional imbalance",
			mutate: func(command *PostingCommand) {
				command.Lines[1].FunctionalAmount = "125024.84"
			},
			unbalanced: true,
		},
		{
			name: "functional amount unrelated to rate",
			mutate: func(command *PostingCommand) {
				command.Lines[0].FunctionalAmount = "151277.42"
			},
		},
		{
			name: "database scale would round",
			mutate: func(command *PostingCommand) {
				command.Lines[0].Debit = "121.010000001"
			},
		},
		{
			name: "mixed currencies",
			mutate: func(command *PostingCommand) {
				command.Lines[2].Currency = "EUR"
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command := postingValidationCommand()
			test.mutate(&command)
			_, err := NormalizePostingCommand(command)
			if err == nil {
				t.Fatal("invalid command accepted")
			}
			if test.unbalanced && !errors.Is(err, ErrUnbalancedPosting) {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestNormalizePostingCommandValidatesCreditDebitNoteLinks(t *testing.T) {
	command := postingValidationCommand()
	command.SourceType = "sales_credit_note"
	if _, err := NormalizePostingCommand(command); err == nil {
		t.Fatal("credit note without original link accepted")
	}

	command.RelatedSource = &SourceReference{
		Type: "sales_invoice", ID: "sale_original", Version: 1,
		Digest: strings.Repeat("b", 64),
	}
	command.OriginalJournalEntryID = "5db8ddbe-23de-4d84-bca4-e96c36d3ac9f"
	if _, err := NormalizePostingCommand(command); err != nil {
		t.Fatalf("linked credit note rejected: %v", err)
	}

	command.OriginalJournalEntryID = "not-a-uuid"
	if _, err := NormalizePostingCommand(command); err == nil {
		t.Fatal("invalid journal link accepted")
	}
}
