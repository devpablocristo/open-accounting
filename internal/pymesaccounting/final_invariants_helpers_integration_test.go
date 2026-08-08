//go:build integration

package pymesaccounting_test

import (
	"strings"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
)

func finalPostOpenItem(
	t *testing.T,
	fixture atomicPostingFixture,
	sourceID string,
	accountCode string,
	kind string,
	partyRef string,
	amount string,
	effectiveAt time.Time,
) pymesaccounting.PostingResult {
	t.Helper()
	var lines []pymesaccounting.MoneyLine
	switch kind {
	case "debit":
		lines = []pymesaccounting.MoneyLine{
			{
				AccountCode: accountCode,
				Debit:       amount,
				Credit:      "0",
				Currency:    "ARS",
				OpenItem:    true,
				PartyRef:    partyRef,
			},
			{AccountCode: "4100", Debit: "0", Credit: amount, Currency: "ARS"},
		}
	case "credit":
		counterpart := "1100"
		if accountCode == counterpart {
			counterpart = "1200"
		}
		lines = []pymesaccounting.MoneyLine{
			{AccountCode: counterpart, Debit: amount, Credit: "0", Currency: "ARS"},
			{
				AccountCode: accountCode,
				Debit:       "0",
				Credit:      amount,
				Currency:    "ARS",
				OpenItem:    true,
				PartyRef:    partyRef,
			},
		}
	default:
		t.Fatalf("unsupported open-item kind %q", kind)
	}
	correlationID := "correlation:final-invariants:" + sourceID
	command := pymesaccounting.PostingCommand{
		CommandID:       uuid.NewString(),
		OrganizationID:  fixture.orgID,
		IdempotencyKey:  "final-invariants:" + sourceID,
		IdempotencyHash: strings.Repeat("1", 64),
		SourceType:      "final_invariant_" + kind,
		SourceID:        sourceID,
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("2", 64),
		EffectiveAt:     effectiveAt.UTC(),
		Description:     "Final accounting invariant fixture",
		CorrelationID:   correlationID,
		Audit:           integrationAuditMetadata(correlationID),
		Lines:           lines,
	}
	result, err := fixture.bridge.Post(fixture.ctx, command)
	if err != nil {
		t.Fatalf("post %s open item %s: %v", kind, sourceID, err)
	}
	if result.Status != "posted" || len(result.OpenItemIDs) != 1 {
		t.Fatalf("post %s open item %s returned %+v", kind, sourceID, result)
	}
	return result
}

func finalApplicationCommand(
	fixture atomicPostingFixture,
	commandID string,
	idempotencyKey string,
	debitOpenItemID string,
	creditOpenItemID string,
	amount string,
	appliedAt time.Time,
) pymesaccounting.ApplicationCommand {
	correlationID := "correlation:" + idempotencyKey
	return pymesaccounting.ApplicationCommand{
		CommandID:        commandID,
		OrganizationID:   fixture.orgID,
		IdempotencyKey:   idempotencyKey,
		IdempotencyHash:  strings.Repeat("3", 64),
		SourceVersion:    1,
		SnapshotDigest:   strings.Repeat("4", 64),
		DebitOpenItemID:  debitOpenItemID,
		CreditOpenItemID: creditOpenItemID,
		Amount:           amount,
		Currency:         "ARS",
		AppliedAt:        appliedAt.UTC(),
		CorrelationID:    correlationID,
		Audit:            integrationAuditMetadata(correlationID),
	}
}

func finalApplicationReversalCommand(
	fixture atomicPostingFixture,
	applicationID string,
	suffix string,
	reversedAt time.Time,
) pymesaccounting.ApplicationReversalCommand {
	correlationID := "correlation:final-application-reversal:" + suffix
	return pymesaccounting.ApplicationReversalCommand{
		CommandID:       uuid.NewString(),
		OrganizationID:  fixture.orgID,
		IdempotencyKey:  "final-application-reversal:" + suffix,
		IdempotencyHash: strings.Repeat("5", 64),
		SourceVersion:   1,
		SnapshotDigest:  strings.Repeat("6", 64),
		ApplicationID:   applicationID,
		ReversedAt:      reversedAt.UTC(),
		Reason:          "Final invariant application reversal",
		CorrelationID:   correlationID,
		Audit:           integrationAuditMetadata(correlationID),
	}
}

func finalJournalReversalCommand(
	fixture atomicPostingFixture,
	journalEntryID string,
	suffix string,
	effectiveAt time.Time,
) pymesaccounting.ReversalCommand {
	correlationID := "correlation:final-journal-reversal:" + suffix
	return pymesaccounting.ReversalCommand{
		CommandID:              uuid.NewString(),
		OrganizationID:         fixture.orgID,
		IdempotencyKey:         "final-journal-reversal:" + suffix,
		IdempotencyHash:        strings.Repeat("7", 64),
		SourceVersion:          1,
		SnapshotDigest:         strings.Repeat("8", 64),
		OriginalJournalEntryID: journalEntryID,
		EffectiveAt:            effectiveAt.UTC(),
		Reason:                 "Final invariant journal reversal",
		CorrelationID:          correlationID,
		Audit:                  integrationAuditMetadata(correlationID),
	}
}
