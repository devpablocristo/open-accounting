package pymesaccounting

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type capturingAtomicBoundary struct {
	*boundary
	command PostingCommand
}

func (capture *capturingAtomicBoundary) PostAtomic(
	_ context.Context,
	_ Tenant,
	command PostingCommand,
) (PostingResult, error) {
	capture.command = command
	return PostingResult{
		JournalEntryID: "8d871d1e-aa94-457a-8c2e-e9fb9b465a8d",
		Status:         "posted",
	}, nil
}

func TestHTTPHandlerParsesFXAndOriginalPostingLinks(t *testing.T) {
	capture := &capturingAtomicBoundary{boundary: newBoundary()}
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		testLedger(),
		capture,
	)
	server := httptest.NewServer(NewHTTPHandler(
		bridge,
		authorizer{correlationID: "correlation-fx-credit-note-1"},
	))
	defer server.Close()

	body := `{
		"command_id":"4d154a36-129f-4171-a8be-c625b36f49e9",
		"organization_id":"org_a",
		"idempotency_key":"fx-credit-note-1",
		"correlation_id":"correlation-fx-credit-note-1",
		"source_version":1,
		"snapshot_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"source":{
			"type":"sales_credit_note",
			"id":"note_a",
			"version":1,
			"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		},
		"related_source":{
			"type":"sales_invoice",
			"id":"sale_a",
			"version":1,
			"digest":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		},
		"original_journal_entry_id":"0fc8eced-91b0-4887-bd1c-ddbb98520320",
		"effective_at":"2026-07-31T00:00:00Z",
		"description":"USD credit note",
		"exchange_rate":"1250.123457",
		"lines":[
			{"account_code":"4100","debit":"100.01","credit":"0","currency":"USD","functional_amount":"125024.85"},
			{"account_code":"2200","debit":"21.00","credit":"0","currency":"USD","functional_amount":"26252.59"},
			{"account_code":"1200","debit":"0","credit":"121.01","currency":"USD","functional_amount":"151277.44"}
		]
	}`
	request, err := http.NewRequest(
		http.MethodPost,
		server.URL+"/internal/v1/organizations/org_a/posting-commands",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer internal")
	request.Header.Set("Idempotency-Key", "fx-credit-note-1")
	request.Header.Set("X-Correlation-ID", "correlation-fx-credit-note-1")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("status=%d", response.StatusCode)
	}

	command := capture.command
	if command.ExchangeRate != "1250.123457" ||
		command.OriginalJournalEntryID != "0fc8eced-91b0-4887-bd1c-ddbb98520320" ||
		command.RelatedSource == nil || command.RelatedSource.ID != "sale_a" ||
		len(command.Lines) != 3 || command.Lines[0].FunctionalAmount != "125024.85" {
		t.Fatalf("command=%+v", command)
	}
}
