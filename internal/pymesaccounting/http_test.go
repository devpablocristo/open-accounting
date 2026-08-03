package pymesaccounting

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type authorizer struct {
	err           error
	correlationID string
}

func (a authorizer) AuthorizeCredential(
	_ context.Context,
	_ string,
	_ string,
	organizationID string,
) (InternalIdentity, error) {
	return InternalIdentity{
		Subject:        "worker:test",
		OrganizationID: organizationID,
		Roles:          []string{"service"},
		RequestID:      "request-test",
		CorrelationID:  a.correlationID,
		TokenID:        "token-test",
	}, a.err
}

type identityAuthorizer struct {
	identity InternalIdentity
	err      error
}

func (a identityAuthorizer) AuthorizeCredential(
	context.Context,
	string,
	string,
	string,
) (InternalIdentity, error) {
	return a.identity, a.err
}

func TestHTTPHandlerPostsPrivateCommandAndRequiresMatchingIdentity(t *testing.T) {
	ledger := testLedger()
	state := newBoundary()
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger, state,
	)
	server := httptest.NewServer(NewHTTPHandler(
		bridge,
		authorizer{correlationID: "correlation-http-1"},
	))
	defer server.Close()
	body := `{"command_id":"cmd-1","organization_id":"org_a","idempotency_key":"posting-command-0001","correlation_id":"correlation-http-1","source_version":1,"snapshot_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source":{"type":"sales_invoice","id":"sale_a","version":1,"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"effective_at":"2026-07-31T00:00:00Z","description":"sale","lines":[{"account_code":"1100","debit":"121","credit":"0","currency":"ARS"},{"account_code":"4100","debit":"0","credit":"121","currency":"ARS"}]}`
	req, err := http.NewRequest(http.MethodPost, server.URL+"/internal/v1/organizations/org_a/posting-commands", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer internal")
	req.Header.Set("Idempotency-Key", "posting-command-0001")
	req.Header.Set("X-Correlation-ID", "correlation-http-1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated || state.posts != 1 {
		t.Fatalf("status=%d posts=%d", response.StatusCode, state.posts)
	}
	provisionRequest, err := http.NewRequest(
		http.MethodPut,
		server.URL+"/internal/v1/organizations/org_a",
		strings.NewReader(`{"organization_id":"org_a","display_name":"Acme"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	provisionResponse, err := http.DefaultClient.Do(provisionRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer provisionResponse.Body.Close()
	if provisionResponse.StatusCode != http.StatusNotFound {
		t.Fatalf("accounting runtime exposes provisioning status=%d", provisionResponse.StatusCode)
	}
	unauthorized := httptest.NewServer(NewHTTPHandler(
		bridge,
		authorizer{err: context.Canceled, correlationID: "correlation-http-1"},
	))
	defer unauthorized.Close()
	bad, err := http.Post(unauthorized.URL+"/internal/v1/organizations/org_a/posting-commands", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Body.Close()
	if bad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status=%d", bad.StatusCode)
	}
}

func TestGeneralLedgerHTTPPaginationContract(t *testing.T) {
	asOf := time.Date(2032, time.June, 30, 0, 0, 0, 0, time.UTC)
	createdAt := time.Date(2032, time.June, 30, 12, 0, 0, 0, time.UTC)
	ledger := testLedger()
	for index := 0; index < 202; index++ {
		ledger.entries = append(ledger.entries, JournalEntry{
			ID:          fmt.Sprintf("00000000-0000-0000-0000-%012d", 202-index),
			TenantID:    "a",
			EntryNumber: fmt.Sprintf("GL-%03d", index+1),
			EntryDate:   asOf,
			CreatedAt:   createdAt.Add(-time.Duration(index) * time.Microsecond),
		})
	}
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		newBoundary(),
	)
	server := httptest.NewServer(NewHTTPHandler(
		bridge,
		authorizer{correlationID: "correlation-report-pagination"},
	))
	t.Cleanup(server.Close)

	type pageResponse struct {
		AsOf       string         `json:"as_of"`
		Entries    []JournalEntry `json:"entries"`
		NextCursor *string        `json:"next_cursor"`
		HasMore    bool           `json:"has_more"`
	}
	requestPage := func(path string) (int, pageResponse) {
		t.Helper()
		request, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer internal")
		request.Header.Set("X-Correlation-ID", "correlation-report-pagination")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var page pageResponse
		if response.StatusCode == http.StatusOK {
			if err := json.NewDecoder(response.Body).Decode(&page); err != nil {
				t.Fatal(err)
			}
		}
		return response.StatusCode, page
	}

	status, firstPage := requestPage(
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30",
	)
	if status != http.StatusOK || firstPage.AsOf != "2032-06-30" ||
		len(firstPage.Entries) != defaultGeneralLedgerPageSize || !firstPage.HasMore ||
		firstPage.NextCursor == nil || *firstPage.NextCursor == "" {
		t.Fatalf("first page status=%d page=%+v", status, firstPage)
	}
	if strings.ContainsAny(*firstPage.NextCursor, "+/=") {
		t.Fatalf("next cursor is not unpadded base64url: %q", *firstPage.NextCursor)
	}
	if len(ledger.pageRequests) != 1 ||
		ledger.pageRequests[0].Limit != defaultGeneralLedgerPageSize+1 ||
		ledger.pageRequests[0].After != nil {
		t.Fatalf("first page request=%+v", ledger.pageRequests)
	}

	status, lastPage := requestPage(
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&limit=200&cursor=" +
			*firstPage.NextCursor,
	)
	if status != http.StatusOK || len(lastPage.Entries) != 2 || lastPage.HasMore ||
		lastPage.NextCursor != nil {
		t.Fatalf("last page status=%d page=%+v", status, lastPage)
	}
	if len(ledger.pageRequests) != 2 || ledger.pageRequests[1].Limit != 201 ||
		ledger.pageRequests[1].After == nil ||
		ledger.pageRequests[1].After.ID != firstPage.Entries[len(firstPage.Entries)-1].ID {
		t.Fatalf("second page request=%+v", ledger.pageRequests)
	}
	seen := make(map[string]struct{}, len(ledger.entries))
	for _, entry := range append(firstPage.Entries, lastPage.Entries...) {
		if _, duplicate := seen[entry.ID]; duplicate {
			t.Fatalf("duplicate journal entry %s", entry.ID)
		}
		seen[entry.ID] = struct{}{}
	}
	if len(seen) != len(ledger.entries) {
		t.Fatalf("read entries=%d want=%d", len(seen), len(ledger.entries))
	}

	status, maxPage := requestPage(
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&limit=500",
	)
	if status != http.StatusOK || len(maxPage.Entries) != len(ledger.entries) || maxPage.HasMore {
		t.Fatalf("max page status=%d page=%+v", status, maxPage)
	}
	if got := ledger.pageRequests[len(ledger.pageRequests)-1].Limit; got != 501 {
		t.Fatalf("max page fetch limit=%d want=501", got)
	}

	for _, path := range []string{
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&limit=0",
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&limit=501",
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&limit=invalid",
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-06-30&cursor=",
		"/internal/v1/organizations/org_a/reports/trial_balance?as_of=2032-06-30&limit=1",
	} {
		status, _ := requestPage(path)
		if status != http.StatusBadRequest {
			t.Fatalf("invalid pagination path=%q status=%d", path, status)
		}
	}
	status, _ = requestPage(
		"/internal/v1/organizations/org_a/reports/general_ledger?as_of=2032-07-01&cursor=" +
			*firstPage.NextCursor,
	)
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("cursor reused with different as_of status=%d", status)
	}
}

func TestAccountingEventCarriesVerifiedUniversalMetadata(t *testing.T) {
	ledger := testLedger()
	state := newBoundary()
	bridge := NewBridge(
		resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}},
		ledger,
		state,
	)
	server := httptest.NewServer(NewHTTPHandler(bridge, identityAuthorizer{
		identity: InternalIdentity{
			Subject:          "worker:pymes-accounting",
			OrganizationID:   "org_a",
			Roles:            []string{"service"},
			RequestID:        "request-http-metadata-1",
			CorrelationID:    "correlation-metadata-1",
			TokenID:          "token-http-metadata-1",
			ActorID:          "user-operator",
			DelegatedActorID: "user-delegated",
		},
	}))
	defer server.Close()
	body := `{"command_id":"cmd-metadata-1","organization_id":"org_a","idempotency_key":"posting-metadata-0001","correlation_id":"correlation-metadata-1","source_version":1,"snapshot_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source":{"type":"sales_invoice","id":"sale_metadata","version":1,"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"effective_at":"2026-07-31T00:00:00Z","description":"sale","lines":[{"account_code":"1100","debit":"121","credit":"0","currency":"ARS"},{"account_code":"4100","debit":"0","credit":"121","currency":"ARS"}]}`
	request, err := http.NewRequest(
		http.MethodPost,
		server.URL+"/internal/v1/organizations/org_a/posting-commands",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer signed")
	request.Header.Set("Idempotency-Key", "posting-metadata-0001")
	request.Header.Set("X-Correlation-ID", "correlation-metadata-1")
	request.Header.Set("X-Request-ID", "request-http-metadata-1")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var event struct {
		RequestID     string `json:"request_id"`
		CorrelationID string `json:"correlation_id"`
		ActorRef      string `json:"actor_ref"`
		WorkloadRef   string `json:"workload_ref"`
		TokenID       string `json:"token_id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusCreated ||
		event.RequestID != "request-http-metadata-1" ||
		event.CorrelationID != "correlation-metadata-1" ||
		event.ActorRef != "user-delegated" ||
		event.WorkloadRef != "worker:pymes-accounting" ||
		event.TokenID != "token-http-metadata-1" {
		t.Fatalf("status=%d event=%+v", response.StatusCode, event)
	}
	if len(state.audits) != 1 ||
		state.audits[0].ActorRef != "user-delegated" ||
		state.audits[0].WorkloadRef != "worker:pymes-accounting" ||
		state.audits[0].RequestID != "request-http-metadata-1" ||
		state.audits[0].CorrelationID != "correlation-metadata-1" ||
		state.audits[0].TokenID != "token-http-metadata-1" {
		t.Fatalf("audit=%+v", state.audits)
	}

	mismatch, err := http.NewRequest(
		http.MethodPost,
		server.URL+"/internal/v1/organizations/org_a/posting-commands",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatal(err)
	}
	mismatch.Header.Set("Authorization", "Bearer signed")
	mismatch.Header.Set("Idempotency-Key", "posting-metadata-0001")
	mismatch.Header.Set("X-Correlation-ID", "correlation-metadata-1")
	mismatch.Header.Set("X-Request-ID", "forged-request")
	mismatchResponse, err := http.DefaultClient.Do(mismatch)
	if err != nil {
		t.Fatal(err)
	}
	defer mismatchResponse.Body.Close()
	if mismatchResponse.StatusCode != http.StatusUnauthorized {
		t.Fatalf("mismatched signed request status=%d", mismatchResponse.StatusCode)
	}

	correlationMismatch, err := http.NewRequest(
		http.MethodPost,
		server.URL+"/internal/v1/organizations/org_a/posting-commands",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatal(err)
	}
	correlationMismatch.Header.Set("Authorization", "Bearer signed")
	correlationMismatch.Header.Set("Idempotency-Key", "posting-metadata-0001")
	correlationMismatch.Header.Set("X-Correlation-ID", "forged-correlation")
	correlationMismatch.Header.Set("X-Request-ID", "request-http-metadata-1")
	correlationResponse, err := http.DefaultClient.Do(correlationMismatch)
	if err != nil {
		t.Fatal(err)
	}
	defer correlationResponse.Body.Close()
	if correlationResponse.StatusCode != http.StatusUnauthorized {
		t.Fatalf("mismatched signed correlation status=%d", correlationResponse.StatusCode)
	}
}

func TestHTTPReplayRepairsCompletedAuditAfterReceiptCrashWindow(t *testing.T) {
	const (
		organizationID = "org_a"
		correlationID  = "correlation-audit-recovery"
		digest         = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	tests := []struct {
		name      string
		path      string
		key       string
		operation string
		commandID string
		body      string
		mutations func(*boundary) int
	}{
		{
			name:      "posting",
			path:      "/internal/v1/organizations/org_a/posting-commands",
			key:       "audit-recovery-posting",
			operation: "posting",
			commandID: "command-audit-posting",
			body: `{"command_id":"command-audit-posting","organization_id":"org_a",` +
				`"idempotency_key":"audit-recovery-posting","correlation_id":"` + correlationID + `",` +
				`"source_version":1,"snapshot_digest":"` + digest + `",` +
				`"source":{"type":"sales_invoice","id":"audit-sale","version":1,"digest":"` + digest + `"},` +
				`"effective_at":"2026-08-01T12:00:00Z","description":"audit sale",` +
				`"lines":[{"account_code":"1100","debit":"10","credit":"0","currency":"ARS"},` +
				`{"account_code":"4100","debit":"0","credit":"10","currency":"ARS"}]}`,
			mutations: func(state *boundary) int { return state.posts },
		},
		{
			name:      "reversal",
			path:      "/internal/v1/organizations/org_a/reversals",
			key:       "audit-recovery-reversal",
			operation: "reversal",
			commandID: "command-audit-reversal",
			body: `{"command_id":"command-audit-reversal","organization_id":"org_a",` +
				`"idempotency_key":"audit-recovery-reversal","correlation_id":"` + correlationID + `",` +
				`"source_version":1,"snapshot_digest":"` + digest + `",` +
				`"original_journal_entry_id":"journal-original",` +
				`"effective_at":"2026-08-01T12:00:00Z","reason":"audit reversal"}`,
			mutations: func(state *boundary) int { return state.reversals },
		},
		{
			name:      "open item application",
			path:      "/internal/v1/organizations/org_a/open-item-applications",
			key:       "audit-recovery-application",
			operation: "open_item_application",
			commandID: "command-audit-application",
			body: `{"command_id":"command-audit-application","organization_id":"org_a",` +
				`"idempotency_key":"audit-recovery-application","correlation_id":"` + correlationID + `",` +
				`"source_version":1,"snapshot_digest":"` + digest + `",` +
				`"debit_open_item_id":"debit-open-item","credit_open_item_id":"credit-open-item",` +
				`"amount":{"amount":"10","currency":"ARS"},"applied_at":"2026-08-01T12:00:00Z"}`,
			mutations: func(state *boundary) int { return state.applications },
		},
		{
			name:      "open item application reversal",
			path:      "/internal/v1/organizations/org_a/open-item-application-reversals",
			key:       "audit-recovery-application-reversal",
			operation: "open_item_application_reversal",
			commandID: "command-audit-application-reversal",
			body: `{"command_id":"command-audit-application-reversal","organization_id":"org_a",` +
				`"idempotency_key":"audit-recovery-application-reversal","correlation_id":"` + correlationID + `",` +
				`"source_version":1,"snapshot_digest":"` + digest + `",` +
				`"application_id":"application-1","reversed_at":"2026-08-01T12:01:00Z",` +
				`"reason":"audit application reversal"}`,
			mutations: func(state *boundary) int { return state.applicationReversals },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := newBoundary()
			state.auditFailures[test.operation+".completed"] = 1
			bridge := NewBridge(
				resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "tenant-a"}},
				testLedger(),
				state,
			)
			firstHandler := NewHTTPHandler(bridge, identityAuthorizer{
				identity: InternalIdentity{
					Subject:        "worker:original",
					OrganizationID: organizationID,
					Roles:          []string{"service"},
					RequestID:      "request-original",
					CorrelationID:  correlationID,
					TokenID:        "token-original",
					ActorID:        "actor-original",
				},
			})
			retryHandler := NewHTTPHandler(bridge, identityAuthorizer{
				identity: InternalIdentity{
					Subject:        "worker:retry",
					OrganizationID: organizationID,
					Roles:          []string{"service"},
					RequestID:      "request-retry",
					CorrelationID:  correlationID,
					TokenID:        "token-retry",
					ActorID:        "actor-retry",
				},
			})

			first := performAccountingRequest(
				t, firstHandler, test.path, test.key, correlationID, test.body,
			)
			if first.Code != http.StatusInternalServerError {
				t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
			}
			second := performAccountingRequest(
				t, retryHandler, test.path, test.key, correlationID, test.body,
			)
			if second.Code != http.StatusOK {
				t.Fatalf("replay status=%d body=%s", second.Code, second.Body.String())
			}
			if got := test.mutations(state); got != 1 {
				t.Fatalf("mutations=%d want=1", got)
			}
			wantCalls := []string{
				test.operation + ".completed",
				test.operation + ".completed",
				test.operation + ".replayed",
			}
			if len(state.auditCalls) != len(wantCalls) {
				t.Fatalf("audit calls=%v want=%v", state.auditCalls, wantCalls)
			}
			for index := range wantCalls {
				if state.auditCalls[index] != wantCalls[index] {
					t.Fatalf("audit calls=%v want=%v", state.auditCalls, wantCalls)
				}
			}
			if len(state.audits) != 2 ||
				state.audits[0].Action != test.operation+".completed" ||
				state.audits[0].ActorRef != "actor-original" ||
				state.audits[0].WorkloadRef != "worker:original" ||
				state.audits[0].RequestID != "request-original" ||
				state.audits[0].TokenID != "token-original" ||
				state.audits[1].Action != test.operation+".replayed" ||
				state.audits[1].ActorRef != "actor-retry" ||
				state.audits[1].WorkloadRef != "worker:retry" ||
				state.audits[1].RequestID != "request-retry" ||
				state.audits[1].TokenID != "token-retry" {
				t.Fatalf("audits=%+v", state.audits)
			}
			receipt := organizationID + ":" + test.operation + ":" + test.key
			if _, found := state.commands[receipt]; !found {
				t.Fatalf("response receipt %q was not committed", receipt)
			}
		})
	}
}

func TestPeriodReplayAuditsUseCurrentVerifiedIdentity(t *testing.T) {
	const (
		organizationID = "org_a"
		correlationID  = "correlation-period-replay"
	)
	tests := []struct {
		name            string
		path            string
		key             string
		operation       string
		action          string
		body            string
		firstStatus     int
		configure       func(*boundary)
		forceAtomicRace func(*boundary)
	}{
		{
			name:        "create",
			path:        "/internal/v1/organizations/org_a/periods",
			key:         "period-create-replay-key",
			operation:   "create_period",
			action:      "period.create.replayed",
			body:        `{"starts_on":"2035-01-01","ends_on":"2035-12-31"}`,
			firstStatus: http.StatusCreated,
			configure:   func(*boundary) {},
			forceAtomicRace: func(state *boundary) {
				state.periodCreateReplayed = true
			},
		},
		{
			name:        "transition",
			path:        "/internal/v1/organizations/org_a/periods/period-1/transitions",
			key:         "period-transition-replay-key",
			operation:   "transition_period:period-1",
			action:      "period.transition.replayed",
			body:        `{"target_status":"soft_closed"}`,
			firstStatus: http.StatusOK,
			configure: func(state *boundary) {
				state.periods = []Period{{
					ID: "period-1", StartsOn: "2035-01-01",
					EndsOn: "2035-12-31", Status: "open",
				}}
			},
			forceAtomicRace: func(state *boundary) {
				state.periodTransitionReplayed = true
			},
		},
	}

	newHandler := func(state *boundary, actor, requestID, tokenID string) http.Handler {
		return NewHTTPHandler(
			NewBridge(
				resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "tenant-a"}},
				testLedger(),
				state,
			),
			identityAuthorizer{identity: InternalIdentity{
				Subject:        "worker:" + actor,
				OrganizationID: organizationID,
				Roles:          []string{"service"},
				RequestID:      requestID,
				CorrelationID:  correlationID,
				TokenID:        tokenID,
				ActorID:        actor,
			}},
		)
	}
	assertReplayAudit := func(t *testing.T, state *boundary, testAction, commandID string) {
		t.Helper()
		if len(state.audits) != 1 {
			t.Fatalf("audits=%+v", state.audits)
		}
		audit := state.audits[0]
		if audit.Action != testAction ||
			audit.CommandID != commandID ||
			audit.ResourceType != "period" ||
			audit.ResourceID != "period-1" ||
			audit.ActorRef != "actor-retry" ||
			audit.WorkloadRef != "worker:actor-retry" ||
			audit.RequestID != "request-retry" ||
			audit.CorrelationID != correlationID ||
			audit.TokenID != "token-retry" ||
			audit.Outcome != "replayed" {
			t.Fatalf("audit=%+v", audit)
		}
	}

	for _, test := range tests {
		t.Run(test.name+"/response receipt replay", func(t *testing.T) {
			state := newBoundary()
			test.configure(state)
			first := performAccountingRequest(
				t,
				newHandler(state, "actor-original", "request-original", "token-original"),
				test.path,
				test.key,
				correlationID,
				test.body,
			)
			if first.Code != test.firstStatus {
				t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
			}
			replay := performAccountingRequest(
				t,
				newHandler(state, "actor-retry", "request-retry", "token-retry"),
				test.path,
				test.key,
				correlationID,
				test.body,
			)
			if replay.Code != http.StatusOK {
				t.Fatalf("replay status=%d body=%s", replay.Code, replay.Body.String())
			}
			assertReplayAudit(
				t,
				state,
				test.action,
				boundaryCommandID(organizationID, test.operation, test.key),
			)
		})

		t.Run(test.name+"/atomic race replay", func(t *testing.T) {
			state := newBoundary()
			test.configure(state)
			test.forceAtomicRace(state)
			response := performAccountingRequest(
				t,
				newHandler(state, "actor-retry", "request-retry", "token-retry"),
				test.path,
				test.key,
				correlationID,
				test.body,
			)
			if response.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
			assertReplayAudit(
				t,
				state,
				test.action,
				boundaryCommandID(organizationID, test.operation, test.key),
			)
		})
	}
}

func TestOpenItemApplicationSameCommandWithNewKeyReturnsHTTP200(t *testing.T) {
	const (
		path          = "/internal/v1/organizations/org_a/open-item-applications"
		correlationID = "correlation-command-replay"
		digest        = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	state := newBoundary()
	handler := NewHTTPHandler(
		NewBridge(
			resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "tenant-a"}},
			testLedger(),
			state,
		),
		authorizer{correlationID: correlationID},
	)
	body := func(key, appliedAt string) string {
		return `{"command_id":"same-application-command","organization_id":"org_a",` +
			`"idempotency_key":"` + key + `","correlation_id":"` + correlationID + `",` +
			`"source_version":1,"snapshot_digest":"` + digest + `",` +
			`"debit_open_item_id":"debit-open-item","credit_open_item_id":"credit-open-item",` +
			`"amount":{"amount":"10","currency":"ARS"},"applied_at":"` + appliedAt + `"}`
	}
	firstKey := "command-replay-first-key"
	first := performAccountingRequest(
		t,
		handler,
		path,
		firstKey,
		correlationID,
		body(firstKey, "2026-08-01T12:00:00.123456Z"),
	)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	secondKey := "command-replay-second-key"
	second := performAccountingRequest(
		t,
		handler,
		path,
		secondKey,
		correlationID,
		body(secondKey, "2026-08-01T12:00:00.123456001Z"),
	)
	if second.Code != http.StatusOK {
		t.Fatalf("same command replay status=%d body=%s", second.Code, second.Body.String())
	}
	if state.applications != 1 {
		t.Fatalf("applications=%d want=1", state.applications)
	}
}

func TestHTTPMapsTenantRegistryAvailabilityFailureTo503(t *testing.T) {
	const (
		key           = "service-unavailable-posting"
		correlationID = "correlation-service-unavailable"
		digest        = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	)
	body := `{"command_id":"command-service-unavailable","organization_id":"org_a",` +
		`"idempotency_key":"` + key + `","correlation_id":"` + correlationID + `",` +
		`"source_version":1,"snapshot_digest":"` + digest + `",` +
		`"source":{"type":"sales_invoice","id":"unavailable-sale","version":1,"digest":"` + digest + `"},` +
		`"effective_at":"2026-08-01T12:00:00Z","description":"unavailable",` +
		`"lines":[{"account_code":"1100","debit":"10","credit":"0","currency":"ARS"},` +
		`{"account_code":"4100","debit":"0","credit":"10","currency":"ARS"}]}`
	handler := NewHTTPHandler(
		NewBridge(resolver{err: ErrServiceUnavailable}, testLedger(), newBoundary()),
		authorizer{correlationID: correlationID},
	)
	response := performAccountingRequest(
		t,
		handler,
		"/internal/v1/organizations/org_a/posting-commands",
		key,
		correlationID,
		body,
	)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var problem struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(response.Body).Decode(&problem); err != nil {
		t.Fatal(err)
	}
	if problem.Code != "SERVICE_UNAVAILABLE" {
		t.Fatalf("problem=%+v", problem)
	}
}

func performAccountingRequest(
	t *testing.T,
	handler http.Handler,
	path string,
	key string,
	correlationID string,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer signed")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	request.Header.Set("X-Correlation-ID", correlationID)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}
