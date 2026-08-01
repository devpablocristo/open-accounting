package pymesaccounting

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
