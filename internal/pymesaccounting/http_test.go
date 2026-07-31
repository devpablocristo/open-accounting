package pymesaccounting

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type authorizer struct{ err error }

func (a authorizer) Authorize(context.Context, string, string, string) error { return a.err }

type provisioner struct{ calls int }

func (p *provisioner) Provision(context.Context, string, string) error { p.calls++; return nil }

func TestHTTPHandlerPostsPrivateCommandAndRequiresMatchingIdentity(t *testing.T) {
	ledger := testLedger()
	bridge := NewBridge(resolver{tenant: Tenant{SchemaName: "tenant_a", TenantID: "a"}}, ledger, nil)
	server := httptest.NewServer(NewHTTPHandler(bridge, authorizer{}, &provisioner{}))
	defer server.Close()
	body := `{"command_id":"cmd-1","organization_id":"org_a","source":{"id":"sale_a","version":1,"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"effective_at":"2026-07-31T00:00:00Z","description":"sale","lines":[{"account_code":"1100","debit":"121","credit":"0","currency":"ARS"},{"account_code":"4100","debit":"0","credit":"121","currency":"ARS"}]}`
	req, err := http.NewRequest(http.MethodPost, server.URL+"/internal/v1/organizations/org_a/posting-commands", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer internal")
	req.Header.Set("Idempotency-Key", "posting-command-0001")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated || ledger.posts != 1 {
		t.Fatalf("status=%d posts=%d", response.StatusCode, ledger.posts)
	}
	unauthorized := httptest.NewServer(NewHTTPHandler(bridge, authorizer{err: context.Canceled}, nil))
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
