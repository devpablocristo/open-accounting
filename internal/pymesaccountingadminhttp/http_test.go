package pymesaccountingadminhttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	pymesaccountingadmin "github.com/HMB-research/open-accounting/internal/database/pymesaccountingadmin"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting/identity"
)

type fakeProvisioner struct {
	pingErr error
	result  pymesaccountingadmin.Result
	err     error
	calls   int
	command pymesaccountingadmin.ProvisionCommand
}

func (p *fakeProvisioner) Ping(context.Context) error {
	return p.pingErr
}

func (p *fakeProvisioner) ProvisionOrganization(
	_ context.Context,
	command pymesaccountingadmin.ProvisionCommand,
) (pymesaccountingadmin.Result, error) {
	p.calls++
	p.command = command
	return p.result, p.err
}

type fakeCredentialAuthorizer struct {
	identity identity.InternalIdentity
	err      error
	audience string
	orgID    string
}

func (a *fakeCredentialAuthorizer) AuthorizeCredential(
	_ context.Context,
	_ string,
	audience string,
	organizationID string,
) (identity.InternalIdentity, error) {
	a.audience = audience
	a.orgID = organizationID
	return a.identity, a.err
}

func TestProvisionOrganizationValidatesIdentityMetadataAndReplay(t *testing.T) {
	provisioner := &fakeProvisioner{
		result: pymesaccountingadmin.Result{Status: "ready"},
	}
	authorizer := &fakeCredentialAuthorizer{identity: identity.InternalIdentity{
		Subject:          "worker:pymes-provision-org",
		OrganizationID:   "org_acme",
		RequestID:        "request-provision-1",
		CorrelationID:    "correlation-provision-1",
		TokenID:          "token-provision-1",
		ActorID:          "user-provisioner",
		DelegatedActorID: "user-delegated-provisioner",
	}}
	server := httptest.NewServer(NewHandler(provisioner, authorizer))
	defer server.Close()

	body := `{"organization_id":"org_acme","display_name":"Acme"}`
	sum := sha256.Sum256([]byte(body))
	request := newProvisionRequest(t, server.URL, body, hex.EncodeToString(sum[:]))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var responseBody map[string]any
	if err := json.NewDecoder(response.Body).Decode(&responseBody); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("status=%d", response.StatusCode)
	}
	if len(responseBody) != 2 ||
		responseBody["organization_id"] != "org_acme" ||
		responseBody["status"] != "ready" {
		t.Fatalf("response=%v", responseBody)
	}
	if provisioner.calls != 1 ||
		provisioner.command.OrganizationID != "org_acme" ||
		provisioner.command.DisplayName != "Acme" ||
		provisioner.command.ActorRef != "user-delegated-provisioner" ||
		provisioner.command.WorkloadRef != "worker:pymes-provision-org" ||
		provisioner.command.RequestID != "request-provision-1" ||
		provisioner.command.CorrelationID != "correlation-provision-1" ||
		provisioner.command.TokenID != "token-provision-1" {
		t.Fatalf("command=%+v calls=%d", provisioner.command, provisioner.calls)
	}
	if authorizer.audience != "accounting-provisioning" || authorizer.orgID != "org_acme" {
		t.Fatalf("audience=%q organization=%q", authorizer.audience, authorizer.orgID)
	}

	provisioner.result.Replayed = true
	replay := newProvisionRequest(t, server.URL, body, hex.EncodeToString(sum[:]))
	replayResponse, err := http.DefaultClient.Do(replay)
	if err != nil {
		t.Fatal(err)
	}
	replayResponse.Body.Close()
	if replayResponse.StatusCode != http.StatusOK || provisioner.calls != 2 {
		t.Fatalf("status=%d calls=%d", replayResponse.StatusCode, provisioner.calls)
	}
}

func TestProvisionOrganizationFailsClosed(t *testing.T) {
	validBody := `{"organization_id":"org_acme","display_name":"Acme"}`
	sum := sha256.Sum256([]byte(validBody))
	validHash := hex.EncodeToString(sum[:])
	tests := []struct {
		name       string
		authorizer *fakeCredentialAuthorizer
		provision  *fakeProvisioner
		mutate     func(*http.Request)
		wantStatus int
	}{
		{
			name:       "invalid signed identity",
			authorizer: &fakeCredentialAuthorizer{err: errors.New("invalid")},
			provision:  &fakeProvisioner{},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "request id differs from signed claim",
			authorizer: &fakeCredentialAuthorizer{identity: identity.InternalIdentity{
				Subject: "worker", OrganizationID: "org_acme",
				RequestID: "other-request", CorrelationID: "correlation-provision-1",
				TokenID: "token-provision-1",
			}},
			provision:  &fakeProvisioner{},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "correlation id differs from signed claim",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{},
			mutate: func(request *http.Request) {
				request.Header.Set("X-Correlation-ID", "forged-correlation")
			},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "payload digest differs",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{},
			mutate: func(request *http.Request) {
				request.Header.Set("X-Payload-Digest", strings.Repeat("a", 64))
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "request body exceeds limit",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{},
			mutate: func(request *http.Request) {
				oversized := validBody + strings.Repeat(" ", maxRequestBody)
				request.Body = io.NopCloser(strings.NewReader(oversized))
				request.ContentLength = int64(len(oversized))
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "idempotency conflict",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{err: pymesaccountingadmin.ErrIdempotencyKeyReused},
			wantStatus: http.StatusConflict,
		},
		{
			name:       "mapping conflict",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{err: pymesaccountingadmin.ErrMappingConflict},
			wantStatus: http.StatusConflict,
		},
		{
			name:       "database unavailable",
			authorizer: validAdminAuthorizer(),
			provision:  &fakeProvisioner{err: context.DeadlineExceeded},
			wantStatus: http.StatusServiceUnavailable,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(NewHandler(test.provision, test.authorizer))
			defer server.Close()
			request := newProvisionRequest(t, server.URL, validBody, validHash)
			if test.mutate != nil {
				test.mutate(request)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != test.wantStatus {
				t.Fatalf("status=%d want=%d", response.StatusCode, test.wantStatus)
			}
			if test.wantStatus != http.StatusConflict &&
				test.wantStatus != http.StatusServiceUnavailable &&
				test.provision.calls != 0 {
				t.Fatalf("provision calls=%d", test.provision.calls)
			}
		})
	}
}

func TestAdministrativeHealthAndReadiness(t *testing.T) {
	provisioner := &fakeProvisioner{}
	handler := NewHandler(provisioner, validAdminAuthorizer())

	health := httptest.NewRecorder()
	handler.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health=%d", health.Code)
	}
	ready := httptest.NewRecorder()
	handler.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusOK {
		t.Fatalf("ready=%d", ready.Code)
	}
	provisioner.pingErr = context.DeadlineExceeded
	notReady := httptest.NewRecorder()
	handler.ServeHTTP(notReady, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if notReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("not ready=%d", notReady.Code)
	}
}

func newProvisionRequest(t *testing.T, serverURL, body, payloadHash string) *http.Request {
	t.Helper()
	request, err := http.NewRequest(
		http.MethodPut,
		serverURL+"/internal/v1/organizations/org_acme",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer signed-internal")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "organization-provision-0001")
	request.Header.Set("X-Payload-Digest", payloadHash)
	request.Header.Set("X-Request-ID", "request-provision-1")
	request.Header.Set("X-Correlation-ID", "correlation-provision-1")
	return request
}

func validAdminAuthorizer() *fakeCredentialAuthorizer {
	return &fakeCredentialAuthorizer{identity: identity.InternalIdentity{
		Subject:        "worker:pymes-provision-org",
		OrganizationID: "org_acme",
		RequestID:      "request-provision-1",
		CorrelationID:  "correlation-provision-1",
		TokenID:        "token-provision-1",
	}}
}
