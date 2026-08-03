package pymesaccountingdb

import (
	"context"
	"errors"
	"testing"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
)

func TestTenantRegistryConfigurationErrorIsNotOrganizationAbsence(t *testing.T) {
	_, err := NewTenantRegistry(nil).Resolve(context.Background(), "org_test")
	if err == nil {
		t.Fatal("unconfigured registry resolved an organization")
	}
	if errors.Is(err, ErrOrganizationNotProvisioned) {
		t.Fatalf("configuration error was collapsed to ORG_NOT_PROVISIONED: %v", err)
	}
	if !errors.Is(err, core.ErrServiceUnavailable) {
		t.Fatalf("configuration error=%v want SERVICE_UNAVAILABLE", err)
	}
}
