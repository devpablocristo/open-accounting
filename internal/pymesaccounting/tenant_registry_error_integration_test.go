//go:build integration

package pymesaccounting_test

import (
	"context"
	"errors"
	"os"
	"testing"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestTenantRegistryPreservesDatabaseFailure(t *testing.T) {
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_TEST_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		t.Fatal("ACCOUNTING_DATABASE_TEST_URL or DATABASE_URL is required")
	}
	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	registry := pymesaccountingdb.NewTenantRegistry(pool)
	pool.Close()

	_, err = registry.Resolve(context.Background(), "org_database_failure")
	if err == nil {
		t.Fatal("closed database pool resolved an organization")
	}
	if errors.Is(err, pymesaccounting.ErrOrganizationNotProvisioned) {
		t.Fatalf("database failure was collapsed to ORG_NOT_PROVISIONED: %v", err)
	}
	if !errors.Is(err, pymesaccounting.ErrServiceUnavailable) {
		t.Fatalf("database failure=%v want SERVICE_UNAVAILABLE", err)
	}
}
