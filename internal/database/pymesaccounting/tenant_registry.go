package pymesaccountingdb

import (
	"context"
	"errors"
	"fmt"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrOrganizationNotProvisioned = core.ErrOrganizationNotProvisioned
	ErrPeriodLocked               = core.ErrPeriodLocked
)

// TenantRegistry is the sole adapter from a Pymes organization to Open
// Accounting's schema-per-tenant storage. It never falls back to tenant_{id}:
// an organization must first be provisioned through the private endpoint.
type TenantRegistry struct {
	pool *pgxpool.Pool
}

var _ core.TenantResolver = (*TenantRegistry)(nil)

// NewTenantRegistry constructs the runtime-only organization registry.
func NewTenantRegistry(pool *pgxpool.Pool) *TenantRegistry {
	return &TenantRegistry{pool: pool}
}

func (r *TenantRegistry) Resolve(ctx context.Context, organizationID string) (Tenant, error) {
	tenantID, schemaName, _, active, err := r.lookup(ctx, organizationID)
	if err != nil {
		return Tenant{}, err
	}
	if !active {
		return Tenant{}, ErrOrganizationNotProvisioned
	}
	return Tenant{SchemaName: schemaName, TenantID: tenantID, ActorID: serviceActorID()}, nil
}

func (r *TenantRegistry) lookup(ctx context.Context, organizationID string) (tenantID, schemaName, displayName string, active bool, err error) {
	if r == nil || r.pool == nil {
		return "", "", "", false, fmt.Errorf(
			"%w: accounting tenant registry not configured",
			core.ErrServiceUnavailable,
		)
	}
	err = r.pool.QueryRow(ctx, `
		SELECT tenant_id::text, schema_name, display_name, is_active
		FROM public.pymes_accounting_organizations
		WHERE organization_id = $1`, organizationID).Scan(&tenantID, &schemaName, &displayName, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrOrganizationNotProvisioned
	} else if err != nil {
		err = fmt.Errorf(
			"%w: resolve accounting organization: %w",
			core.ErrServiceUnavailable,
			err,
		)
	}
	return
}

func serviceActorID() string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:accounting-worker")).String()
}
