package pymesaccountingdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	core "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/HMB-research/open-accounting/internal/tenant"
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
	repo     tenant.Repository
	pool     *pgxpool.Pool
	boundary TenantBoundaryProvisioner
}

type TenantBoundaryProvisioner interface {
	EnsureTenant(context.Context, Tenant) error
}

func NewTenantRegistry(pool *pgxpool.Pool, boundary ...TenantBoundaryProvisioner) *TenantRegistry {
	registry := &TenantRegistry{repo: tenant.NewRepository(pool), pool: pool}
	if len(boundary) > 0 {
		registry.boundary = boundary[0]
	}
	return registry
}

func (r *TenantRegistry) Resolve(ctx context.Context, organizationID string) (Tenant, error) {
	tenantID, schemaName, _, err := r.lookup(ctx, organizationID)
	if err != nil {
		return Tenant{}, ErrOrganizationNotProvisioned
	}
	value, err := r.repo.GetTenant(ctx, tenantID)
	if err != nil || value == nil || !value.IsActive {
		return Tenant{}, ErrOrganizationNotProvisioned
	}
	if value.SchemaName != schemaName {
		return Tenant{}, ErrOrganizationNotProvisioned
	}
	return Tenant{SchemaName: schemaName, TenantID: tenantID, ActorID: serviceActorID()}, nil
}

func (r *TenantRegistry) Provision(ctx context.Context, organizationID, displayName string) error {
	if strings.TrimSpace(organizationID) == "" || strings.TrimSpace(displayName) == "" {
		return fmt.Errorf("organization identity is required")
	}
	if tenantID, schemaName, _, err := r.lookup(ctx, organizationID); err == nil {
		current, getErr := r.repo.GetTenant(ctx, tenantID)
		if getErr != nil || current == nil || current.SchemaName != schemaName {
			return ErrOrganizationNotProvisioned
		}
		if r.boundary == nil {
			return nil
		}
		return r.boundary.EnsureTenant(ctx, Tenant{SchemaName: schemaName, TenantID: tenantID, ActorID: serviceActorID()})
	}
	settings := tenant.DefaultSettings()
	settings.DefaultCurrency, settings.CountryCode, settings.Timezone = "ARS", "AR", "America/Argentina/Buenos_Aires"
	// The Open Accounting tenant UUID and schema are internal identities. The
	// Clerk/Pymes organization ID is retained only in the explicit mapping.
	slug := schemaSlug(organizationID)
	tenantID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:accounting:"+organizationID)).String()
	schemaName := "tenant_pymes_" + strings.ReplaceAll(tenantID, "-", "")
	value := &tenant.Tenant{ID: tenantID, Name: displayName, Slug: slug, SchemaName: schemaName, Settings: settings, IsActive: true, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	if current, err := r.repo.GetTenant(ctx, tenantID); err != nil || current == nil {
		if err := r.repo.CreateTenant(ctx, value, mustJSON(settings), ""); err != nil {
			return err
		}
	} else if current.SchemaName != schemaName {
		return fmt.Errorf("tenant identity collision")
	}
	if _, err := r.pool.Exec(ctx, `
		INSERT INTO public.pymes_accounting_organizations
			(organization_id, tenant_id, schema_name, display_name)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (organization_id) DO NOTHING`,
		organizationID, tenantID, schemaName, displayName); err != nil {
		return err
	}
	mappedTenantID, mappedSchema, _, err := r.lookup(ctx, organizationID)
	if err != nil || mappedTenantID != tenantID || mappedSchema != schemaName {
		return fmt.Errorf("organization mapping conflict")
	}
	if r.boundary == nil {
		return nil
	}
	return r.boundary.EnsureTenant(ctx, Tenant{SchemaName: schemaName, TenantID: tenantID, ActorID: serviceActorID()})
}

func (r *TenantRegistry) lookup(ctx context.Context, organizationID string) (tenantID, schemaName, displayName string, err error) {
	if r == nil || r.pool == nil {
		return "", "", "", ErrOrganizationNotProvisioned
	}
	err = r.pool.QueryRow(ctx, `
		SELECT tenant_id::text, schema_name, display_name
		FROM public.pymes_accounting_organizations
		WHERE organization_id = $1`, organizationID).Scan(&tenantID, &schemaName, &displayName)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrOrganizationNotProvisioned
	}
	return
}

func (r *TenantRegistry) AllowPosting(ctx context.Context, tenantValue Tenant, effectiveAt time.Time) error {
	current, err := r.repo.GetTenant(ctx, tenantValue.TenantID)
	if err != nil || current == nil || current.Settings.PeriodLockDate == nil {
		return err
	}
	lockedThrough, err := time.Parse("2006-01-02", *current.Settings.PeriodLockDate)
	if err != nil {
		return fmt.Errorf("invalid period lock date")
	}
	if !effectiveAt.After(lockedThrough.Add(24*time.Hour - time.Nanosecond)) {
		return ErrPeriodLocked
	}
	return nil
}

func schemaSlug(organizationID string) string {
	value := strings.ToLower(organizationID)
	value = strings.NewReplacer("_", "-", "/", "-", ".", "-").Replace(value)
	if len(value) < 3 {
		value += "-org"
	}
	suffix := strings.ReplaceAll(uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:slug:"+organizationID)).String(), "-", "")[:8]
	if len(value) > 41 {
		value = value[:41]
	}
	return strings.Trim(value, "-") + "-" + suffix
}

func serviceActorID() string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("pymes-v3:accounting-worker")).String()
}

func mustJSON(settings tenant.TenantSettings) []byte {
	value, _ := json.Marshal(settings)
	return value
}
