-- Pymes v3 headless accounting global boundary.
--
-- This migration is intentionally independent from Open Accounting's
-- historical commercial schema. It creates only organization mappings,
-- command receipts and a metadata-only audit trail.

CREATE TABLE IF NOT EXISTS public.pymes_accounting_commands (
    organization_id text NOT NULL,
    operation text NOT NULL,
    idempotency_key text NOT NULL,
    payload_hash char(64) NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    result jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, operation, idempotency_key)
);

CREATE TABLE IF NOT EXISTS public.pymes_accounting_organizations (
    organization_id text PRIMARY KEY,
    tenant_id uuid NOT NULL UNIQUE,
    schema_name text NOT NULL UNIQUE,
    display_name text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    provisioned_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (schema_name ~ '^tenant_pymes_[0-9a-f]{32}$')
);

ALTER TABLE public.pymes_accounting_organizations
    ADD COLUMN IF NOT EXISTS is_active boolean NOT NULL DEFAULT true;
ALTER TABLE public.pymes_accounting_organizations
    ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now();
-- The headless boundary owns organization mappings independently. Older
-- prototypes referenced the commercial public.tenants table; remove that
-- coupling when upgrading an existing deployment.
ALTER TABLE public.pymes_accounting_organizations
    DROP CONSTRAINT IF EXISTS pymes_accounting_organizations_tenant_id_fkey;

CREATE TABLE IF NOT EXISTS public.pymes_accounting_audit_events (
    id uuid PRIMARY KEY,
    organization_id text NOT NULL
        REFERENCES public.pymes_accounting_organizations(organization_id)
        ON DELETE RESTRICT,
    action text NOT NULL,
    command_id text NOT NULL,
    resource_type text NOT NULL,
    resource_id text NOT NULL,
    actor_ref text NOT NULL,
    request_id text,
    correlation_id text,
    outcome text NOT NULL CHECK (outcome IN ('succeeded', 'replayed', 'rejected')),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (organization_id, action, command_id)
);

CREATE INDEX IF NOT EXISTS pymes_accounting_audit_created_idx
    ON public.pymes_accounting_audit_events (organization_id, created_at DESC);

COMMENT ON TABLE public.pymes_accounting_audit_events IS
    'Metadata-only Pymes accounting audit trail; payloads, names, tax IDs and free-form reasons are forbidden.';
