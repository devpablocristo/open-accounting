CREATE TABLE IF NOT EXISTS public.pymes_accounting_organizations (
    organization_id text PRIMARY KEY,
    tenant_id uuid NOT NULL UNIQUE REFERENCES public.tenants(id) ON DELETE RESTRICT,
    schema_name text NOT NULL UNIQUE,
    display_name text NOT NULL,
    provisioned_at timestamptz NOT NULL DEFAULT now()
);
