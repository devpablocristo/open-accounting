-- Privileged control-plane idempotency receipts are deliberately separate
-- from runtime command receipts. The restricted accounting role receives no
-- privileges on this table and therefore cannot forge or mutate provisioning
-- state.
CREATE TABLE IF NOT EXISTS public.pymes_accounting_provision_commands (
    organization_id text NOT NULL
        REFERENCES public.pymes_accounting_organizations(organization_id)
        ON DELETE RESTRICT,
    idempotency_key text NOT NULL,
    payload_hash char(64) NOT NULL
        CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    result jsonb NOT NULL,
    actor_ref text NOT NULL,
    request_id text NOT NULL,
    correlation_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, idempotency_key)
);

REVOKE ALL PRIVILEGES
    ON public.pymes_accounting_provision_commands
    FROM PUBLIC;

COMMENT ON TABLE public.pymes_accounting_provision_commands IS
    'Admin-only canonical provisioning receipts; never grant this table to the accounting runtime role.';
