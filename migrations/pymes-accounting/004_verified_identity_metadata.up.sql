-- Preserve the complete verified workload identity on headless accounting
-- audit and provisioning records. Columns remain nullable for historical rows
-- created before signed correlation and jti were mandatory.
ALTER TABLE public.pymes_accounting_audit_events
    ADD COLUMN IF NOT EXISTS workload_ref text,
    ADD COLUMN IF NOT EXISTS token_id text;

ALTER TABLE public.pymes_accounting_provision_commands
    ADD COLUMN IF NOT EXISTS workload_ref text,
    ADD COLUMN IF NOT EXISTS token_id text;

COMMENT ON COLUMN public.pymes_accounting_audit_events.actor_ref IS
    'Effective signed actor: delegated_actor_id, then actor_id, then workload subject.';
COMMENT ON COLUMN public.pymes_accounting_audit_events.workload_ref IS
    'Signed workload subject (sub); never accepted from an HTTP body.';
COMMENT ON COLUMN public.pymes_accounting_audit_events.token_id IS
    'Signed JWT identifier (jti); never accepted from an HTTP body.';
