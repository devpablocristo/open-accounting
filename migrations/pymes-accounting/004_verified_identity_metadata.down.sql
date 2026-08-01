ALTER TABLE public.pymes_accounting_provision_commands
    DROP COLUMN IF EXISTS token_id,
    DROP COLUMN IF EXISTS workload_ref;

ALTER TABLE public.pymes_accounting_audit_events
    DROP COLUMN IF EXISTS token_id,
    DROP COLUMN IF EXISTS workload_ref;
