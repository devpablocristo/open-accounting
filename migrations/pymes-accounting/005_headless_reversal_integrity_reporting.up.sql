-- Upgrade every explicitly provisioned headless ledger. New organizations
-- receive this shape directly from 002_headless_tenant_schema; this migration
-- brings existing schemas to the same shape and is intentionally repeatable.

DO $migration$
DECLARE
    organization record;
    entries_table text;
    lines_table text;
    applications_table text;
    invalid_application_reversals bigint;
    journal_entries_index_definition text;
BEGIN
    FOR organization IN
        SELECT schema_name
        FROM public.pymes_accounting_organizations
        ORDER BY organization_id
    LOOP
        entries_table := format('%I.journal_entries', organization.schema_name);
        lines_table := format('%I.journal_entry_lines', organization.schema_name);
        applications_table := format(
            '%I.pymes_open_item_applications',
            organization.schema_name
        );

        EXECUTE format(
            'ALTER TABLE %s ADD COLUMN IF NOT EXISTS reversal_reason_hash char(64)',
            applications_table
        );
        EXECUTE format(
            'SELECT count(*) FROM %s
             WHERE reversal_command_id IS NOT NULL
               AND reversal_reason_hash IS NULL',
            applications_table
        ) INTO invalid_application_reversals;
        IF invalid_application_reversals > 0 THEN
            RAISE EXCEPTION USING
                ERRCODE = 'check_violation',
                MESSAGE = format(
                    'cannot enforce application reversal integrity in schema %s: %s reversed application(s) have no reversal reason hash',
                    organization.schema_name,
                    invalid_application_reversals
                );
        END IF;
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_application_reversal_reason_hash_check',
            applications_table
        );
        EXECUTE format(
            'ALTER TABLE %s ADD CONSTRAINT pymes_application_reversal_reason_hash_check
             CHECK (
                (
                    reversal_command_id IS NULL
                    AND reversed_at IS NULL
                    AND reversal_reason_hash IS NULL
                )
                OR
                (
                    reversal_command_id IS NOT NULL
                    AND reversed_at IS NOT NULL
                    AND reversal_reason_hash IS NOT NULL
                    AND reversal_reason_hash::text ~ ''^[0-9a-f]{64}$''
                )
             )',
            applications_table
        );
        SELECT indexdef
        INTO journal_entries_index_definition
        FROM pg_indexes
        WHERE schemaname = organization.schema_name
          AND indexname = 'pymes_journal_entries_tenant_date_created_idx';
        IF journal_entries_index_definition IS NULL OR
           position(
               '(tenant_id, entry_date DESC, created_at DESC, id DESC)'
               IN journal_entries_index_definition
           ) = 0 THEN
            EXECUTE format(
                'DROP INDEX IF EXISTS %I.pymes_journal_entries_tenant_date_created_idx',
                organization.schema_name
            );
            EXECUTE format(
                'CREATE INDEX pymes_journal_entries_tenant_date_created_idx
                 ON %s (tenant_id, entry_date DESC, created_at DESC, id DESC)',
                entries_table
            );
        END IF;
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS pymes_journal_lines_tenant_entry_idx
             ON %s (tenant_id, journal_entry_id)',
            lines_table
        );
    END LOOP;
END
$migration$;
