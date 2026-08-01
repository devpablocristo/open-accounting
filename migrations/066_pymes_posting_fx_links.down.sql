DO $$
DECLARE
    organization record;
BEGIN
    FOR organization IN
        SELECT tenant_id, schema_name
        FROM public.pymes_accounting_organizations
    LOOP
        EXECUTE format(
            'DROP INDEX IF EXISTS %I.pymes_journal_related_source_idx',
            organization.schema_name
        );
        EXECUTE format(
            'DROP INDEX IF EXISTS %I.pymes_journal_original_idx',
            organization.schema_name
        );
        EXECUTE format(
            'ALTER TABLE %I.journal_entry_lines
                DROP CONSTRAINT IF EXISTS pymes_journal_line_base_sides_valid,
                DROP CONSTRAINT IF EXISTS pymes_journal_line_exchange_rate_positive',
            organization.schema_name
        );
        EXECUTE format(
            'ALTER TABLE %I.journal_entries
                DROP CONSTRAINT IF EXISTS pymes_original_journal_entry_fk,
                DROP CONSTRAINT IF EXISTS pymes_original_journal_entry_not_self,
                DROP CONSTRAINT IF EXISTS pymes_journal_related_source_complete,
                DROP COLUMN IF EXISTS original_journal_entry_id,
                DROP COLUMN IF EXISTS related_source_digest,
                DROP COLUMN IF EXISTS related_source_version,
                DROP COLUMN IF EXISTS related_source_id,
                DROP COLUMN IF EXISTS related_source_type',
            organization.schema_name
        );
    END LOOP;
END $$;
