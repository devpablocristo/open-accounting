-- Preserve the complete Pymes PostingCommand monetary representation and its
-- auditable relationship to an original document/asiento.
DO $$
DECLARE
    organization record;
BEGIN
    FOR organization IN
        SELECT tenant_id, schema_name
        FROM public.pymes_accounting_organizations
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.journal_entries
                ADD COLUMN IF NOT EXISTS related_source_type text,
                ADD COLUMN IF NOT EXISTS related_source_id text,
                ADD COLUMN IF NOT EXISTS related_source_version integer,
                ADD COLUMN IF NOT EXISTS related_source_digest char(64),
                ADD COLUMN IF NOT EXISTS original_journal_entry_id uuid',
            organization.schema_name
        );

        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.journal_entries
                    ADD CONSTRAINT pymes_journal_related_source_complete CHECK (
                        (related_source_type IS NULL AND related_source_id IS NULL AND
                         related_source_version IS NULL AND related_source_digest IS NULL)
                        OR
                        (related_source_type IS NOT NULL AND related_source_id IS NOT NULL AND
                         related_source_version > 0)
                    );
                    ALTER TABLE %I.journal_entries
                    ADD CONSTRAINT pymes_original_journal_entry_not_self CHECK (
                        original_journal_entry_id IS NULL OR original_journal_entry_id <> id
                    )',
                organization.schema_name,
                organization.schema_name
            );
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;

        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.journal_entries
                    ADD CONSTRAINT pymes_original_journal_entry_fk
                    FOREIGN KEY (original_journal_entry_id)
                    REFERENCES %I.journal_entries(id)
                    ON DELETE RESTRICT',
                organization.schema_name,
                organization.schema_name
            );
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;

        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.journal_entry_lines
                    ADD CONSTRAINT pymes_journal_line_exchange_rate_positive
                    CHECK (exchange_rate > 0)',
                organization.schema_name
            );
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;

        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.journal_entry_lines
                    ADD CONSTRAINT pymes_journal_line_base_sides_valid CHECK (
                        base_debit >= 0 AND base_credit >= 0 AND
                        NOT (base_debit > 0 AND base_credit > 0)
                    )',
                organization.schema_name
            );
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS pymes_journal_original_idx
                ON %I.journal_entries (original_journal_entry_id)
                WHERE original_journal_entry_id IS NOT NULL',
            organization.schema_name
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS pymes_journal_related_source_idx
                ON %I.journal_entries
                    (related_source_type, related_source_id, related_source_version)
                WHERE related_source_type IS NOT NULL',
            organization.schema_name
        );
    END LOOP;
END $$;
