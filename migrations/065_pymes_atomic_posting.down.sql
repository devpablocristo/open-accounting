DO $$
DECLARE
    organization record;
BEGIN
    FOR organization IN
        SELECT schema_name
        FROM public.pymes_accounting_organizations
    LOOP
        EXECUTE format(
            'DROP INDEX IF EXISTS %I.pymes_journal_source_unique',
            organization.schema_name
        );
        EXECUTE format(
            'DROP TABLE IF EXISTS %I.pymes_posting_claims',
            organization.schema_name
        );
        EXECUTE format(
            'DROP TABLE IF EXISTS %I.pymes_posting_idempotency',
            organization.schema_name
        );
        EXECUTE format(
            'DROP TABLE IF EXISTS %I.pymes_journal_sequences',
            organization.schema_name
        );
    END LOOP;
END $$;
