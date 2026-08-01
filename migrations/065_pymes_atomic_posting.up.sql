-- Pymes headless posting state is tenant-owned because it participates in the
-- same transaction as journal entries and open items.
DO $$
DECLARE
    organization record;
BEGIN
    FOR organization IN
        SELECT tenant_id, schema_name
        FROM public.pymes_accounting_organizations
    LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.pymes_posting_claims (
                journal_source_type text NOT NULL,
                journal_source_id uuid NOT NULL,
                external_source_type text NOT NULL,
                external_source_id text NOT NULL,
                source_version integer NOT NULL CHECK (source_version > 0),
                payload_hash char(64) NOT NULL,
                journal_entry_id uuid NOT NULL,
                result jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (journal_source_type, journal_source_id),
                UNIQUE (external_source_type, external_source_id, source_version)
            )',
            organization.schema_name
        );

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.pymes_posting_idempotency (
                idempotency_key text PRIMARY KEY,
                payload_hash char(64) NOT NULL,
                result jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now()
            )',
            organization.schema_name
        );

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.pymes_journal_sequences (
                tenant_id uuid PRIMARY KEY,
                last_value bigint NOT NULL CHECK (last_value >= 0)
            )',
            organization.schema_name
        );

        EXECUTE format(
            'INSERT INTO %I.pymes_journal_sequences (tenant_id, last_value)
             SELECT $1, COALESCE(MAX(
                 CASE
                     WHEN entry_number ~ ''[0-9]+$''
                     THEN CAST(SUBSTRING(entry_number FROM ''([0-9]+)$'') AS bigint)
                     ELSE 0
                 END
             ), 0)
             FROM %I.journal_entries
             WHERE tenant_id = $1
             ON CONFLICT (tenant_id) DO NOTHING',
            organization.schema_name,
            organization.schema_name
        ) USING organization.tenant_id;

        EXECUTE format(
            'CREATE UNIQUE INDEX IF NOT EXISTS pymes_journal_source_unique
             ON %I.journal_entries (source_type, source_id)
             WHERE source_type IN (''PYMES_V3'', ''PYMES_V3_REVERSAL'')
               AND source_id IS NOT NULL',
            organization.schema_name
        );
    END LOOP;
END $$;
