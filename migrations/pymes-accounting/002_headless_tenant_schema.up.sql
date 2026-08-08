-- Bring every already-provisioned organization to the minimal headless
-- accounting schema. New organizations are created at this same shape by the
-- pymes-accounting-admin entrypoint.

DO $migration$
DECLARE
    organization record;
    accounts_table text;
    entries_table text;
    lines_table text;
    periods_table text;
    open_items_table text;
    applications_table text;
    application_claims_table text;
    application_reversal_claims_table text;
    posting_claims_table text;
    posting_idempotency_table text;
    journal_sequences_table text;
    reversal_claims_table text;
    invalid_application_reversals bigint;
    journal_entries_index_definition text;
BEGIN
    FOR organization IN
        SELECT tenant_id, schema_name
        FROM public.pymes_accounting_organizations
        ORDER BY organization_id
    LOOP
        accounts_table := format('%I.accounts', organization.schema_name);
        entries_table := format('%I.journal_entries', organization.schema_name);
        lines_table := format('%I.journal_entry_lines', organization.schema_name);
        periods_table := format('%I.pymes_periods', organization.schema_name);
        open_items_table := format('%I.pymes_open_items', organization.schema_name);
        applications_table := format('%I.pymes_open_item_applications', organization.schema_name);
        application_claims_table := format('%I.pymes_application_claims', organization.schema_name);
        application_reversal_claims_table := format('%I.pymes_application_reversal_claims', organization.schema_name);
        posting_claims_table := format('%I.pymes_posting_claims', organization.schema_name);
        posting_idempotency_table := format('%I.pymes_posting_idempotency', organization.schema_name);
        journal_sequences_table := format('%I.pymes_journal_sequences', organization.schema_name);
        reversal_claims_table := format('%I.pymes_reversal_claims', organization.schema_name);

        EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', organization.schema_name);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
                tenant_id uuid NOT NULL,
                code varchar(20) NOT NULL,
                name varchar(255) NOT NULL,
                account_type varchar(20) NOT NULL
                    CHECK (account_type IN ('ASSET','LIABILITY','EQUITY','REVENUE','EXPENSE')),
                parent_id uuid REFERENCES %s(id) ON DELETE RESTRICT,
                is_active boolean NOT NULL DEFAULT true,
                is_system boolean NOT NULL DEFAULT false,
                description text NOT NULL DEFAULT '',
                created_at timestamptz NOT NULL DEFAULT now(),
                UNIQUE (tenant_id, code)
            )
        $sql$, accounts_table, accounts_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
                tenant_id uuid NOT NULL,
                entry_number varchar(50) NOT NULL,
                entry_date date NOT NULL,
                description text NOT NULL,
                reference varchar(255) NOT NULL DEFAULT '',
                source_type varchar(50),
                source_id uuid,
                requires_evidence boolean NOT NULL DEFAULT false,
                status varchar(20) NOT NULL DEFAULT 'DRAFT'
                    CHECK (status IN ('DRAFT','POSTED','VOIDED')),
                posted_at timestamptz,
                posted_by uuid,
                post_reason text NOT NULL DEFAULT '',
                voided_at timestamptz,
                voided_by uuid,
                void_reason text NOT NULL DEFAULT '',
                created_at timestamptz NOT NULL DEFAULT now(),
                created_by uuid NOT NULL,
                related_source_type text,
                related_source_id text,
                related_source_version integer,
                related_source_digest char(64),
                original_journal_entry_id uuid,
                UNIQUE (tenant_id, entry_number),
                CONSTRAINT pymes_original_journal_entry_fk
                    FOREIGN KEY (original_journal_entry_id)
                    REFERENCES %s(id) ON DELETE RESTRICT,
                CONSTRAINT pymes_journal_related_source_complete CHECK (
                    (
                        related_source_type IS NULL
                        AND related_source_id IS NULL
                        AND related_source_version IS NULL
                        AND related_source_digest IS NULL
                    )
                    OR
                    (
                        related_source_type IS NOT NULL
                        AND related_source_id IS NOT NULL
                        AND related_source_version > 0
                    )
                ),
                CHECK (original_journal_entry_id IS NULL OR original_journal_entry_id <> id)
            )
        $sql$, entries_table, entries_table);

        EXECUTE format(
            'ALTER TABLE %s ADD COLUMN IF NOT EXISTS requires_evidence boolean NOT NULL DEFAULT false',
            entries_table
        );
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS related_source_type text', entries_table);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS related_source_id text', entries_table);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS related_source_version integer', entries_table);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS related_source_digest char(64)', entries_table);
        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS original_journal_entry_id uuid', entries_table);
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_journal_related_source_complete',
            entries_table
        );
        EXECUTE format($sql$
            ALTER TABLE %s
            ADD CONSTRAINT pymes_journal_related_source_complete CHECK (
                (
                    related_source_type IS NULL
                    AND related_source_id IS NULL
                    AND related_source_version IS NULL
                    AND related_source_digest IS NULL
                )
                OR
                (
                    related_source_type IS NOT NULL
                    AND related_source_id IS NOT NULL
                    AND related_source_version > 0
                )
            )
        $sql$, entries_table);
        BEGIN
            EXECUTE format(
                'ALTER TABLE %s ADD CONSTRAINT pymes_original_journal_entry_fk
                 FOREIGN KEY (original_journal_entry_id) REFERENCES %s(id) ON DELETE RESTRICT',
                entries_table,
                entries_table
            );
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
                tenant_id uuid NOT NULL,
                journal_entry_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                account_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                description text NOT NULL DEFAULT '',
                debit_amount numeric(28,8) NOT NULL DEFAULT 0,
                credit_amount numeric(28,8) NOT NULL DEFAULT 0,
                currency char(3) NOT NULL DEFAULT 'ARS',
                exchange_rate numeric(18,10) NOT NULL DEFAULT 1 CHECK (exchange_rate > 0),
                base_debit numeric(28,8) NOT NULL DEFAULT 0,
                base_credit numeric(28,8) NOT NULL DEFAULT 0,
                vat_rate numeric(5,2) NOT NULL DEFAULT 0,
                is_vat_inclusive boolean NOT NULL DEFAULT false,
				CONSTRAINT pymes_journal_line_identity_unique
					UNIQUE (id, account_id, journal_entry_id),
                CHECK (debit_amount >= 0 AND credit_amount >= 0),
                CHECK (NOT (debit_amount > 0 AND credit_amount > 0)),
                CHECK (base_debit >= 0 AND base_credit >= 0),
                CHECK (NOT (base_debit > 0 AND base_credit > 0))
            )
        $sql$, lines_table, entries_table, accounts_table);

        EXECUTE format(
            'ALTER TABLE %s ADD COLUMN IF NOT EXISTS vat_rate numeric(5,2) NOT NULL DEFAULT 0',
            lines_table
        );
        EXECUTE format(
            'ALTER TABLE %s ADD COLUMN IF NOT EXISTS is_vat_inclusive boolean NOT NULL DEFAULT false',
            lines_table
        );

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
                starts_on date NOT NULL,
                ends_on date NOT NULL,
                status text NOT NULL CHECK (status IN ('open','soft_closed','locked')),
                created_at timestamptz NOT NULL DEFAULT now(),
                updated_at timestamptz NOT NULL DEFAULT now(),
                CHECK (starts_on <= ends_on),
                UNIQUE (starts_on, ends_on)
            )
        $sql$, periods_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
                party_ref text,
                account_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                journal_entry_line_id uuid NOT NULL,
                kind text NOT NULL CHECK (kind IN ('debit','credit')),
                original_amount numeric(28,8) NOT NULL CHECK (original_amount > 0),
				remaining_amount numeric(28,8) NOT NULL,
                currency char(3) NOT NULL,
                journal_entry_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                source_document_id text,
                created_at timestamptz NOT NULL,
				CONSTRAINT pymes_open_item_line_identity_fk
					FOREIGN KEY (journal_entry_line_id, account_id, journal_entry_id)
					REFERENCES %s(id, account_id, journal_entry_id) ON DELETE RESTRICT,
				CONSTRAINT pymes_open_item_remaining_bounds_check
					CHECK (remaining_amount >= 0 AND remaining_amount <= original_amount),
                UNIQUE (journal_entry_id, id)
            )
        $sql$, open_items_table, accounts_table, entries_table, lines_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                id uuid PRIMARY KEY,
				command_id uuid NOT NULL UNIQUE,
                debit_open_item_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                credit_open_item_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                amount numeric(28,8) NOT NULL CHECK (amount > 0),
                currency char(3) NOT NULL,
                applied_at timestamptz NOT NULL,
                reversal_command_id uuid UNIQUE,
                reversed_at timestamptz,
                reversal_reason_hash char(64),
                created_at timestamptz NOT NULL DEFAULT now(),
                CONSTRAINT pymes_application_reversal_reason_hash_check CHECK (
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
                        AND reversal_reason_hash::text ~ '^[0-9a-f]{64}$'
                    )
				),
				CONSTRAINT pymes_application_distinct_items_check
					CHECK (debit_open_item_id <> credit_open_item_id),
				CONSTRAINT pymes_application_temporal_order_check CHECK (
					reversed_at IS NULL OR reversed_at >= applied_at
				)
            )
        $sql$, applications_table, open_items_table, open_items_table);

		EXECUTE format($sql$
			CREATE TABLE IF NOT EXISTS %s (
				command_id uuid PRIMARY KEY,
				source_version integer NOT NULL CHECK (source_version > 0),
				snapshot_digest char(64) NOT NULL
					CHECK (snapshot_digest::text ~ '^[0-9a-fA-F]{64}$'),
				semantic_hash char(64) NOT NULL
					CHECK (semantic_hash::text ~ '^[0-9a-f]{64}$'),
				application_id uuid NOT NULL UNIQUE REFERENCES %s(id) ON DELETE RESTRICT,
				result jsonb NOT NULL,
				created_at timestamptz NOT NULL DEFAULT now()
			)
		$sql$, application_claims_table, applications_table);

		EXECUTE format($sql$
			CREATE TABLE IF NOT EXISTS %s (
				command_id uuid PRIMARY KEY,
				source_version integer NOT NULL CHECK (source_version > 0),
				snapshot_digest char(64) NOT NULL
					CHECK (snapshot_digest::text ~ '^[0-9a-fA-F]{64}$'),
				semantic_hash char(64) NOT NULL
					CHECK (semantic_hash::text ~ '^[0-9a-f]{64}$'),
				application_id uuid NOT NULL UNIQUE REFERENCES %s(id) ON DELETE RESTRICT,
				result jsonb NOT NULL,
				created_at timestamptz NOT NULL DEFAULT now()
			)
		$sql$, application_reversal_claims_table, applications_table);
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

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
				command_id text NOT NULL,
                journal_source_type text NOT NULL,
                journal_source_id uuid NOT NULL,
                external_source_type text NOT NULL,
                external_source_id text NOT NULL,
                source_version integer NOT NULL CHECK (source_version > 0),
                payload_hash char(64) NOT NULL,
                journal_entry_id uuid NOT NULL REFERENCES %s(id) ON DELETE RESTRICT,
                result jsonb NOT NULL,
				created_at timestamptz NOT NULL DEFAULT now(),
				CONSTRAINT pymes_posting_claim_command_unique UNIQUE (command_id),
                PRIMARY KEY (journal_source_type, journal_source_id),
                UNIQUE (external_source_type, external_source_id, source_version)
            )
        $sql$, posting_claims_table, entries_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                idempotency_key text PRIMARY KEY,
                payload_hash char(64) NOT NULL,
                result jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now()
            )
        $sql$, posting_idempotency_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                tenant_id uuid PRIMARY KEY,
                last_value bigint NOT NULL CHECK (last_value >= 0)
            )
        $sql$, journal_sequences_table);

        EXECUTE format($sql$
            CREATE TABLE IF NOT EXISTS %s (
                command_id uuid PRIMARY KEY,
                original_journal_entry_id uuid NOT NULL UNIQUE
                    REFERENCES %s(id) ON DELETE RESTRICT,
                payload_hash char(64) NOT NULL,
                reversal_journal_entry_id uuid NOT NULL UNIQUE
                    REFERENCES %s(id) ON DELETE RESTRICT,
                result jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now()
            )
        $sql$, reversal_claims_table, entries_table, entries_table);

        EXECUTE format(
            'CREATE UNIQUE INDEX IF NOT EXISTS pymes_journal_source_unique
             ON %s (source_type, source_id)
             WHERE source_type IN (''PYMES_V3'', ''PYMES_V3_REVERSAL'') AND source_id IS NOT NULL',
            entries_table
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS pymes_journal_original_idx
             ON %s (original_journal_entry_id)
             WHERE original_journal_entry_id IS NOT NULL',
            entries_table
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
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS pymes_open_items_aging_idx
			 ON %s (kind, journal_entry_id, currency)',
            open_items_table
        );
		EXECUTE format(
			'CREATE INDEX IF NOT EXISTS pymes_applications_debit_history_idx
			 ON %s (debit_open_item_id, applied_at, reversed_at)',
			applications_table
		);
		EXECUTE format(
			'CREATE INDEX IF NOT EXISTS pymes_applications_credit_history_idx
			 ON %s (credit_open_item_id, applied_at, reversed_at)',
			applications_table
		);

        EXECUTE format($sql$
            INSERT INTO %s
                (id, tenant_id, code, name, account_type, parent_id, is_active, is_system)
            SELECT
                md5($1::text || ':account:' || seed.code)::uuid,
                $1,
                seed.code,
                seed.name,
                seed.account_type,
                CASE
                    WHEN seed.parent_code IS NULL THEN NULL
                    ELSE md5($1::text || ':account:' || seed.parent_code)::uuid
                END,
                true,
                true
            FROM (
                VALUES
                    ('1000','Assets','ASSET',NULL),
                    ('1100','Cash and Bank','ASSET','1000'),
                    ('1200','Accounts Receivable','ASSET','1000'),
                    ('1300','VAT Receivable','ASSET','1000'),
                    ('2000','Liabilities','LIABILITY',NULL),
                    ('2100','Accounts Payable','LIABILITY','2000'),
                    ('2200','VAT Payable','LIABILITY','2000'),
                    ('3000','Equity','EQUITY',NULL),
                    ('4000','Revenue','REVENUE',NULL),
                    ('4100','Sales Revenue','REVENUE','4000'),
                    ('5000','Expenses','EXPENSE',NULL),
                    ('5100','Purchases and Cost of Sales','EXPENSE','5000')
            ) AS seed(code, name, account_type, parent_code)
            ON CONFLICT (tenant_id, code) DO NOTHING
        $sql$, accounts_table) USING organization.tenant_id;

        EXECUTE format($sql$
            INSERT INTO %s (id, starts_on, ends_on, status)
            VALUES (
                md5($1::text || ':period:' || extract(year FROM current_date)::text)::uuid,
                date_trunc('year', current_date)::date,
                (date_trunc('year', current_date) + interval '1 year - 1 day')::date,
                'open'
            )
            ON CONFLICT (starts_on, ends_on) DO NOTHING
        $sql$, periods_table) USING organization.tenant_id;

        EXECUTE format($sql$
            INSERT INTO %s (tenant_id, last_value)
            SELECT $1, COALESCE(MAX(
                CASE
                    WHEN entry_number ~ '[0-9]+$'
                    THEN CAST(substring(entry_number FROM '([0-9]+)$') AS bigint)
                    ELSE 0
                END
            ), 0)
            FROM %s
            WHERE tenant_id = $1
            ON CONFLICT (tenant_id) DO NOTHING
        $sql$, journal_sequences_table, entries_table) USING organization.tenant_id;
    END LOOP;
END
$migration$;
