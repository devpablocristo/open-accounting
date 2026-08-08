-- Make open-item identity, semantic command claims and historical reporting
-- exact for every already-provisioned organization. Every backfill is derived
-- from immutable ledger evidence; ambiguous ledgers abort the whole migration.

DO $migration$
DECLARE
    organization record;
    audit_constraint record;
    accounts_table text;
    entries_table text;
    lines_table text;
    open_items_table text;
    applications_table text;
    application_claims_table text;
    application_reversal_claims_table text;
    posting_claims_table text;
    unresolved bigint;
BEGIN
    -- Serialize the organization registry with provisioning. This waits for an
    -- in-flight provisioner and prevents a new mapping from being inserted
    -- after the cursor snapshot but before the global migration marker commits.
    LOCK TABLE public.pymes_accounting_organizations IN SHARE MODE;

    FOR organization IN
        SELECT organization_id, schema_name
        FROM public.pymes_accounting_organizations
        ORDER BY organization_id
    LOOP
        accounts_table := format('%I.accounts', organization.schema_name);
        entries_table := format('%I.journal_entries', organization.schema_name);
        lines_table := format('%I.journal_entry_lines', organization.schema_name);
        open_items_table := format('%I.pymes_open_items', organization.schema_name);
        applications_table := format('%I.pymes_open_item_applications', organization.schema_name);
        application_claims_table := format('%I.pymes_application_claims', organization.schema_name);
        application_reversal_claims_table := format(
            '%I.pymes_application_reversal_claims', organization.schema_name
        );
        posting_claims_table := format('%I.pymes_posting_claims', organization.schema_name);

        BEGIN
            EXECUTE format(
                'ALTER TABLE %s ADD CONSTRAINT pymes_journal_line_identity_unique
                 UNIQUE (id, account_id, journal_entry_id)',
                lines_table
            );
        EXCEPTION WHEN duplicate_object OR duplicate_table THEN
            NULL;
        END;

        EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS account_id uuid', open_items_table);
        EXECUTE format(
            'ALTER TABLE %s ADD COLUMN IF NOT EXISTS journal_entry_line_id uuid',
            open_items_table
        );

        -- A candidate is safe only when journal, side, amount and currency
        -- identify exactly one immutable journal line.
        EXECUTE format($sql$
            UPDATE %s AS item
            SET account_id = (
                    SELECT min(line.account_id::text)::uuid
                    FROM %s AS line
                    WHERE line.journal_entry_id=item.journal_entry_id
                      AND line.currency=item.currency
                      AND (
                        (item.kind='debit' AND line.debit_amount=item.original_amount AND line.credit_amount=0)
                        OR
                        (item.kind='credit' AND line.credit_amount=item.original_amount AND line.debit_amount=0)
                      )
					HAVING count(*)=1
                ),
                journal_entry_line_id = (
                    SELECT min(line.id::text)::uuid
                    FROM %s AS line
                    WHERE line.journal_entry_id=item.journal_entry_id
                      AND line.currency=item.currency
                      AND (
                        (item.kind='debit' AND line.debit_amount=item.original_amount AND line.credit_amount=0)
                        OR
                        (item.kind='credit' AND line.credit_amount=item.original_amount AND line.debit_amount=0)
                      )
					HAVING count(*)=1
                )
            WHERE item.account_id IS NULL OR item.journal_entry_line_id IS NULL
        $sql$, open_items_table, lines_table, lines_table);

        EXECUTE format(
            'SELECT count(*) FROM %s
             WHERE account_id IS NULL OR journal_entry_line_id IS NULL',
            open_items_table
        ) INTO unresolved;
        IF unresolved > 0 THEN
            RAISE EXCEPTION USING
                ERRCODE = 'check_violation',
                MESSAGE = format(
                    'cannot backfill open-item line identity in schema %s: %s item(s) are missing or ambiguous',
                    organization.schema_name,
                    unresolved
                );
        END IF;

		EXECUTE format($sql$
			SELECT count(*)
			FROM %s AS application
			JOIN %s AS debit ON debit.id=application.debit_open_item_id
			JOIN %s AS credit ON credit.id=application.credit_open_item_id
			JOIN %s AS debit_entry ON debit_entry.id=debit.journal_entry_id
			JOIN %s AS credit_entry ON credit_entry.id=credit.journal_entry_id
			WHERE debit.kind <> 'debit'
			   OR credit.kind <> 'credit'
			   OR debit.currency <> application.currency
			   OR credit.currency <> application.currency
			   OR NULLIF(btrim(debit.party_ref), '') IS NULL
			   OR debit.party_ref IS DISTINCT FROM credit.party_ref
			   OR debit.account_id IS DISTINCT FROM credit.account_id
			   OR application.debit_open_item_id=application.credit_open_item_id
			   OR (application.reversed_at IS NOT NULL
			       AND application.reversed_at < application.applied_at)
			   OR (application.applied_at AT TIME ZONE 'UTC')::date < debit_entry.entry_date
			   OR (application.applied_at AT TIME ZONE 'UTC')::date < credit_entry.entry_date
		$sql$, applications_table, open_items_table, open_items_table,
			entries_table, entries_table) INTO unresolved;
		IF unresolved > 0 THEN
			RAISE EXCEPTION USING
				ERRCODE = 'check_violation',
				MESSAGE = format(
					'cannot enforce open-item application integrity in schema %s: %s invalid application(s)',
					organization.schema_name,
					unresolved
				);
		END IF;

		-- Applications are effective on [applied_at,reversed_at). Validate the
		-- complete historical running balance, not only today's cached remaining
		-- amount: individually valid intervals may still overlap above an item's
		-- original amount.
		EXECUTE format($sql$
			WITH raw_events AS (
				SELECT debit_open_item_id AS item_id, applied_at AS occurred_at,
				       amount AS delta
				FROM %s
				UNION ALL
				SELECT credit_open_item_id, applied_at, amount
				FROM %s
				UNION ALL
				SELECT debit_open_item_id, reversed_at, -amount
				FROM %s
				WHERE reversed_at IS NOT NULL
				UNION ALL
				SELECT credit_open_item_id, reversed_at, -amount
				FROM %s
				WHERE reversed_at IS NOT NULL
			), timestamp_events AS (
				SELECT item_id, occurred_at, sum(delta) AS delta
				FROM raw_events
				GROUP BY item_id, occurred_at
			), running AS (
				SELECT item_id, occurred_at,
				       sum(delta) OVER (
				           PARTITION BY item_id
				           ORDER BY occurred_at
				           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
				       ) AS active_amount
				FROM timestamp_events
			)
			SELECT count(*)
			FROM running
			JOIN %s AS item ON item.id=running.item_id
			WHERE running.active_amount < 0
			   OR running.active_amount > item.original_amount
		$sql$, applications_table, applications_table, applications_table,
			applications_table, open_items_table) INTO unresolved;
		IF unresolved > 0 THEN
			RAISE EXCEPTION USING
				ERRCODE = 'check_violation',
				MESSAGE = format(
					'cannot enforce historical open-item balances in schema %s: %s running balance violation(s)',
					organization.schema_name,
					unresolved
				);
		END IF;

		EXECUTE format($sql$
			SELECT count(*)
			FROM %s AS item
			LEFT JOIN LATERAL (
				SELECT COALESCE(sum(application.amount), 0) AS amount
				FROM %s AS application
				WHERE application.reversal_command_id IS NULL
				  AND (application.debit_open_item_id=item.id
				       OR application.credit_open_item_id=item.id)
			) AS active ON true
			WHERE item.remaining_amount <> item.original_amount-active.amount
		$sql$, open_items_table, applications_table) INTO unresolved;
		IF unresolved > 0 THEN
			RAISE EXCEPTION USING
				ERRCODE = 'check_violation',
				MESSAGE = format(
					'cannot enforce open-item balances in schema %s: %s item(s) disagree with immutable applications',
					organization.schema_name,
					unresolved
				);
		END IF;

        EXECUTE format('ALTER TABLE %s ALTER COLUMN account_id SET NOT NULL', open_items_table);
        EXECUTE format(
            'ALTER TABLE %s ALTER COLUMN journal_entry_line_id SET NOT NULL',
            open_items_table
        );
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_open_item_line_identity_fk',
            open_items_table
        );
        EXECUTE format(
            'ALTER TABLE %s ADD CONSTRAINT pymes_open_item_line_identity_fk
             FOREIGN KEY (journal_entry_line_id, account_id, journal_entry_id)
             REFERENCES %s(id, account_id, journal_entry_id) ON DELETE RESTRICT',
            open_items_table,
            lines_table
        );
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_open_item_remaining_bounds_check',
            open_items_table
        );
        EXECUTE format(
            'ALTER TABLE %s ADD CONSTRAINT pymes_open_item_remaining_bounds_check
             CHECK (remaining_amount >= 0 AND remaining_amount <= original_amount)',
            open_items_table
        );
        EXECUTE format(
            'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_application_distinct_items_check',
            applications_table
        );
        EXECUTE format(
            'ALTER TABLE %s ADD CONSTRAINT pymes_application_distinct_items_check
             CHECK (debit_open_item_id <> credit_open_item_id)',
            applications_table
        );
		EXECUTE format(
			'ALTER TABLE %s DROP CONSTRAINT IF EXISTS pymes_application_temporal_order_check',
			applications_table
		);
		EXECUTE format(
			'ALTER TABLE %s ADD CONSTRAINT pymes_application_temporal_order_check
			 CHECK (reversed_at IS NULL OR reversed_at >= applied_at)',
			applications_table
		);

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
			'ALTER TABLE %s ADD COLUMN IF NOT EXISTS command_id text',
            posting_claims_table
        );
        EXECUTE format($sql$
            UPDATE %s AS claim
            SET command_id = (
				SELECT min(audit.command_id)
                FROM public.pymes_accounting_audit_events AS audit
                WHERE audit.organization_id=$1
                  AND audit.action='posting.completed'
                  AND audit.resource_type='journal_entry'
                  AND audit.resource_id=claim.journal_entry_id::text
                HAVING count(DISTINCT audit.command_id)=1
            )
            WHERE claim.command_id IS NULL
        $sql$, posting_claims_table) USING organization.organization_id;
        EXECUTE format(
            'SELECT count(*) FROM %s WHERE command_id IS NULL',
            posting_claims_table
        ) INTO unresolved;
        IF unresolved > 0 THEN
            RAISE EXCEPTION USING
                ERRCODE = 'check_violation',
                MESSAGE = format(
                    'cannot backfill posting command identity in schema %s: %s claim(s) lack unique immutable audit evidence',
                    organization.schema_name,
                    unresolved
                );
        END IF;
        EXECUTE format(
            'ALTER TABLE %s ALTER COLUMN command_id SET NOT NULL',
            posting_claims_table
        );
        BEGIN
            EXECUTE format(
                'ALTER TABLE %s ADD CONSTRAINT pymes_posting_claim_command_unique UNIQUE (command_id)',
                posting_claims_table
            );
        EXCEPTION WHEN duplicate_object OR duplicate_table THEN
            NULL;
        END;

        EXECUTE format(
            'DROP INDEX IF EXISTS %I.pymes_open_items_aging_idx',
            organization.schema_name
        );
        EXECUTE format(
            'CREATE INDEX pymes_open_items_aging_idx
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
    END LOOP;

    -- Keep the lock direction identical to runtime mutations: tenant tables
    -- first, global audit table last. Taking this DDL lock before the tenant
    -- loop would deadlock with a runtime transaction that already mutated a
    -- tenant and is about to insert its atomic audit record.
    -- PostgreSQL also truncates automatically generated identifiers to 63
    -- bytes, so resolve the historical UNIQUE by its ordered columns.
    FOR audit_constraint IN
        SELECT constraint_record.conname
        FROM pg_constraint AS constraint_record
        WHERE constraint_record.conrelid =
                  'public.pymes_accounting_audit_events'::regclass
          AND constraint_record.contype = 'u'
          AND (
                SELECT array_agg(attribute.attname::text ORDER BY key_column.ordinality)
                FROM unnest(constraint_record.conkey)
                    WITH ORDINALITY AS key_column(attnum, ordinality)
                JOIN pg_attribute AS attribute
                  ON attribute.attrelid=constraint_record.conrelid
                 AND attribute.attnum=key_column.attnum
              ) = ARRAY['organization_id','action','command_id']::text[]
    LOOP
        EXECUTE format(
            'ALTER TABLE public.pymes_accounting_audit_events DROP CONSTRAINT %I',
            audit_constraint.conname
        );
    END LOOP;
    CREATE UNIQUE INDEX IF NOT EXISTS pymes_accounting_audit_command_unique
        ON public.pymes_accounting_audit_events (organization_id, action, command_id)
        WHERE action NOT LIKE '%.replayed';
    CREATE UNIQUE INDEX IF NOT EXISTS pymes_accounting_audit_replay_attempt_unique
        ON public.pymes_accounting_audit_events
            (organization_id, action, command_id, request_id, token_id)
        WHERE action LIKE '%.replayed';
END
$migration$;
