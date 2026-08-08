# Pymes v3 headless accounting boundary

## Workload and privilege split

The Pymes integration is deployed as three different targets:

| Docker target | Responsibility | Database identity |
| --- | --- | --- |
| `pymes-accounting-migrate` | Apply global and tenant-schema migrations | migrator/owner |
| `pymes-accounting-admin` | Private organization provisioning control-plane | admin/owner |
| `pymes-accounting` | Posting, reversal, period, open-item and report runtime | restricted runtime |

The runtime does not expose organization provisioning, does not import the
administrative adapter and has no `CREATE` privilege on the database, `public`
or any tenant schema. `pymes-accounting-admin` is a separate private Cloud Run
service. It must use internal-only ingress, require Cloud Run authentication
(`--no-allow-unauthenticated`) and grant `roles/run.invoker` only to the Pymes
provisioning workload.

Pymes calls the administrative service directly. Accounting runtime traffic is
never forwarded to the admin service and no DDL credential is present in the
runtime workload.

## Headless dependency boundary

The runtime composition root depends on a small application boundary and on
PGX adapters only:

- `internal/pymesaccounting/core` owns dependency-light commands, results,
  accounting read models and outbound read ports;
- `internal/pymesaccounting/identity` validates private workload credentials;
- `internal/pymesaccounting` orchestrates HTTP use cases;
- `internal/database/pymesaccounting` implements atomic posting, immutable
  reversal, periods, open items and read-only ledger queries with PGX.

`cmd/pymes-accounting` does not import the legacy accounting repository, GORM,
commercial documents, email, workspace or shared persistence models. Posting
and reversal fail closed unless the configured adapter implements their atomic
transaction ports; there is no multi-step persistence fallback.

`make build-pymes-headless` builds the runtime, admin and migration binaries.
`make test-pymes-headless` runs focused unit, race, dependency and vet checks;
its command-package test executes `go list -deps` for both private services and
fails if a forbidden legacy dependency is reintroduced.
`make test-pymes-headless-integration` exercises PostgreSQL-backed atomic
posting, immutable reversal, exact FX, organization provisioning and runtime
privilege isolation. CI also builds the three dedicated Docker targets.

## Provisioning contract

`PUT /internal/v1/organizations/{organization_id}`

The caller supplies two independent workload identities:

- `X-Serverless-Authorization: Bearer <google-id-token>` is validated by Cloud
  Run. Its audience is the exact `ACCOUNTING_PROVISIONING_URL`.
- `Authorization: Bearer <pymes-internal-jwt>` is validated by the application.
  Its audience is `accounting-provisioning`, its `org_id` equals the path, it
  has the `service` role, and its lifetime is at most five minutes. The signed
  credential also contains mandatory `request_id`, `correlation_id` and `jti`;
  `actor_id` and `delegated_actor_id` are optional.

Required metadata:

- `Idempotency-Key`: 16–128 characters.
- `X-Request-ID`: exactly the signed JWT `request_id`.
- `X-Correlation-ID`: exactly the signed JWT `correlation_id`.
- `X-Payload-Digest`: lowercase SHA-256 of the canonical JSON body.

Canonical body:

```json
{"organization_id":"org_...","display_name":"Example organization"}
```

The digest is calculated over those compact JSON bytes in that field order,
without a trailing newline.

The first successful request returns
`201 {"organization_id":"org_...","status":"ready"}`. An exact replay returns
`200` with the same result. Reusing a key with a different body returns
`409 IDEMPOTENCY_KEY_REUSED` before mapping or schema changes. Invalid identity
returns `401 UNAUTHORIZED_SERVICE`; invalid metadata returns
`400 VALIDATION_ERROR`. A pre-existing conflicting deterministic mapping
returns `409 ORGANIZATION_MAPPING_CONFLICT`.

Provisioning is one organization-serialized transaction containing:

1. the deterministic organization-to-tenant mapping;
2. the minimal schema and chart/period seed;
3. restricted runtime grants and explicit DDL revocation;
4. a canonical admin-only idempotency receipt;
5. a metadata-only audit record.

The admin response never returns organization names, schema names or tenant
identifiers.

## Environment

`pymes-accounting-admin`:

- `ACCOUNTING_DEPLOY_ENV` (empty locally; exactly `stg` or `prd` in Cloud
  Run). This selects and fail-closes the expected accounting database,
  `pymes_v3_accounting_admin_<env>` session role,
  `pymes_v3_accounting_owner_<env>` effective owner and
  `pymes_v3_accounting_<env>` runtime grant target.
- `ACCOUNTING_ADMIN_OPERATION=serve` (already the admin image default)
- `ACCOUNTING_ADMIN_DATABASE_URL` (admin/migrator credential)
- `ACCOUNTING_RUNTIME_ROLE`
- `ACCOUNTING_OWNER_ROLE` when the connection must `SET LOCAL ROLE`
- `ACCOUNTING_TENANT_SCHEMA_MIGRATION_PATH` (defaults to
  `/app/migrations/002_headless_tenant_schema.up.sql`)
- `PYMES_INTERNAL_ISSUER`
- `PYMES_INTERNAL_JWKS_JSON`
- `PYMES_ENVIRONMENT`
- `PORT` (defaults to `8080`)

`pymes-accounting`:

- `ACCOUNTING_DATABASE_URL` (restricted runtime credential)
- `PYMES_INTERNAL_ISSUER`
- `PYMES_INTERNAL_JWKS_JSON`
- `PYMES_ENVIRONMENT`
- `PORT`

`pymes-accounting-migrate`:

- `PYMES_DEPLOY_ENV` (empty locally; exactly `stg` or `prd` in Cloud Run).
  This selects and fail-closes the expected accounting database and the
  `pymes_v3_accounting_migrate_<env>` session role. It is deliberately named
  differently from `ACCOUNTING_DEPLOY_ENV`: the shared migration binary reads
  the Pymes deployment boundary, while the dedicated accounting admin binary
  reads its own deployment boundary.
- `DATABASE_URL` (migrator credential using the exact Cloud SQL socket,
  database and owner-role option required by the selected environment).

`PYMES_ENVIRONMENT` is an authentication-mode setting (`development`, `test`
or a deployed environment); it is not a database-selection control and must
not be substituted for either deployment variable above.

Apply the headless migrations before starting the runtime. Migration
`005_headless_reversal_integrity_reporting` adds the application-reversal
reason digest and the base reporting indexes. Migration
`006_headless_open_item_semantics` upgrades every registered tenant with
immutable open-item line/account identity, semantic application command
claims, exact historical indexes and fail-closed legacy validation. The
tenant-schema migration creates new organizations directly at the same final
shape. Runtime readiness requires the `006` migration record.

After migrations, run `pymes-accounting-admin` once with
`ACCOUNTING_ADMIN_OPERATION=sync-runtime-grants` before starting the runtime.
This reapplies minimum privileges for existing organizations, including
read-only access to the migration-version table required by readiness. The
runtime cannot insert, update or delete migration records.

The Pymes provisioning workload owns `ACCOUNTING_PROVISIONING_URL` and the
Cloud Run ID-token source; Open Accounting neither reads metadata-server
credentials nor forwards platform identity.

## Accounting event metadata

Every posting, reversal and application result contains:

- `event_id`, `command_id`, `organization_id`;
- `idempotency_key`, verified `request_id`, `correlation_id`;
- verified `actor_ref`, `workload_ref` and `token_id`;
- `source_version`, `snapshot_digest`, `status`, `occurred_at`;
- the operation-specific journal, open-item or application identifiers.

The signed request identity is persisted with the canonical response, so lost
responses and later replays return the original metadata rather than values
from the retry. `actor_ref` is selected only from signed claims in this order:
`delegated_actor_id`, `actor_id`, then the workload subject (`sub`).
`workload_ref`, `request_id`, `correlation_id` and `token_id` always retain the
signed `sub`, `request_id`, `correlation_id` and `jti`; body fields cannot
override them. Runtime and admin handlers reject a request whose
`X-Correlation-ID` differs from the credential.

The `*.completed` audit event is part of the same PostgreSQL transaction as
each posting, journal reversal, open-item application, application reversal,
period creation or period transition and its mutation receipt. Therefore an
audit insert failure rolls the entire mutation back, and a committed mutation
remains attributable even when the HTTP response receipt is never written.
The later handler-level write verifies the same canonical audit identity and
outcome; a conflicting duplicate fails closed instead of overwriting it.
Replay audit events are separate attempts and use the verified identity of the
current retry, while completed events retain the verified identity supplied to
the original atomic command.

## Open-item integrity and historical aging

Every open item stores the exact `journal_entry_line_id` and `account_id` that
created it. An application is accepted only when debit and credit items have a
non-empty equal `party_ref`, the same control account and currency, and enough
remaining balance. The database locks both items in a canonical order. A
journal cannot be reversed while any application touching one of its items is
active; the application must first be reversed. Reversals always create new
ledger evidence and never edit journal lines.

Application and reversal commands have semantic claims independent from their
HTTP idempotency keys. A new key for the same command returns the original
stored result, including both post-operation remaining amounts. A changed
source version, snapshot digest or normalized payload returns
`IDEMPOTENCY_KEY_REUSED` without mutation.

Amounts persisted as `numeric(28,8)` are validated from their original decimal
strings. More than eight fractional digits or an absolute value of `10^20` or
greater is rejected before PostgreSQL can round it. Open-item lines also
require a non-empty party reference.

Aging uses the journal `entry_date` and an inclusive `as_of` date. Its cutoff
is the exclusive UTC midnight at the start of the next day. Balances are
reconstructed from immutable application intervals
`[applied_at,reversed_at)` rather than today's cached `remaining_amount`.
Migration `006` aborts atomically if legacy line identity is ambiguous, party
or account control is inconsistent, current balances disagree with immutable
applications, an application predates either source journal, or historical
application intervals exceed the original amount.

The `006` downgrade is intentionally irreversible: removing line identity and
semantic claims would discard evidence required for safe retries. Take and
verify a database backup before upgrading. Applications or application
reversals committed before `006` have no trustworthy source version, snapshot
digest or canonical post-operation balances from which to invent a claim;
their existing HTTP key remains readable, but a new key for the same legacy
command fails closed with `IDEMPOTENCY_KEY_REUSED`.
