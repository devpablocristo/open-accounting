# Pymes Accounting headless boundary

This is the private accounting runtime used by Pymes v3.

- `bridge.go` owns application behavior and outbound ports.
- `http.go` is the private HTTP inbound adapter.
- `auth.go` validates short Ed25519 workload credentials.
- `internal/database/pymesaccounting` implements PostgreSQL adapters, explicit
  Pymes organization-to-tenant mapping, periods, receipts and open items.
- `cmd/pymes-accounting` is the only composition/lifecycle entrypoint.

The binary does not start the public Open Accounting API, UI, authentication,
invoicing, banking, payroll, inventory or Estonia-specific modules. Core
accounting and tenant repositories remain reused under the MIT license.
