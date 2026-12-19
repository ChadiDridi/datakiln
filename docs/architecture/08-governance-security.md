# 08. Governance and security

## Identity

| Method | Phase | Notes |
|---|---|---|
| Local users | v0.1 | Password hashed with Argon2id; lockout after repeated failures; optional TOTP second factor (v0.2) |
| API tokens | v0.1 | For CLI, CI and service accounts; shown once, stored as a SHA-256 hash, scoped, expiring |
| OIDC single sign-on | v0.2 | Keycloak, Microsoft Entra ID, Google, any compliant provider; group claims map to Datakiln groups |
| LDAP and Active Directory | v0.2 | Bind authentication and group sync; common in on-premises enterprises |

Sessions: short-lived signed access tokens (15 minutes) plus a refresh token stored
server-side and revocable. Browser tokens live in `HttpOnly`, `Secure`, `SameSite=Strict`
cookies; state-changing requests also need a CSRF token.

## Authorization

Two layers.

**Platform roles** (role-based, bound to a principal at a scope):

| Role | Can |
|---|---|
| `admin` | Everything, including users, settings, workers |
| `workspace_owner` | Manage members and projects in a workspace |
| `developer` | Create and edit connections, pipelines, jobs; run in dev |
| `operator` | Run, rerun, cancel, backfill; read logs; cannot edit |
| `analyst` | Use the SQL editor and endpoint within data grants |
| `viewer` | Read-only on pipelines, runs and catalog metadata |

Scopes: installation → workspace → project. A binding at a scope applies below it.
Principals: users, groups, service accounts.

**Data grants** (catalog privileges, v0.2): `USE`, `SELECT`, `MODIFY`, `CREATE`, `OWN` on
catalogs, schemas and tables, enforced by the SQL gateway and by pipelines (a pipeline
runs as its owner or a service account and needs `SELECT` on what it reads and `MODIFY` on
what it writes). v0.3 adds column masks and row filters as SQL expressions attached to
tables and applied in the session's logical plan.

Using a connection in a pipeline needs the `use` permission on that connection, so
developers can use a production database without seeing its password.

Authorization checks live in one module (`kiln-auth::authorize(principal, action,
resource)`), called by every API handler and the SQL gateway; there is no other path to
data.

## Secrets

- Connection secret fields (passwords, keys, tokens) are encrypted with **envelope
  encryption**: a random data key per secret encrypts the value with AES-256-GCM; the data
  key is encrypted by the master key.
- Master key sources: a file or environment variable (default, generated at install),
  HashiCorp Vault transit, or a cloud or hardware KMS (v0.2). Key rotation re-wraps data
  keys without re-encrypting values.
- Alternatively a connection field can reference an external secret
  (`vault://kv/data/crm#password`), resolved at run time and never stored.
- Secrets are never returned by the API (write-only fields), never logged, and only sent
  to the worker that runs the task, inside the mTLS channel, held in memory and zeroized
  after use (`zeroize` crate).

## Audit log

Append-only table recording: logins and failures, every mutating API call (actor, action,
resource, before and after hashes), permission changes, secret reads by workers, SQL
statements, data exports from the Studio. Retention configurable; export to syslog or a
SIEM (JSON lines over TCP or file). Rows are hash-chained so tampering is detectable.

## Network and transport

- TLS on all listeners (HTTP, Postgres wire, Flight SQL); certificates from files or
  generated self-signed for trials.
- Server ↔ worker: mutual TLS. Workers register with a one-time join token and receive a
  certificate.
- Workers only make outbound connections to servers, so they can run in restricted zones.

## Custom code

- **WebAssembly steps and functions (v0.2):** run in `wasmtime` with memory limits, fuel
  (CPU) limits, no file system or network unless granted. Batches pass as Arrow IPC buffers
  in the module's memory. Modules are versioned and hashed.
- **Python steps (v0.2):** through the plugin protocol in a separate process, optionally in
  a container; disabled by default.
- **Shell tasks:** disabled by default; an administrator must enable them per worker label.

## Data lineage (v0.2)

- Built from the IR at compile time, not from parsing logs: every output column of every
  step knows its input columns and the kind of transformation (copy, expression, aggregate,
  join key, filter).
- Stored per pipeline version and linked to catalog tables, so lineage crosses pipelines
  through shared tables ("where does `mart.daily.revenue` come from?").
- SQL steps and SQL tasks get lineage from DataFusion's logical plan of the query.
- Emitted as **OpenLineage** events at run start and end, for tools such as Marquez.

## Data quality (v0.2)

| Rule | Example |
|---|---|
| Not null, unique, accepted values, range, regular expression | `email` not null and matches a pattern |
| Referential | every `orders.customer_id` exists in `customers` |
| Freshness | table updated in the last 26 hours |
| Volume | row count within 30% of the 7-day average |
| Custom SQL | a query returning failing rows |

- Rules run inside pipelines (`transform.validate`, row-level with reject) or as checks on
  tables after a commit (dataset-level).
- Severity: `warn` (record), `fail` (fail the run before commit), `quarantine` (send rows
  to a quarantine table).
- Results are stored per run with sample failing rows, and shown as trends in the catalog.

## Supply chain

- `cargo-deny` and `cargo-audit` in CI; dependency licences checked.
- Reproducible release builds, SBOM (CycloneDX), signatures with cosign, checksums.
- Security policy with a private disclosure address and supported versions.
