# Datakiln server API

`datakiln serve` exposes a JSON API under `/api` and the Studio at `/`.

```sh
DATAKILN_ADMIN_PASSWORD='choose-one' datakiln serve --data-dir ./datakiln-data
# listening on http://127.0.0.1:7070
```

On first start the server creates the user `admin` (password from
`DATAKILN_ADMIN_PASSWORD`, or generated and printed once), a master key for secrets
(`<data-dir>/master.key`, or `DATAKILN_MASTER_KEY`), and the directories `files/`
(where pipelines read and write), `warehouse/`, `state/` and `scratch/`.

The server listens on `127.0.0.1` by default. To serve other machines, put a TLS reverse
proxy in front of it and pass `--bind`.

## Authentication

Every route except `GET /api/health` and `POST /api/login` needs
`Authorization: Bearer <token>`. Errors are `{"error": "<message>"}` with status 400, 401,
403, 404, 409 or 500.

| Role | Can |
|---|---|
| `viewer` | read pipelines, versions, runs, logs, schedules, catalog |
| `editor` | also save and delete pipelines, validate, preview, run, cancel queued runs, manage schedules, list connections, query SQL |
| `admin` | also manage users, connections and secrets, read the audit log |

| Method and path | Body | Returns |
|---|---|---|
| `POST /api/login` | `{name, password}` | `{token, user: {id, name, role}}`; the token lasts 12 hours |
| `POST /api/logout` | | revokes the token used |
| `GET /api/me` | | `{id, name, role}` |
| `GET /api/tokens` | | your tokens (never their values) |
| `POST /api/tokens` | `{name, expires_in_days?}` | `{token}`, shown once: for scripts and CI |
| `DELETE /api/tokens/{id}` | | |
| `GET /api/users` | | admin |
| `POST /api/users` | `{name, password, role}` | admin; passwords have at least 8 characters |
| `DELETE /api/users/{name}` | | admin |

## Pipelines

A pipeline is sent either as YAML text, `{"yaml": "..."}`, kept as written, or as a JSON
object with the same structure as the YAML, `{"spec": {...}}` (what the Studio edits). Saving
creates a new version; runs use the version current when they were queued.

| Method and path | Body | Returns |
|---|---|---|
| `GET /api/steps` | | `[{type, description}]` |
| `GET /api/pipelines` | | `[{name, version, updated_at, updated_by, last_run_status, last_run_at}]` |
| `GET /api/pipelines/{name}` | | `{name, version, yaml, spec}` |
| `PUT /api/pipelines/{name}` | `{yaml}` or `{spec}` | `{name, version}`; the spec must parse and `metadata.name` must equal `{name}` |
| `DELETE /api/pipelines/{name}` | | also deletes its schedules |
| `GET /api/pipelines/{name}/versions` | | `[{version, created_at, created_by}]` |
| `POST /api/validate` | `{yaml or spec, params?}` | `{valid, diagnostics: [{step, message}], warnings, ports: [{port, columns: [{name, data_type, nullable}]}], sinks: [{step, columns}]}` |
| `POST /api/preview` | `{yaml or spec, port, limit?, params?}` | `{columns: [{name, data_type}], rows: [{...}]}`; `port` is `step`, `step.port`, or a sink step (its input); at most 1000 rows |

Ports are written `step` (the `out` port) or `step.port` (e.g. `typed.reject`). Decimals
appear as strings in rows, so no digits are lost.

## Runs and schedules

| Method and path | Body | Returns |
|---|---|---|
| `POST /api/pipelines/{name}/runs` | `{params?}` | the run, status `queued` |
| `GET /api/runs?pipeline=&status=&limit=` | | newest first: `[{id, pipeline, version, status, trigger, params, created_at, created_by, started_at, finished_at, rows, error, report}]` |
| `GET /api/runs/{id}` | | one run; `report: {sources: [{step, dataset}], sinks: [{step, target, dataset, rows, rejects, millis}], dropped: [{step, rows}]}` |
| `GET /api/runs/{id}/logs` | | `[{ts, level, message}]` |
| `POST /api/runs/{id}/cancel` | | queued runs only |
| `GET /api/schedules` | | `[{id, pipeline, cron, params, enabled, next_at, last_run_id, created_by}]` |
| `POST /api/schedules` | `{pipeline, cron, params?}` | cron in UTC: five fields, or six with seconds first |
| `PATCH /api/schedules/{id}` | `{enabled}` | |
| `DELETE /api/schedules/{id}` | | |

| `GET /api/pipelines/{name}/quality?limit=` | | finished runs, newest first: `[{run_id, status, finished_at, check_failed, error, counts: {accepted, rejected, dropped, sinks, dropped_by}}]` |
| `GET /api/lineage?dataset=` | | `{pipelines, datasets: [{id, kind, connection, name}], edges: [{pipeline, direction (in, out), step, dataset, rows, run_id, finished_at}]}` from each pipeline's latest succeeded run; with `dataset` (e.g. `lakehouse:sales.orders`), only pipelines that read or write it |

A dataset id is `kind:name` or `kind:connection/name`: `file:/abs/path`,
`lakehouse:schema.table`, `postgres:crm/public.orders`, `kafka:events/orders`.
`check_failed` is true when a sink's `expect` bounds failed; such a run committed nothing.

Run status: `queued`, `running`, `succeeded`, `failed`, `cancelled`. At most one run per
pipeline runs at a time; `--max-runs` bounds the total. Runs left `running` by a stopped
server are marked failed at the next start.

## Connections and secrets

Connections are defined by admins. Their URLs are visible to editors, so passwords are
written as `${secret.NAME}` and stored separately with `PUT /api/secrets/NAME`. Secret values
are encrypted (AES-256-GCM) and can be written, never read back.

| Method and path | Body | Returns |
|---|---|---|
| `GET /api/connections` | | `[{name, type, url, updated_at, updated_by}]` (editor) |
| `PUT /api/connections/{name}` | `{type, url}` | `postgres` (e.g. `postgres://etl:${secret.crm_pw}@db:5432/crm`) or `kafka` (`kafka://host:9092[,host:9092]`) |
| `DELETE /api/connections/{name}` | | |
| `GET /api/secrets` | | names only |
| `PUT /api/secrets/{name}` | `{value}` | |
| `DELETE /api/secrets/{name}` | | |

## Catalog, SQL and audit

| Method and path | Body | Returns |
|---|---|---|
| `GET /api/catalog` | | `{warehouse, tables: [{name, version, columns}]}` |
| `GET /api/catalog/{schema.table}/history` | | Delta commits, newest first |
| `POST /api/sql` | `{query, limit?}` | `{columns, rows, millis}`; read-only (no DDL, DML, `COPY`, `SET`), at most 10 000 rows |
| `GET /api/audit?limit=` | | `[{ts, actor, action, target, detail}]` (admin) |

## SQL over the PostgreSQL protocol

`datakiln serve --pg-bind 127.0.0.1:5433` also accepts PostgreSQL clients (psql, BI
tools) for read-only SQL over the lakehouse:

```sh
psql "host=127.0.0.1 port=5433 user=admin dbname=datakiln"   # password, or an API token
```

Editors and admins may sign in. The password travels in clear text: keep the loopback
address or put TLS in front.

## Limits of this version

- One server process; the run queue lives in SQLite. Several workers sharing a queue are
  planned (phase 4); the `runs` table already records `claimed_by` and `lease_until`.
- Pipelines submitted through the API can only read and write files under the data roots
  (`--data-root`, default `<data-dir>/files`). Lakehouse tables go to the server's
  warehouse.
- No LDAP, OIDC or SSO yet; no rate limiting on login (passwords are hashed with Argon2id).
- Running runs cannot be cancelled yet.
