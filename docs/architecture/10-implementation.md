# 10. Implementation

## Repository layout

```
datakiln/
├── Cargo.toml                 # workspace
├── crates/
│   ├── kiln-core/             # ids, errors, configuration, shared utilities
│   ├── kiln-types/            # Datakiln types, Arrow mapping, type matrix tests
│   ├── kiln-spec/             # pipeline and job specs, serde, versions, JSON Schema generation
│   ├── kiln-expr/             # expression parsing and typing, Datakiln function library
│   ├── kiln-ir/               # IR data structures and serialization
│   ├── kiln-compiler/         # spec → IR, validation, type checking, optimizer
│   ├── kiln-engine/           # IR → DataFusion, custom operators (Tee, Split, TryProject, Lookup, Dedupe, Sink), runtime
│   ├── kiln-connector-api/    # connector traits, capabilities, conformance kit
│   ├── kiln-connectors/
│   │   ├── postgres/  mysql/  mssql/  files/  excel/  s3/  delta/   # v0.1
│   │   └── rest/  sftp/  oracle/  kafka/                             # later
│   ├── kiln-plugin/           # plugin host and protocol (gRPC + Arrow Flight)
│   ├── kiln-lakehouse/        # TableFormat trait, Delta implementation, catalog logic, maintenance
│   ├── kiln-sql/              # SQL gateway: sessions, pgwire, Flight SQL, pg_catalog layer
│   ├── kiln-meta/             # metadata store: repositories, migrations (SQLite and Postgres)
│   ├── kiln-auth/             # users, tokens, OIDC, LDAP, RBAC, authorize()
│   ├── kiln-secrets/          # envelope encryption, Vault and KMS backends
│   ├── kiln-scheduler/        # triggers, run state machine, queue, leases, leadership
│   ├── kiln-worker/           # task runner, slots, heartbeats, local executor
│   ├── kiln-server/           # axum REST and WebSocket, gRPC control service, static Studio
│   ├── kiln-lineage/          # column lineage from IR, OpenLineage emitter
│   ├── kiln-quality/          # rules, evaluation, results
│   ├── kiln-talend/           # Talend job importer
│   └── kiln-cli/              # clap commands
├── bin/datakiln/              # the single binary: wires everything, subcommands
├── studio/                    # React app
├── plugins/jdbc-bridge/       # Java plugin (v0.2)
├── proto/                     # gRPC definitions
├── bench/                     # benchmark harness and datasets scripts
├── tests/e2e/                 # end-to-end tests (API and Studio)
├── deploy/                    # Dockerfile, compose files, Helm chart (v0.3)
└── docs/
```

### Dependency rules

```mermaid
flowchart BT
  core[kiln-core] --- types[kiln-types]
  spec[kiln-spec] --> types
  expr[kiln-expr] --> types
  ir[kiln-ir] --> expr
  capi[kiln-connector-api] --> types
  compiler[kiln-compiler] --> spec
  compiler --> ir
  compiler --> capi
  engine[kiln-engine] --> ir
  engine --> capi
  connectors[kiln-connectors/*] --> capi
  lakehouse[kiln-lakehouse] --> capi
  sql[kiln-sql] --> engine
  sql --> lakehouse
  meta[kiln-meta] --> core
  scheduler[kiln-scheduler] --> meta
  worker[kiln-worker] --> engine
  server[kiln-server] --> compiler
  server --> scheduler
  server --> sql
  server --> auth[kiln-auth]
  bin[bin/datakiln] --> server
  bin --> worker
  bin --> connectors
  bin --> lakehouse
```

- The engine and compiler never depend on the server, the metadata store or HTTP. They run
  in `datakiln run --local` and in tests without a server.
- Connectors depend only on `kiln-connector-api` (and their drivers). Each connector is a
  Cargo feature of the binary, so slim builds are possible.
- Only `kiln-meta` contains SQL for the metadata store.

### Main dependencies

| Need | Crate |
|---|---|
| Async runtime | `tokio` |
| Query engine, Arrow | `datafusion`, `arrow`, `parquet` |
| Lakehouse | `deltalake`, `object_store` |
| HTTP, WebSocket | `axum`, `tower`, `tower-http` |
| gRPC | `tonic`, `prost`, `arrow-flight` |
| Postgres wire protocol | `pgwire` |
| Metadata access | `sqlx` (SQLite and Postgres, compile-time checked queries) |
| Serialization | `serde`, a maintained YAML crate (`serde_yaml` is archived; choose a successor **(to verify)**), `rmp-serde`, `schemars` |
| SQL parsing | `sqlparser` (through DataFusion) |
| Auth | `argon2`, `jsonwebtoken`, `openidconnect`, `ldap3` |
| Crypto | `aes-gcm`, `rand`, `zeroize`, `rustls` |
| CLI | `clap` |
| Observability | `tracing`, `tracing-subscriber`, `opentelemetry-otlp`, `metrics` + Prometheus exporter |
| WebAssembly | `wasmtime` |
| Git | `gix` |
| Allocator | `mimalloc` |
| Tests | `insta` (snapshots), `proptest`, `testcontainers`, `criterion` |

## Metadata store schema

The same logical schema on SQLite and Postgres (written here in Postgres syntax; the SQLite migrations use equivalent types; JSON stored as `jsonb`
on Postgres and `text` with JSON functions on SQLite). Primary keys are UUIDv7 (time
ordered). Key tables:

```sql
CREATE TABLE workspaces (id uuid PRIMARY KEY, name text NOT NULL UNIQUE, created_at timestamptz NOT NULL);
CREATE TABLE projects (id uuid PRIMARY KEY, workspace_id uuid NOT NULL REFERENCES workspaces,
  name text NOT NULL, git_repo jsonb, created_at timestamptz NOT NULL, UNIQUE (workspace_id, name));
CREATE TABLE environments (id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES projects,
  name text NOT NULL, overrides jsonb NOT NULL DEFAULT '{}', UNIQUE (project_id, name));

CREATE TABLE users (id uuid PRIMARY KEY, username text NOT NULL UNIQUE, email text, display_name text,
  password_hash text, auth_source text NOT NULL, disabled boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL);
CREATE TABLE groups (id uuid PRIMARY KEY, name text NOT NULL UNIQUE, external_id text);
CREATE TABLE group_members (group_id uuid REFERENCES groups, user_id uuid REFERENCES users,
  PRIMARY KEY (group_id, user_id));
CREATE TABLE role_bindings (id uuid PRIMARY KEY, principal_type text NOT NULL, principal_id uuid NOT NULL,
  role text NOT NULL, scope_type text NOT NULL, scope_id uuid);
CREATE TABLE api_tokens (id uuid PRIMARY KEY, principal_id uuid NOT NULL, token_hash bytea NOT NULL UNIQUE,
  scopes jsonb NOT NULL, expires_at timestamptz, last_used_at timestamptz);

CREATE TABLE secrets (id uuid PRIMARY KEY, ciphertext bytea NOT NULL, nonce bytea NOT NULL,
  wrapped_key bytea NOT NULL, key_id text NOT NULL, created_at timestamptz NOT NULL);
CREATE TABLE connections (id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES projects,
  name text NOT NULL, connector_type text NOT NULL, config jsonb NOT NULL,   -- secret fields hold secret ids
  max_connections int NOT NULL DEFAULT 8, UNIQUE (project_id, name));

CREATE TABLE pipelines (id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES projects,
  name text NOT NULL, draft jsonb, current_version int, locked_by uuid, locked_until timestamptz,
  UNIQUE (project_id, name));
CREATE TABLE pipeline_versions (pipeline_id uuid REFERENCES pipelines, version int,
  spec jsonb NOT NULL, spec_hash bytea NOT NULL, message text, git_commit text,
  created_by uuid NOT NULL, created_at timestamptz NOT NULL, PRIMARY KEY (pipeline_id, version));
CREATE TABLE jobs (id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES projects, name text NOT NULL,
  current_version int, UNIQUE (project_id, name));
CREATE TABLE job_versions (job_id uuid REFERENCES jobs, version int, spec jsonb NOT NULL,
  created_by uuid NOT NULL, created_at timestamptz NOT NULL, PRIMARY KEY (job_id, version));
CREATE TABLE schedules (id uuid PRIMARY KEY, job_id uuid NOT NULL REFERENCES jobs, kind text NOT NULL,
  config jsonb NOT NULL, timezone text, paused boolean NOT NULL DEFAULT false, next_tick_at timestamptz);

CREATE TABLE runs (id uuid PRIMARY KEY, job_id uuid REFERENCES jobs, job_version int,
  pipeline_id uuid, pipeline_version int,              -- single-pipeline runs
  environment_id uuid, trigger text NOT NULL, schedule_id uuid, logical_date timestamptz NOT NULL,
  params jsonb NOT NULL DEFAULT '{}', status text NOT NULL, backfill_id uuid,
  created_by uuid, created_at timestamptz NOT NULL, started_at timestamptz, ended_at timestamptz,
  UNIQUE (schedule_id, logical_date));
-- schedule_id is set only on runs created by a schedule tick, so a tick runs at most once.
-- Manual runs, reruns of a tick and backfill runs have schedule_id NULL (NULLs never conflict
-- in Postgres or SQLite); backfill runs carry backfill_id. Retries are new task_attempts, not new runs.
CREATE TABLE task_attempts (id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES runs, task_key text NOT NULL,
  attempt int NOT NULL, status text NOT NULL, priority int NOT NULL DEFAULT 0,
  required_labels jsonb NOT NULL DEFAULT '[]', worker_id uuid, lease_generation int NOT NULL DEFAULT 0,
  lease_expires_at timestamptz, queued_at timestamptz NOT NULL, started_at timestamptz, ended_at timestamptz,
  error jsonb, UNIQUE (run_id, task_key, attempt));
CREATE INDEX task_attempts_queue ON task_attempts (status, priority DESC, queued_at);
CREATE TABLE step_metrics (attempt_id uuid REFERENCES task_attempts, step_id text,
  rows_in bigint, rows_out bigint, rows_rejected bigint, bytes_out bigint,
  duration_ms bigint, peak_memory bigint, spilled_bytes bigint, PRIMARY KEY (attempt_id, step_id));
CREATE TABLE run_logs (attempt_id uuid REFERENCES task_attempts, seq bigint, ts timestamptz,
  level text, step_id text, message text, PRIMARY KEY (attempt_id, seq));   -- large logs offloaded to files
CREATE TABLE pipeline_state (pipeline_id uuid, step_id text, state jsonb NOT NULL,
  run_id uuid NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY (pipeline_id, step_id));
CREATE TABLE pipeline_state_history (pipeline_id uuid, step_id text, run_id uuid, state jsonb, updated_at timestamptz);
CREATE TABLE workers (id uuid PRIMARY KEY, name text, version text, labels jsonb, slots int,
  memory_bytes bigint, last_heartbeat_at timestamptz, status text);

CREATE TABLE catalogs (id uuid PRIMARY KEY, name text UNIQUE NOT NULL, storage_root text NOT NULL, owner_id uuid);
CREATE TABLE schemas (id uuid PRIMARY KEY, catalog_id uuid REFERENCES catalogs, name text NOT NULL,
  owner_id uuid, comment text, UNIQUE (catalog_id, name));
CREATE TABLE tables (id uuid PRIMARY KEY, schema_id uuid REFERENCES schemas, name text NOT NULL,
  format text NOT NULL, location text NOT NULL, managed boolean NOT NULL, columns jsonb NOT NULL,
  partitioning jsonb, owner_id uuid, comment text, tags jsonb, last_version bigint,
  UNIQUE (schema_id, name));
CREATE TABLE grants (principal_type text, principal_id uuid, privilege text, object_type text, object_id uuid,
  granted_by uuid, granted_at timestamptz, PRIMARY KEY (principal_type, principal_id, privilege, object_type, object_id));
CREATE TABLE lineage_edges (pipeline_id uuid, pipeline_version int, from_ref text, from_column text,
  to_ref text, to_column text, kind text);
CREATE TABLE quality_rules (id uuid PRIMARY KEY, table_id uuid, pipeline_id uuid, kind text, config jsonb, severity text);
CREATE TABLE quality_results (rule_id uuid, run_id uuid, passed boolean, failing_rows bigint,
  sample jsonb, evaluated_at timestamptz);
CREATE TABLE audit_log (seq bigserial PRIMARY KEY,   -- INTEGER PRIMARY KEY AUTOINCREMENT on SQLite
  ts timestamptz NOT NULL, actor_id uuid, actor_ip text,
  action text NOT NULL, resource text, details jsonb, prev_hash bytea, hash bytea NOT NULL);
```

Migrations are versioned SQL files per backend, applied by `datakiln migrate` and at
server start, never edited after release.

## Worker protocol

```proto
syntax = "proto3";
package datakiln.worker.v1;

service Control {
  rpc Register(RegisterRequest) returns (RegisterResponse);             // join token → certificate, worker id
  rpc LeaseTask(LeaseRequest) returns (LeaseResponse);                  // long poll up to 20 s
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);          // extends leases, returns cancel requests
  rpc ReportProgress(stream ProgressEvent) returns (ProgressAck);       // metrics, logs, step counts
  rpc AuthorizeCommit(CommitRequest) returns (CommitDecision);          // fencing check before each sink commit
  rpc CompleteTask(CompleteRequest) returns (CompleteResponse);         // result, final metrics, new pipeline state
}

message LeaseRequest  { string worker_id = 1; uint32 free_slots = 2; repeated string labels = 3; }
message LeaseResponse { repeated TaskAssignment tasks = 1; }
message TaskAssignment {
  string attempt_id = 1; uint32 lease_generation = 2;
  bytes ir = 3;                          // MessagePack IrPipeline
  map<string, bytes> secrets = 4;        // resolved secret values, only for this task
  map<string, bytes> state = 5;          // pipeline state per step
  RunContext context = 6;                // run id, logical date, params, limits
}
message CommitRequest  { string attempt_id = 1; uint32 lease_generation = 2; string sink_step = 3; }
message CommitDecision { bool allowed = 1; string reason = 2; }
```

In all-in-one mode the same `Control` trait is implemented by an in-process adapter (no
network, no TLS).

## Observability

| Signal | Implementation |
|---|---|
| Logs | `tracing` with JSON output; run logs also stored per attempt and streamed to the Studio |
| Traces | OpenTelemetry (OTLP export, off by default); spans for API requests, compile, each task and each operator group |
| Metrics | Prometheus endpoint: runs by status, task duration histograms, rows and bytes per connector, queue depth and wait time, worker slots used, memory pool usage, spill bytes, SQL query latency, preview latency |
| Health | `/health/live` (process), `/health/ready` (metadata store reachable, migrations applied, leader known) |
| Per-step metrics | rows in, out, rejected; bytes; duration; peak memory; spill — shown on the canvas for each run |

## Configuration

One TOML file plus environment variables (`DATAKILN_` prefix override any key). Example:

```toml
[server]
listen = "0.0.0.0:8080"
public_url = "https://datakiln.example.local"

[metadata]
url = "sqlite://data/meta.db"          # or postgres://...

[storage]
lake_root = "file://data/lake"         # or s3://bucket/prefix
scratch_dir = "data/scratch"

[worker]
slots = 4
memory_limit = "70%"
scratch_limit = "100GB"

[security]
master_key_file = "data/master.key"
```

Settings that weaken security (plain HTTP on a non-loopback address, shell tasks, disabled
authentication) require explicit flags and are shown as warnings in the admin page.

## Testing

| Level | What | Tools |
|---|---|---|
| Unit | Functions, type mappings, expression typing, state machine transitions | `cargo test`, `proptest` |
| Compiler golden tests | Spec → IR and spec → physical plan snapshots for a library of pipelines | `insta` |
| Engine | Operator correctness against a reference (DuckDB or plain Rust) on generated data, including nulls, empty inputs, skew | `proptest`, differential tests |
| Connectors | Conformance kit against real systems in containers | `testcontainers` |
| Fault injection | Kill a worker mid-run, drop the network during commit, fill the disk, exhaust memory; assert no duplicates and correct state | custom harness |
| Fuzzing | Spec parser, expression parser, Talend parser, Postgres wire messages | `cargo-fuzz` |
| API | Contract tests generated from OpenAPI | `schemathesis` |
| End to end | Studio flows: create connection, build pipeline, preview, run, see table | Playwright |
| Talend importer | Corpus of exported jobs → expected pipelines and reports | snapshots |

CI: format, clippy (deny warnings), unit and integration tests, conformance for changed
connectors, Studio lint, type check and build, licence and advisory checks.

## Benchmarks

The benchmark harness (`bench/`) runs fixed scenarios on fixed hardware nightly and on
release candidates; results are published in the repository and a regression of more than
10% fails the release.

| Scenario | Data | Measure |
|---|---|---|
| S1 File ETL | Synthetic customers CSV, 1M, 10M and 100M rows, 5% dirty rows | CSV → derive, cast with rejects, dedupe → Delta; end-to-end time, peak memory |
| S2 Database ETL | TPC-H SF10 in Postgres (generated with `tpchgen-rs` **(to verify)**) | orders ⋈ customer ⋈ nation → aggregate → Postgres table |
| S3 Incremental merge | 1M changed rows into a 100M-row Delta table | merge time, files touched |
| S4 Preview latency | S1 and S2 pipelines | p50 and p95 per step, cold and warm cache |
| S5 SQL endpoint | TPC-H 22 queries on SF10 Delta | per query time through Postgres wire protocol |

Comparisons published with full configuration: Apache Hop, the last Talend Open Studio
release, Spark in local mode, and DuckDB as a reference for the single-node ceiling.
