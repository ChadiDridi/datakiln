# Datakiln plan

This is the working plan: what Datakiln is for, what is built, and the order of the next
steps. The full design is in [architecture](architecture/README.md); this page links to it
instead of repeating it.

## The goal

An open-source data platform that a company can run on its own servers to replace Talend
and Informatica for data integration, and to cover the core of what it would otherwise buy
Snowflake or Databricks for:

- **Low code.** Pipelines are designed on a canvas. Every canvas is a readable YAML file
  that can live in Git, so engineers can review and automate them.
- **Fast.** A vectorized, multi-core engine in Rust (Apache Arrow and Apache DataFusion),
  not the JVM. Data is stored in open columnar formats (Parquet now, Delta Lake next).
- **Analytics on large data.** SQL over the stored tables, from the CLI now and from BI
  tools through a Postgres-compatible endpoint later.
- **Fresh data.** Incremental loads, then change data capture (CDC) from databases, then
  streaming from Kafka.

## What "billions of rows, real time" means here

These goals shape the design, but they are reached in stages and every number will come
from a published benchmark, not from a promise.

| Goal | How Datakiln gets there | When |
|---|---|---|
| Analytical queries over billions of rows | Columnar Parquet storage, partition and row-group pruning, vectorized multi-core execution, spilling to disk when memory is short. One large server goes a long way; distributed execution of one query comes later | Single server now; distributed in phase 5 |
| Pipelines over billions of rows | Same engine; sources and sinks stream Arrow batches with backpressure, so memory stays bounded | Files now (measured up to 10 million rows so far); databases in phase 2 |
| Data freshness in seconds to minutes | Incremental loads (watermarks) first, then CDC from Postgres and MySQL, then Kafka micro-batches | Phases 2 to 4 |
| Transactional (OLTP) workloads | Out of scope. Datakiln reads from transactional databases; it does not replace them | — |

## Phases

Each phase ends with something a user can install and use.

### Phase 1: engine and CLI (in progress)

The core that everything else uses. Built in this repository so far:

- [x] Pipeline spec (YAML), typed parameters, graph validation with located errors
- [x] Compiler from spec to DataFusion plans, with the schema of every port known before
      the run
- [x] Steps: CSV, Parquet and JSON sources; select, derive, filter, cast (with formats and
      a reject port), validate (rules with a reject port), join, lookup (with a reject
      port), aggregate, sort, dedupe, union, SQL; Parquet, CSV and JSON sinks
- [x] Java date patterns (`dd/MM/yyyy`) accepted for Talend and Informatica migrations
- [x] Staged writes: outputs become visible only when every sink of the run succeeded
- [x] Memory budget with spilling, configurable scratch directory (sort and dedupe of
      10 million rows verified in 1 GB; small budgets fail rather than spill further; hash
      joins not yet covered)
- [x] CLI: `validate`, `run`, `preview`, `sql`, `steps`, `gen-orders`
- [x] Benchmark harness and first published results (scenario S1 in
      [10-implementation](architecture/10-implementation.md)), plus TPC-H SF10, both against
      DuckDB on the same machine ([bench/RESULTS.md](../bench/RESULTS.md))
- [x] Shared outputs computed once per run: an output read by several consumers is
      spilled once to Arrow IPC files in the run's scratch directory (tested with
      `random()` feeding two sinks). A streaming tee without the disk round trip is a later
      optimization
- [ ] JSON Schema for the spec, for editor validation

Deviation from the architecture, on purpose: phase 1 keeps the compiler and the engine in
one crate (`kiln-engine`) and uses DataFusion logical plans as the intermediate
representation. The separate, serializable IR described in
[04-compiler-and-engine](architecture/04-compiler-and-engine.md) is introduced in phase 3,
when the server sends compiled pipelines to workers.

### Phase 2: lakehouse and databases

- [x] Delta Lake tables in a warehouse directory (`schema.table`): `sink.lakehouse` with
      append, overwrite, merge on keys and error_if_exists, optional partitioning and
      schema evolution; `source.lakehouse` with time travel (`version`, `as_of`)
- [x] Delta sinks join the run's commit protocol: input staged during the run, one Delta
      commit per table after every sink succeeded (tested: a failed run leaves the table
      at the same version)
- [x] SQL over all lakehouse tables (`datakiln sql --warehouse`), `datakiln table list,
      history, optimize, vacuum`
- [x] Postgres source (binary `COPY` decoded into Arrow, projection and limit pushed into
      the query, parallel range-partitioned reads) and sink (append, overwrite, merge with
      `INSERT ... ON CONFLICT`, one transaction per run; tested: a failed overwrite leaves
      the table unchanged). Tested against Postgres 16 in CI
- [ ] Postgres TLS (connections are plain TCP for now), MySQL source and sink
- [x] Named connections file (`--connections`) with secrets from `${env.NAME}`
- [x] Incremental Postgres sources: watermark on a growing column, window fixed when the
      run starts, saved only after every sink committed (`--state-dir`)
- [ ] Incremental lakehouse and file sources
- [x] Lakehouse warehouse on S3 (`--warehouse s3://bucket/prefix`, tested against MinIO):
      tables, merge, time travel, listing, SQL
- [ ] File sources and sinks on S3; concurrent writers to one S3 table (untested)

### Phase 3: server and Studio

- [x] `datakiln serve`: REST API ([docs/api.md](api.md)), SQLite metadata store, versioned
      pipelines, run queue with history and logs (one run per pipeline at a time,
      interrupted runs failed on restart), cron schedules (tested: a schedule fires)
- [x] Users with roles (viewer, editor, admin), bearer tokens hashed at rest, Argon2id
      passwords, AES-256-GCM connection secrets that are write-only, audit log (tested:
      every route refuses missing and forged tokens, secrets absent from every response
      and from the database file in clear)
- [x] Server hardening: binds 127.0.0.1 by default, file paths confined to data roots
      (tested with `..`, absolute paths and symbolic links), read-only SQL (tested: DDL,
      DML, COPY, SET, file URLs refused), `${env.}` refused in server connections
- [x] Cancelling running runs: stops before commit, nothing committed (tested, also across
      processes)
- [ ] LDAP / OIDC sign-in, login rate limiting
- [x] Studio (React, React Flow; embedded with `--features studio`): pipeline canvas with
      reject edges, step palette, step configuration, schemas on every port after
      validation, preview, save with versions, runs with logs, schedules, catalog, SQL
      editor, admin (connections, secrets, users, audit). Checked in a browser against a
      live server; no automated UI tests in CI yet (CI type-checks and builds it)

### Phase 4: enterprise on premises

- [x] Several workers sharing a queue with leases (`datakiln worker`, same host and data
      directory): immediate-transaction claims, 30 s leases renewed every 10 s, expired
      leases reaped, late finishes ignored, schedules fired once by compare-and-set
      (tested: 200 runs claimed by two processes, none twice; real processes: 12 runs over
      two workers, a worker killed with SIGKILL had its run failed after its lease)
- [ ] Postgres metadata store, for workers on several hosts
- [x] Postgres wire protocol endpoint for BI tools (`serve --pg-bind`): sign-in with a
      Datakiln editor's password or API token, read-only (tested with a real client:
      DDL, DML, COPY refused; prepared statements work); lakehouse tables refreshed every
      10 s. No TLS on this endpoint yet
- [x] Change data capture from Postgres (`source.postgres_cdc`): logical slot with
      `test_decoding`, changes peeked during the run, slot advanced only after every sink
      committed (tested: a failed run re-reads the same changes); Delta merge applies
      deletes with `delete_when`
- [x] SCD type 2 (`sink.lakehouse` mode `scd2`): one Delta merge closes changed versions
      and inserts new ones, optional closing of keys missing from a snapshot (tested)
- [x] Kafka source and sink (`source.kafka`, `sink.kafka`, tested against Redpanda): each
      run reads the records between the saved offsets and the end offsets seen at start,
      text or JSON into typed columns; offsets saved after commit (tested: a failed run
      re-reads); sink produces JSON rows keyed by a column, at least once
- [x] Data quality results per run: rows per sink, rejected rows (sinks fed by a `reject`
      port), rows dropped by `on_error: drop`, counted by the execution that wrote them;
      `expect: {min_rows, max_rows}` on sinks checked before commit (tested: a failed check
      commits nothing); `GET /api/pipelines/{name}/quality`
- [x] Table lineage per run (files, lakehouse tables, Postgres tables, Kafka topics) and
      `GET /api/lineage` (tested). Postgres `query` sources are recorded as `query`
- [ ] Talend job importer (subset): not started; needs real Talend job exports to test against

### Phase 5: scale out

- [x] Distributed execution of a single SQL query across query workers
      (`datakiln query-worker`, `datakiln sql --workers`, on datafusion-distributed 5):
      stages and shuffles over gRPC, shared-token auth (tested: two worker processes,
      TPC-H q01, q03, q09, q18 at SF1 give the same results as one machine; wrong token
      refused). Lakehouse tables and pipeline runs are not distributed yet
- [x] Container image (multi-stage, Studio embedded, non-root) and Helm chart: server with
      run workers in the same pod, query workers as a StatefulSet (tested on a local kind
      cluster: fresh install with no restarts, pipeline runs executed by the worker
      containers, a distributed query across both query-worker pods matching the local
      result)
- [x] [Comparison](comparison.md) with published results for DuckDB, ClickHouse,
      Snowflake, Databricks (ClickBench, TPC-DS 100 TB) and the benchmark terms of
      Informatica and Talend; sources checked, DataFusion shown as an engine proxy only.
      Datakiln itself has not run ClickBench or TPC-DS
- [x] [Studio guide](studio.md) with screenshots of every screen, taken from the container
      image with a reproducible demo ([examples/studio-demo](../examples/studio-demo))
- [ ] Iceberg tables: blocked; `iceberg-datafusion` 0.11 targets DataFusion 54, Datakiln is on 55

## How to measure progress

- `cargo test --workspace` is green on every commit (CI).
- Each phase adds benchmark scenarios; results are published with the hardware used,
  including the cases where Datakiln is slower than the alternatives.
