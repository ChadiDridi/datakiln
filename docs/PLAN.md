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
- [ ] Benchmark harness and first published results (scenario S1 in
      [10-implementation](architecture/10-implementation.md))
- [ ] Shared subplans run once (a "tee") instead of once per consumer; today, a step whose
      output feeds two branches is computed for each branch. That is wasteful, and only
      correct when the steps are deterministic: a dedupe without `order_by`, or `now()` or
      `random()` in an expression, can give different rows to different branches
- [ ] JSON Schema for the spec, for editor validation

Deviation from the architecture, on purpose: phase 1 keeps the compiler and the engine in
one crate (`kiln-engine`) and uses DataFusion logical plans as the intermediate
representation. The separate, serializable IR described in
[04-compiler-and-engine](architecture/04-compiler-and-engine.md) is introduced in phase 3,
when the server sends compiled pipelines to workers.

### Phase 2: lakehouse and databases

- Delta Lake tables (append, overwrite, merge on keys), time travel, a local catalog
  (`catalog.schema.table`)
- Postgres, MySQL and SQL Server sources and sinks, with filter and projection pushdown and
  parallel extraction
- Incremental loads with watermarks stored between runs
- S3 and MinIO storage

### Phase 3: server and Studio

- `datakiln serve`: REST API, run history, logs, schedules (cron), retries
- Studio: the web canvas, configuration panels, schema on every port, data preview, SQL
  editor, runs page
- Users, roles, encrypted connection secrets, audit log

### Phase 4: enterprise on premises

- High availability (Postgres metadata, several workers), OIDC and LDAP
- CDC for Postgres and MySQL, SCD type 2, Kafka source and sink
- Postgres wire protocol and Arrow Flight SQL for BI tools
- Data quality dashboards, column lineage, Talend job importer

### Phase 5: scale out

- Distributed execution of a single query or pipeline
- Iceberg tables, Kubernetes worker autoscaling

## How to measure progress

- `cargo test --workspace` is green on every commit (CI).
- Each phase adds benchmark scenarios; results are published with the hardware used,
  including the cases where Datakiln is slower than the alternatives.
