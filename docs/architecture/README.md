# Datakiln architecture

Datakiln (working name) is an open-source, on-premises, low-code data platform written in Rust.
It lets teams design data pipelines visually, run them on a vectorized engine,
store the results in an open lakehouse and query them with SQL, all from a single binary.

This folder describes the whole product, from the high level down to code-level contracts.

## Reading order

| # | Document | Level | Content |
|---|---|---|---|
| 01 | [Scope and goals](01-scope-and-goals.md) | Product | Positioning, goals, non-goals, quality targets, full capability map |
| 02 | [System overview](02-system-overview.md) | High | System context, containers, deployment topologies, main flows |
| 03 | [Domain model and pipeline spec](03-domain-and-spec.md) | Medium | Concepts, pipeline and job specs, expressions, type system |
| 04 | [Compiler and engine](04-compiler-and-engine.md) | Medium to low | Compiler stages, IR, DAG execution, rejects, preview, memory |
| 05 | [Connectors](05-connectors.md) | Medium to low | Connector SDK, pushdown, write modes, delivery guarantees, CDC, plugins |
| 06 | [Orchestration](06-orchestration.md) | Medium to low | Jobs, schedules, run state machine, queue, leases, backfill |
| 07 | [Lakehouse and SQL](07-lakehouse-and-sql.md) | Medium | Storage, table formats, catalog, maintenance, SQL endpoint |
| 08 | [Governance and security](08-governance-security.md) | Medium | Identity, RBAC, secrets, audit, lineage, data quality, sandboxing |
| 09 | [Studio, API and CLI](09-studio-api-cli.md) | Medium | Web designer, REST and WebSocket API, CLI, Talend importer |
| 10 | [Implementation](10-implementation.md) | Low | Cargo workspace, metadata schema, worker protocol, observability, tests, benchmarks |
| 11 | [Decisions](11-decisions.md) | All | Architecture decision records |
| 12 | [Roadmap and risks](12-roadmap-and-risks.md) | Plan | Phases tied to components, risks, open questions |

## Conventions

- Diagrams use Mermaid and render on GitHub.
- "v0.1", "v0.2", "v0.3" refer to the phases in [12-roadmap-and-risks.md](12-roadmap-and-risks.md).
- Statements marked **(to verify)** depend on the state of a third-party library and must be
  checked before the related work starts.

## Third-party facts checked (December 2026)

These facts shape the design. They were checked against public sources and should be
re-checked when the related phase starts.

| Fact | Effect on the design | Source |
|---|---|---|
| As of iceberg-rust 0.10: reads, delete files on read and appends supported; row-level commits (RowDelta, Overwrite) and compaction (RewriteDataFiles) still groundwork. Releases 0.11 and 0.12 exist and were not checked **(to verify)** | Delta Lake is the first table format; Iceberg write comes later ([ADR-004](11-decisions.md#adr-004-delta-lake-first-iceberg-later)) | [Iceberg Rust 0.10.0 release](https://iceberg.apache.org/blog/apache-iceberg-rust-0.10.0-release/) |
| delta-rs (`deltalake` 0.32 at the time of checking; crates.io shows 1.1.2 on 2026-12-19, re-check the feature list) lists merge, update, delete, optimize (compaction) and Z-order as done; its best-practices page says deletion vectors are not supported, but may be stale **(to verify)**; writing application `txn` markers from delta-rs also **(to verify)** | Delta covers upserts and maintenance in v0.1; avoid features that need deletion vectors | [deltalake on docs.rs](https://docs.rs/crate/deltalake), [delta-rs best practices](https://delta-io.github.io/delta-rs/delta-lake-best-practices) |
| Secondary sources (SedonaDB docs, a DataFusion issue discussion) say hash join does not spill in released DataFusion versions, while sort, aggregation and sort-merge join do; a draft text conflicts **(to verify against DataFusion docs)** | Join strategy selection and an automatic retry with sort-merge join ([04](04-compiler-and-engine.md#memory-and-spilling)) | [SedonaDB memory management](https://sedona.apache.org/sedonadb/latest/memory-management/), [DataFusion issue 17267 discussion](https://go.mail-archive.com/github@datafusion.apache.org/msg126990.html) |
| The original `tiberius` SQL Server driver is effectively unmaintained; `tiberius-ng` is a maintained continuation | SQL Server connector built on `tiberius-ng` (to verify before v0.1) | [tiberius-ng announcement](https://users.rust-lang.org/t/tiberius-ng-a-maintained-continuation-of-the-tiberius-sql-server-driver/142157) |
| Pure-Rust Oracle drivers exist (Oracle's own `rust-oracledb` in beta, `oracle-rs` 0.1); the mature `oracle` crate needs the Oracle client libraries | Oracle moves to v0.2, pure-Rust driver if mature, JDBC bridge otherwise | [oracle-rs](https://github.com/stiang/oracle-rs), [oracledb on docs.rs](https://docs.rs/crate/oracledb/latest) |
| Talend `.item` job files are XML with no published schema | The Talend importer is reverse-engineered from a corpus of real jobs and covers a defined subset | [Qlik community: read .item file](https://community.qlik.com/t5/Talend-Studio/Read-item-file/td-p/2321778) |
