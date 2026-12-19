# 12. Roadmap and risks

## Phases

### First slice: walking skeleton (about 2 to 4 months)

The full v0.1 below is larger than a few months of work for one person. The first slice
proves the architecture end to end with the smallest feature set:

- Spec, compiler and IR with tees and reject ports.
- Engine on DataFusion with memory limits.
- Transforms: select, derive, cast (with reject), filter, join, aggregate, dedupe, SQL.
- Connectors: Postgres, CSV and Parquet files, Delta.
- `datakiln run --local` and an all-in-one server with manual runs, run history and logs.
- Studio: canvas, configuration panel, per-port schemas, preview.
- Benchmark scenario S1 published.

Everything else in v0.1 follows in increments.

### v0.1: Core (single node)

Goal: a team can install one binary, build pipelines visually, preview data, run and
schedule them, land data in the lakehouse and query it.

| Area | Content | Crates |
|---|---|---|
| Spec and compiler | Pipeline and job specs, validation, type checking, IR, pushdown, tees, rejects | `kiln-spec`, `kiln-expr`, `kiln-ir`, `kiln-compiler` |
| Engine | DataFusion integration, custom operators, memory limits, spill, join strategy with retry | `kiln-engine` |
| Transforms | select, derive, cast, filter, split, join, lookup, aggregate, sort, dedupe, union, pivot, unpivot, SQL, validate | `kiln-engine` |
| Connectors | Postgres, MySQL, SQL Server, CSV/JSON/Parquet files, Excel, S3/MinIO, Delta | `kiln-connectors/*` |
| Lakehouse | Delta managed tables, catalog, SQL editor (HTTP), time travel | `kiln-lakehouse`, `kiln-sql` |
| Orchestration | Manual and cron triggers, run state machine, retries, timeouts, incremental watermarks, notifications (email, webhook) | `kiln-scheduler`, `kiln-worker` |
| Studio | Designer, preview, connections, runs with logs and step metrics, catalog basics, SQL editor, admin; English and French (Arabic in v0.2) | `studio/` |
| Security | Local users, API tokens, platform roles, encrypted secrets, audit log, TLS | `kiln-auth`, `kiln-secrets` |
| Operations | SQLite metadata, all-in-one mode, CLI (`validate`, `run --local`, `deploy`), Prometheus metrics, Docker image | `kiln-cli`, `bin/datakiln` |
| Proof | Benchmark scenarios S1, S2, S4 published | `bench/` |

Exit criteria: benchmark targets met or documented gaps; conformance kit green for all
v0.1 connectors; fault-injection suite shows no duplicates; a new user builds and runs a
CSV → Delta pipeline in under 10 minutes from download.

### v0.2: Enterprise on-premises

| Area | Content |
|---|---|
| High availability | Postgres metadata, multiple servers and workers, leader election, leases with fencing, worker labels |
| Identity | OIDC, LDAP and Active Directory, groups, TOTP |
| Governance | Catalog search, tags, data grants, column lineage with OpenLineage, data quality rules |
| SQL endpoint | Postgres wire protocol with pg_catalog compatibility, Arrow Flight SQL, workload limits; tested with Superset, Metabase, Power BI, DBeaver |
| Data movement | CDC for Postgres and MySQL, SCD type 2, REST source, SFTP, Azure Blob, GCS, Oracle, JDBC bridge, plugin protocol |
| Orchestration | Job dependencies across jobs, file and webhook triggers, backfill |
| Lakehouse | Maintenance jobs (optimize, vacuum), Iceberg read |
| Development | Git integration, environments and promotion, Talend importer, WebAssembly custom steps, Python plugin |
| Studio | Arabic, lineage graph, quality dashboards |

### v0.3: Scale and ecosystem

| Area | Content |
|---|---|
| Streaming | Kafka source and sink, continuous micro-batch pipelines |
| Scale-out | Distributed execution of a single task (evaluation, then implementation) |
| Lakehouse | Iceberg write, Iceberg REST catalog endpoint, Delta Sharing |
| Governance | Column masks, row filters |
| Ecosystem | dbt task type, Jupyter integration guide, Helm chart with worker autoscaling |
| SQL | Result cache |

## Risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Scope too large for a small team | High | High | Strict phase scope; integrate instead of build (capability map); say no to features outside the positioning |
| DataFusion hash join cannot spill (to verify) | Likely | Medium | Statistics-based join choice, automatic retry with sort-merge join, contribute upstream |
| BI tools expect deep Postgres compatibility (`pg_catalog`, functions) | High | Medium | Compatibility layer tested per tool; start from existing community work; publish a support matrix |
| Connector long tail (SAP, mainframe, SaaS APIs) | High | Medium | JDBC bridge and plugin protocol; prioritise by user demand |
| Talend `.item` format undocumented and varied across versions | Medium | Medium | Corpus-driven parser, explicit supported subset, clear reports for the rest |
| Rust driver maturity (SQL Server fork, Oracle thin drivers, CDC libraries) | Medium | High | Verify before each phase; contribute fixes; fallback to the JDBC bridge |
| iceberg-rust write maturity | Medium | Low (Delta first) | Format abstraction; follow releases |
| DataFusion and Arrow breaking changes | Certain | Low | Pin versions, scheduled upgrades, compiler golden tests catch regressions |
| Performance claims not met for some workloads | Medium | High | Public, reproducible benchmarks; report honest results including losses |
| Single maintainer bandwidth and bus factor | High | High | Contributor docs, good-first issues, modular crates, early community building |
| Security incident in a data platform with credentials | Low | Very high | Envelope encryption, least privilege, audits, fuzzing, disclosure policy, signed releases |

## Open questions

1. **Product name.** Datakiln is a working name; confirm availability (GitHub organisation,
   crates.io, domain, trademark search in target countries).
2. **Business model.** Support subscriptions, long-term support builds, migration services
   (Talend and Informatica), training; whether any feature is ever reserved for paying
   customers (recommendation: no SSO or security paywall).
3. **First target users** for design partnerships: SMEs, banks or public sector in Tunisia,
   the Maghreb and francophone Africa, Talend Open Studio users elsewhere.
4. **Default metadata backend for production installs**: SQLite with backups may be enough
   for many single-server customers; when to require Postgres.
5. **Arabic and French documentation** from v0.1, or English only first.
6. **Windows server support** for the worker (many on-premises sources live in Windows
   networks): the binary can target Windows; support level to decide.
