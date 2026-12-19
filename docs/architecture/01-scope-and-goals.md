# 01. Scope and goals

## Positioning

**A fast, single-binary, on-premises data platform: design pipelines visually, run them on a
vectorized Rust engine, store results in an open lakehouse, query them with SQL.**

The opening in the market:

- Talend Open Studio, the free on-premises low-code ETL tool, was retired in January 2024.
  Its users need a successor.
- Commercial vendors push on-premises customers to their clouds. Banks, telecoms,
  public sector and healthcare in the EU, the Maghreb and Africa often cannot follow.
- Existing open-source low-code tools (Apache Hop, Apache NiFi) run on the JVM.
  Open-source warehouses (Databend) and loaders (Airbyte, dlt) do not offer visual
  transformation design.

Datakiln does not try to clone Databricks or Snowflake. It builds the core that matters
on-premises and integrates with established open-source tools for the rest.

## Users

| Persona | Goal | Main surface |
|---|---|---|
| Data integration developer (Talend or Informatica background) | Build and maintain pipelines without writing code for common cases | Studio canvas |
| Data engineer | Version pipelines in Git, write SQL and custom steps, automate deployments | Studio, CLI, YAML specs |
| Operator | Schedule, monitor, rerun, investigate failures | Runs and monitoring pages |
| Analyst | Query curated tables from SQL tools and BI | SQL editor, Postgres-compatible endpoint |
| Platform administrator | Install, secure, back up and upgrade the platform | CLI, configuration, admin pages |

## Goals

1. **Low-code first, code friendly.** Everything built on the canvas is a readable YAML
   spec that can live in Git; everything in YAML opens on the canvas.
2. **Fast on one server.** Vectorized, multi-core execution on Apache Arrow. Most
   on-premises workloads fit on one machine; scale-out comes later.
3. **Simple to operate.** One binary runs everything; SQLite and local disk are enough to
   start. High availability uses Postgres and S3-compatible storage.
4. **Open formats.** Data stays in Parquet-based open table formats readable by Spark,
   Trino, DuckDB and others. No lock-in.
5. **Safe by default.** Encrypted secrets, role-based access, audit log, sandboxed custom
   code, no outbound telemetry.
6. **Migration path.** Import Talend Open Studio jobs.

## Non-goals

- A managed cloud service or multi-tenant SaaS.
- Machine learning training, feature stores, model serving (integrate MLflow instead).
- BI dashboards (integrate Apache Superset or Metabase).
- A notebook product (integrate Jupyter).
- Master data management.
- Hostile multi-tenancy: workspaces separate teams of one organisation, not adversaries.

## Quality targets

These are design targets to be proven by the benchmark harness
([10-implementation.md](10-implementation.md#benchmarks)), not promises.

| Attribute | Target |
|---|---|
| Throughput, files | 100 million rows CSV → clean and type → Parquet/Delta in under 60 s on 16 vCPU, 64 GB RAM |
| Small jobs | 1 million rows end to end, including job start, in under 2 s |
| Database extraction | Limited by the source; Postgres binary COPY at or above 1 million rows/s per stream on a local network |
| Step preview | Under 2 s at the 95th percentile for 1,000 rows |
| Memory | Never exceed the configured budget; spill to disk where the operator supports it |
| Startup | All-in-one server ready in under 3 s |
| Footprint | One binary under 150 MB; idle memory under 200 MB |
| Availability (HA mode) | Loss of one server or worker does not lose runs; affected tasks are retried |
| Recovery | Metadata restorable from a database backup; data from object storage versioning |

## Capability map

What Databricks, Snowflake, Informatica and Talend offer, and what Datakiln does with each.
**Build** = part of Datakiln. **Integrate** = supported through an open tool or protocol.
**Out** = not planned.

| Capability | Seen in | Datakiln | Phase |
|---|---|---|---|
| Visual pipeline designer | Informatica, Talend | Build | v0.1 |
| Data preview at each step | Talend, Informatica | Build | v0.1 |
| Transformation library (join, lookup, aggregate, dedupe, SCD) | All | Build | v0.1 (SCD2 in v0.2) |
| Custom SQL step | All | Build | v0.1 |
| Custom code step | Talend (Java), Databricks (Python) | Build: WebAssembly sandbox; Python through a plugin | v0.2 |
| Relational connectors (Postgres, MySQL, SQL Server) | All | Build | v0.1 |
| Oracle connector | All | Build | v0.2 |
| File formats (CSV, JSON, Parquet, Excel) | All | Build | v0.1 |
| Object storage (S3, MinIO, Azure Blob, GCS) | All | Build | v0.1 (S3 and MinIO), v0.2 (Azure, GCS) |
| Long-tail connectors (SAP, DB2, Teradata, SaaS APIs) | Informatica, Talend | Integrate: JDBC bridge and plugin protocol | v0.2 |
| REST API source | All | Build | v0.2 |
| Scheduling, dependencies, retries | All | Build | v0.1 (cron), v0.2 (events, dependencies) |
| Backfill | Databricks, Airflow | Build | v0.2 |
| Incremental loads | All | Build: watermark | v0.1 |
| Change data capture | Informatica, Databricks, Snowflake | Build: Postgres, MySQL | v0.2 |
| Streaming | Databricks, Snowflake | Build: Kafka source and sink, micro-batches | v0.3 |
| Lakehouse tables, ACID, time travel | Databricks, Snowflake | Build: Delta Lake; Iceberg later | v0.1 (Delta), v0.3 (Iceberg write) |
| Table maintenance (compaction, vacuum) | Databricks, Snowflake | Build | v0.2 |
| SQL editor | Databricks, Snowflake | Build | v0.1 |
| SQL endpoint for BI tools | Databricks SQL, Snowflake | Build: Postgres wire protocol, Arrow Flight SQL | v0.2 |
| Distributed query execution | Databricks, Snowflake | Build later; scale-out of runs first | v0.3 |
| Data catalog and search | Unity Catalog, Horizon | Build | v0.2 |
| Column-level lineage | Unity Catalog, Informatica | Build; export OpenLineage | v0.2 |
| Data quality rules | Informatica, Databricks | Build | v0.2 |
| Column masking, row filters | Unity Catalog, Snowflake | Build | v0.3 |
| SSO (OIDC), LDAP or Active Directory | All | Build | v0.2 |
| Role-based access control | All | Build | v0.1 (basic), v0.2 (data grants) |
| Audit log | All | Build | v0.1 |
| Git integration, environments, promotion | Databricks, Informatica | Build | v0.2 |
| Data sharing | Delta Sharing, Snowflake sharing | Integrate: Delta Sharing protocol | v0.3 |
| Notebooks | Databricks, Snowflake | Integrate: Jupyter against the SQL endpoint | v0.3 |
| dbt projects | Databricks, Snowflake | Integrate: dbt task type | v0.3 |
| BI dashboards | Databricks, Snowflake | Integrate: Superset, Metabase | v0.2 (via SQL endpoint) |
| ML, MLflow, feature store, model serving | Databricks, Snowflake | Out (integrate MLflow) | — |
| Serverless autoscaling | Databricks, Snowflake | Out; Kubernetes worker autoscaling only | v0.3 |
| Marketplace | Databricks, Snowflake | Out | — |
| Master data management | Informatica | Out | — |
| AI assistant | All | Later: optional, local model, off by default | After v0.3 |
| Talend job import | — | Build | v0.2 |
