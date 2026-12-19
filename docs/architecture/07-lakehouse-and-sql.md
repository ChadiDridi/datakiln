# 07. Lakehouse and SQL

## Storage

- All table data and logs go through the `object_store` crate: local disk, NFS, S3, MinIO,
  Azure Blob and GCS behind one interface.
- Single node: local directory `data/lake/`. High availability: an S3-compatible bucket
  (MinIO on-premises).
- Scratch data (spill files, preview cache, materialized shares) never goes to object
  storage; it stays on the worker's local disk.

## Table format

Datakiln stores managed tables as **Delta Lake** in v0.1 and v0.2, through `deltalake`
(delta-rs): ACID commits, time travel, schema evolution, merge, delete, update, compaction
and Z-order. Iceberg write support follows when iceberg-rust supports row-level commits
and compaction ([ADR-004](11-decisions.md#adr-004-delta-lake-first-iceberg-later)).

A `TableFormat` trait isolates the format:

```rust
#[async_trait]
pub trait TableFormat: Send + Sync {
    async fn create(&self, loc: &TableLocation, schema: SchemaRef, spec: TableSpec) -> Result<TableHandle>;
    async fn scan(&self, t: &TableHandle, version: Option<VersionSpec>) -> Result<Arc<dyn TableProvider>>;
    async fn writer(&self, t: &TableHandle, req: WriteRequest) -> Result<Box<dyn SinkWriter>>;
    async fn history(&self, t: &TableHandle, limit: usize) -> Result<Vec<CommitInfo>>;
    async fn optimize(&self, t: &TableHandle, opts: OptimizeOptions) -> Result<MaintenanceReport>;
    async fn vacuum(&self, t: &TableHandle, retention: Duration) -> Result<MaintenanceReport>;
}
```

Features that depend on Delta deletion vectors are avoided until delta-rs supports them, so
tables stay readable and writable by every engine.

## Catalog

The catalog lives in the metadata store, with three levels: **catalog → schema → table**
(`sales.core.customers`).

| Object | Stored |
|---|---|
| Catalog | name, owner, storage root |
| Schema | name, owner, comment |
| Table | name, format, location, current schema, partitioning, owner, comment, tags, managed or external |
| Column | name, type, comment, tags (for example `pii`), masking policy (v0.3) |
| Grant | principal, privilege (`USE`, `SELECT`, `MODIFY`, `CREATE`, `OWN`), object |

- **Managed tables** live under the catalog's storage root; dropping them deletes the data
  (after the retention period).
- **External tables** point to existing Delta or Parquet locations; dropping them only
  removes the catalog entry.
- After each commit by Datakiln the table's schema and statistics in the catalog are
  updated. External changes (another engine wrote to the table) are picked up on read.
- Interoperability: tables are plain Delta, readable by Spark, Trino, DuckDB and others. An
  Iceberg REST catalog endpoint and a Unity Catalog OSS-compatible endpoint are candidates for
  v0.3 so other engines can discover tables **(to verify the API maturity first)**.

## Table maintenance (v0.2)

Built-in jobs, scheduled per table or per schema:

| Job | Default |
|---|---|
| Optimize (compact small files) | When a table has more than 50 files under 32 MB |
| Z-order | Off; enabled per table on chosen columns |
| Vacuum (delete unreferenced files) | Weekly, retention 7 days (time travel window) |
| Statistics refresh | After each optimize |

## SQL endpoint (v0.2)

The SQL gateway lets BI tools, notebooks and scripts query lakehouse tables.

| Interface | Protocol | Clients |
|---|---|---|
| Postgres wire protocol | `pgwire` crate | psql, DBeaver, Metabase, Superset, Power BI (Postgres connector), Tableau, JDBC and ODBC Postgres drivers |
| Arrow Flight SQL | `arrow-flight` with Flight SQL | ADBC drivers, Python (pyarrow), fast bulk extracts |
| HTTP | `POST /api/v1/sql` | Studio SQL editor, scripts |

Design:

- One DataFusion `SessionContext` per SQL session, with a `CatalogProvider` that exposes
  only objects the user has `USE` and `SELECT` on.
- **SQL dialect:** DataFusion SQL, close to PostgreSQL. Write statements
  (`CREATE TABLE AS`, `INSERT`, `MERGE`, `DELETE`) are allowed with `MODIFY` and run as
  normal Delta commits.
- **BI compatibility:** BI tools query `pg_catalog` and `information_schema` and send
  `SET` and `SHOW` statements. The gateway provides a compatibility layer: virtual
  `pg_catalog` tables generated from the catalog, and handlers for common session
  statements. The existing `datafusion-postgres` project is a starting point
  **(to verify)**. Each supported BI tool gets an automated connection test.
- **Workload control:** per-query memory limit, timeout (default 10 minutes), maximum result
  rows for interactive clients, a query queue with a concurrency limit per user and globally.
- **Audit:** every statement is logged with user, duration, rows and bytes.
- **Caching (v0.3):** results cache keyed by query text, user's grants and table versions.

## Time travel

```sql
SELECT * FROM sales.core.customers VERSION AS OF 42;
SELECT * FROM sales.core.customers TIMESTAMP AS OF '2026-12-01 00:00:00';
```

Exposed in SQL (custom table function or syntax extension), in the Studio table page
(history and restore), and in pipelines (`source.lakehouse` with `version`).
