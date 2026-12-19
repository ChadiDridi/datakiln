# 05. Connectors

## Connector model

A connector is a Rust type that implements the connector SDK (`kiln-connector-api`).
Core connectors are compiled into the binary. Others run out of process through the plugin
protocol.

```rust
#[async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Static description: id, version, JSON Schema of the configuration,
    /// which fields are secret, capabilities.
    fn spec(&self) -> ConnectorSpec;

    /// Check that the configuration works (connect, authenticate, permissions).
    async fn check(&self, cfg: &ResolvedConfig) -> Result<CheckReport>;

    /// List datasets (schemas, tables, files) and their schemas.
    async fn discover(&self, cfg: &ResolvedConfig, scope: DiscoverScope) -> Result<Vec<DatasetInfo>>;

    fn source(&self) -> Option<&dyn Source> { None }
    fn sink(&self) -> Option<&dyn Sink> { None }
}

#[async_trait]
pub trait Source: Send + Sync {
    /// Negotiate the read: the engine offers projection, filters, limit, sample and
    /// incremental bounds; the source says what it accepts and how it splits the work.
    async fn plan(&self, cfg: &ResolvedConfig, req: ReadRequest) -> Result<ReadPlan>;

    /// Read one partition as a stream of Arrow batches.
    async fn read(&self, cfg: &ResolvedConfig, part: ReadPartition, ctx: TaskContext)
        -> Result<SendableRecordBatchStream>;
}

pub struct ReadRequest {
    pub dataset: DatasetRef,                 // table, query, file glob, endpoint
    pub projection: Option<Vec<String>>,
    pub filters: Vec<Expr>,
    pub limit: Option<usize>,
    pub sample: Option<SampleSpec>,
    pub incremental: Option<IncrementalBounds>, // column, lower (exclusive), upper (inclusive)
    pub max_parallelism: usize,
}

pub struct ReadPlan {
    pub schema: SchemaRef,
    pub filter_support: Vec<FilterSupport>,  // per filter: Exact, Inexact, Unsupported
    pub partitions: Vec<ReadPartition>,      // opaque, serializable
    pub statistics: Statistics,              // row count and size estimates
    pub snapshot_consistent: bool,           // true if all partitions see one snapshot
}

#[async_trait]
pub trait Sink: Send + Sync {
    fn capabilities(&self) -> SinkCapabilities; // modes, transactional, bulk, max batch
    async fn open(&self, cfg: &ResolvedConfig, req: WriteRequest, ctx: TaskContext)
        -> Result<Box<dyn SinkWriter>>;
}

pub struct WriteRequest {
    pub dataset: DatasetRef,
    pub schema: SchemaRef,
    pub mode: WriteMode,                     // Append, Overwrite, Merge { keys, scd }, Delete { keys }
    pub on_schema_change: SchemaChange,      // Fail, AddColumns, Evolve
    pub commit: CommitStrategy,
    pub idempotency_key: IdempotencyKey,     // (pipeline id, run id, sink step id)
}

#[async_trait]
pub trait SinkWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<WriteOutcome>; // may return rejected rows
    async fn prepare(&mut self) -> Result<Prepared>;   // everything durable except visibility
    async fn commit(self: Box<Self>, p: Prepared) -> Result<CommitReceipt>;
    async fn abort(self: Box<Self>) -> Result<()>;
}
```

The engine wraps a `Source` in a DataFusion `TableProvider` (pushdown through
`supports_filters_pushdown`, one execution partition per `ReadPartition`) and a sink in a
`SinkExec` node.

## Partitioned reads

| Source | Partitioning |
|---|---|
| Files (CSV, JSON lines) | Byte ranges aligned to line boundaries; one partition per file for compressed files |
| Parquet | Row groups, after pruning by statistics |
| Delta table | Data files after file skipping on statistics and partition values |
| Postgres | Ranges of an integer or timestamp key, or `ctid` block ranges for tables without one; each partition in a `REPEATABLE READ` transaction sharing an exported snapshot (`pg_export_snapshot`) so all partitions see the same data |
| MySQL | Ranges of the primary key; consistent snapshot via `START TRANSACTION WITH CONSISTENT SNAPSHOT` on each connection (not cross-connection consistent; `snapshot_consistent = false` unless one connection) |
| SQL Server | Ranges of the primary key; snapshot isolation when enabled on the database |
| Custom query | One partition, unless the user declares a partition column and bounds |

Concurrency per connection is capped by `max_connections` on the connection, shared across
all running tasks through a semaphore in the worker and a quota in the scheduler.

## Write modes

| Mode | Lakehouse (Delta) | Databases | Files |
|---|---|---|---|
| Append | add files, one commit | bulk insert (COPY, bulk copy) | new files |
| Overwrite | replace table or partitions in one commit | staging table then swap or truncate and insert in one transaction | write new set, then replace |
| Merge (upsert) | Delta `MERGE` on keys | staging table then `INSERT ... ON CONFLICT` (Postgres), `MERGE` (SQL Server), `INSERT ... ON DUPLICATE KEY UPDATE` (MySQL) | — |
| Merge with SCD type 2 (v0.2) | Delta `MERGE` closing old versions | staging plus merge statements | — |
| Delete by key | Delta `DELETE` | staging plus `DELETE ... USING` | — |

## Commit protocol and delivery guarantees

A pipeline run with several sinks has no global atomic commit across systems (no
distributed transactions). The protocol makes each sink atomic and every retry safe.

1. **Write:** all sinks receive batches. Data goes to non-visible places: new Delta data
   files, staging tables, temporary file names.
2. **Prepare:** when its input is exhausted, each sink makes its data durable but not yet
   visible (for `staging`, the apply statement runs inside a still-open transaction).
   Sinks fed by another sink's `reject` port prepare after that sink, because its
   target-side rejects are only known once it has prepared
   ([04](04-compiler-and-engine.md#reject-ports)). Without such dependencies, sinks prepare
   in parallel.
3. **Commit:** sinks commit one by one, in topological order of reject dependencies, then
   in declaration order. Each commit carries the idempotency key.
4. **State:** after all sinks commit, the pipeline state (watermarks, CDC positions) is
   saved in the metadata store with the run.
5. **Failure** before step 3: all sinks abort; nothing is visible.
   Failure during step 3: committed sinks stay committed; the retry skips them by checking
   the idempotency key, and the others commit.

| Sink | Commit strategy | Guarantee |
|---|---|---|
| Delta table | One atomic Delta commit including an application transaction marker (`txn` action with app id = pipeline and sink, version = run sequence); delta-rs support for writing `txn` in append and merge commits **(to verify)**, fallback: idempotency key recorded in the commit metadata and checked against table history | Exactly once |
| Database, `staging` strategy (default) | Bulk load into a staging table, then one transaction that applies the change to the target and inserts the idempotency key into a `_datakiln_commits` table | Exactly once (needs permission to create the two tables) |
| Database, `transaction` strategy | All writes in one transaction | Exactly once; only for moderate volumes (long transactions) |
| Database, `batched` strategy | Commit every N rows | At least once; use with merge mode to make retries harmless |
| Files on local disk or NFS | Temporary names, then rename | Exactly once |
| Files on S3 | Final names containing the run id, then a `_SUCCESS` manifest listing the files | Exactly once for readers that use the manifest |
| Kafka (v0.3) | Idempotent producer | At least once |

Incremental state is advanced only after all sinks commit. If the process dies between a
commit and the state save, the next run re-reads the same window and the idempotency keys
or merge mode prevent duplicates.

## Incremental loads

- **Watermark:** a monotonically increasing column (`updated_at`, an id). The source reads
  `column > last_watermark - lookback AND column <= run_upper_bound`. The upper bound is
  fixed at the start of the run (the source's current maximum or the run's logical date) so
  rows written during the run are taken next time.
- State is stored in `pipeline_state` keyed by pipeline and step, and versioned by run, so
  a user can reset or rewind it from the Studio.
- Deletes are not visible with watermarks; use CDC or a periodic full comparison
  (`transform.diff`, v0.2).

## Change data capture (v0.2)

| Source | Method | Position |
|---|---|---|
| Postgres | Logical replication slot with `pgoutput` | LSN |
| MySQL | Binary log in row format | GTID set or file and offset |
| SQL Server (later) | Change tracking or CDC tables | LSN |

- A CDC pipeline runs as a **long-running task** on a worker with a lease that is renewed
  continuously. It reads changes, groups them in micro-batches (by time, default 30 s, or
  size), applies them to the target with a merge, and stores the position in the same Delta
  commit (`txn` marker or commit metadata, see the Delta row above) or the staging
  transaction.
- Initial load: snapshot with an exported snapshot (Postgres) or consistent snapshot
  (MySQL), then stream from the position recorded at snapshot time.
- Schema changes in the source are detected from the change stream; additive changes evolve
  the target if allowed, others stop the task with a clear error.
- Rust replication libraries for both databases must be evaluated before v0.2
  **(to verify)**; the Postgres replication protocol is small enough to implement over
  `tokio-postgres` if no maintained crate exists.

## Core connectors and drivers

| Connector | Driver | Phase | Notes |
|---|---|---|---|
| Postgres (and compatible: Timescale, Citus) | `tokio-postgres` with binary COPY | v0.1 | Fastest path; reference implementation |
| MySQL, MariaDB | `mysql_async` | v0.1 | Streaming result sets |
| SQL Server | `tiberius-ng` | v0.1 | Bulk copy for writes; driver health **(to verify)** |
| Files: CSV, JSON lines, Parquet | Arrow readers and writers | v0.1 | Local disk, NFS, S3 |
| Excel | `calamine` (read), `rust_xlsxwriter` (write) | v0.1 | Sheets and ranges |
| S3, MinIO | `object_store` | v0.1 | Also used by the lakehouse |
| Delta tables | `deltalake` | v0.1 | Source and sink |
| SFTP, FTP | Rust SSH and FTP crates **(to verify)** | v0.2 | Common in on-premises exchanges |
| Azure Blob, GCS | `object_store` | v0.2 | |
| REST API | `reqwest` with pagination, auth and JSON flattening config | v0.2 | |
| Oracle | Pure-Rust thin driver if mature, JDBC bridge otherwise **(to verify)** | v0.2 | |
| Kafka | `rdkafka` with static `librdkafka`, or pure-Rust client **(to verify)** | v0.3 | Static linking keeps the single binary |
| JDBC bridge (DB2, Teradata, SAP HANA, Informix, others) | Plugin (Java process) | v0.2 | Needs a Java runtime on the worker; optional pack |

## Plugin protocol

Out-of-process connectors cover drivers that only exist in Java (JDBC) or Python, and
third-party connectors.

- The worker starts the plugin as a child process (or connects to a long-running one) and
  talks gRPC over a Unix socket.
- Control calls mirror the Rust traits: `Spec`, `Check`, `Discover`, `PlanRead`,
  `OpenWrite`, `Prepare`, `Commit`, `Abort`.
- Data moves with **Arrow Flight**: `DoGet` streams a read partition as Arrow IPC; `DoPut`
  streams batches to a writer. No row-by-row serialization.
- Plugins declare a protocol version; the host refuses incompatible plugins.
- The JDBC bridge is one generic plugin: any JDBC driver JAR placed in the plugins folder
  becomes a connector, using JDBC metadata for discovery and Arrow's JDBC adapter for reads.

## Connector conformance kit

Every connector must pass a shared test suite (`kiln-connector-api::conformance`) run against
a real system in a container: discovery, type mapping round trips for every row of the type
matrix, pushdown correctness (results equal with and without pushdown), partitioned read
equals single read, each write mode, commit and abort, idempotent retry, reject isolation.
