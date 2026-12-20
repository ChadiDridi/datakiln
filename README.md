# Datakiln

An open-source, on-premises data platform in Rust. Design data pipelines as readable YAML
or on a visual canvas (the Studio), run them on a vectorized multi-core engine built on
[Apache Arrow](https://arrow.apache.org/) and [Apache DataFusion](https://datafusion.apache.org/),
store the results in open columnar formats and query them with SQL.

The aim is a fast, open successor to Talend and Informatica for data integration, which also
covers the core of what teams buy Snowflake or Databricks for, on their own servers.

> **Status: early development.** The engine, command line, server with workers, Studio,
> Delta lakehouse, PostgreSQL (batch and CDC) and Kafka connectors, data quality checks,
> lineage, distributed SQL queries, the container image and the Helm chart work and are
> tested. Distributed pipeline runs, a shared metadata store for workers on several hosts,
> single sign-on, a Talend/Informatica importer and Iceberg are not built yet. The
> [plan](docs/PLAN.md) lists what exists, how it was tested and what is missing; the
> [architecture](docs/architecture/README.md) describes the full design.

![The Studio: a pipeline with a reject branch, validated, with a step's config and schema](docs/images/04-editor-validated.png)

## What works today

- **Pipeline specs in YAML**, versioned (`apiVersion: datakiln.io/v1`), with typed
  parameters (`${name}`) that are substituted as SQL literals, so they cannot inject SQL.
- **Every port has a known schema before anything runs.** `datakiln validate` shows the
  columns and types on every port and reports all problems at once, located by step.
- **Reject ports**, the main low-code feature of Talend and Informatica: rows that fail a
  cast, a validation rule or a lookup go to a `reject` port with an error code, message and
  step, instead of failing the job.
- **Migration helpers**: date formats accept Java patterns (`dd/MM/yyyy`) as well as strftime.
- **Staged outputs**: every sink writes to a staging location, and outputs are moved into
  place only after every sink of the run has finished writing. A run that fails while
  reading, transforming or writing leaves existing outputs untouched. The final move is one
  rename per sink, not a transaction across sinks: a failure during those renames can leave
  some sinks updated and others not. A sink whose target overlaps a source or another sink
  is refused at compile time.
- **Memory budget**: `--memory-limit` with spilling to `--scratch-dir` for sorts,
  aggregations and sort-merge joins. Measured: sorting and deduplicating 10 million rows
  ran in a 1 GB budget (peak process memory 1.2 GB, since readers and writers are not
  counted in the budget). With 256 MB the same job fails with "Resources exhausted" instead
  of spilling further. Hash joins and lookups are not yet guaranteed to spill.

### Steps

| Step | Purpose |
|---|---|
| `source.csv`, `source.parquet`, `source.json` | Read a file or a directory of files |
| `transform.select` | Keep, drop and rename columns |
| `transform.derive` | Add or replace columns with SQL expressions |
| `transform.cast` | Change types (with date formats); failed rows go to `reject` |
| `transform.validate` | Row rules; failing rows go to `reject` with the rule's message |
| `transform.filter` | Keep rows matching a condition |
| `transform.join` | Inner, left, right, full, semi and anti joins |
| `transform.lookup` | Enrich from a reference set, never multiplying rows; no match goes to `reject` or stays null |
| `transform.aggregate` | Group and aggregate |
| `transform.sort`, `transform.dedupe` | Order rows; keep the first or last row per key |
| `transform.union` | Union inputs by column name |
| `transform.sql` | Any SQL query over named inputs |
| `sink.parquet`, `sink.csv`, `sink.json` | Write files: overwrite, append or error if exists; optional partitioning |
| `source.lakehouse`, `sink.lakehouse` | Delta Lake tables: append, overwrite, merge on keys (with deletes), SCD type 2; time travel by version or time |
| `source.postgres`, `sink.postgres` | PostgreSQL: table or query, incremental, parallel reads; append, overwrite, upsert |
| `source.postgres_cdc` | Inserts, updates and deletes of a PostgreSQL table from a logical replication slot |
| `source.kafka`, `sink.kafka` | Kafka topics: new records per run (text or JSON), offsets kept between runs; produce rows as JSON |

### Lakehouse and databases

Tables live in a warehouse as Delta Lake tables named `schema.table`. The warehouse is a
local directory or an S3 location (`--warehouse s3://bucket/prefix`, credentials from the
standard `AWS_*` variables; tested with MinIO and versitygw). Database
steps name a connection from a connections file, so specs hold no credentials:

```yaml
# connections.yaml
connections:
  crm: { type: postgres, url: "postgres://etl:${env.CRM_PASSWORD}@db:5432/crm" }
```

```yaml
  - id: orders
    type: source.postgres
    connection: crm
    config:
      table: public.orders
      incremental: { column: updated_at }      # only rows newer than the last run
      partition: { column: id, count: 8 }      # 8 parallel range reads
  - id: lake
    type: sink.lakehouse
    input: orders
    config: { table: sales.orders, mode: merge, keys: [id] }
```

```sh
datakiln run pipeline.yaml --connections connections.yaml --warehouse ./wh
datakiln sql "SELECT count(*) FROM sales.orders" --warehouse ./wh
datakiln table history sales.orders --warehouse ./wh
```

Incremental sources read the window between the saved watermark and the column's maximum
when the run starts, and save the new watermark only after every sink has committed, in
`.datakiln/state` next to the spec (`--state-dir` to change). Postgres connections do not
use TLS yet.

### Data quality and lineage

Every run reports, from the same execution that wrote the data:

- rows written per sink, and which sinks receive rejected rows (fed by a `reject` port,
  directly or through other steps);
- rows removed by steps set to `on_error: drop` or `on_no_match: drop`;
- the datasets read and written (files, lakehouse tables, Postgres tables, Kafka topics;
  connections by name only).

A sink can carry row-count checks. They run after every sink has written to staging and
before anything is committed, so a failed check fails the run and changes nothing:

```yaml
  - id: bad_rows
    type: sink.csv
    input: typed.reject
    config: { path: rejects }
    expect: { max_rows: 100 }      # more than 100 rejects: fail, commit nothing
  - id: lake
    type: sink.lakehouse
    input: typed
    config: { table: sales.orders, mode: merge, keys: [id] }
    expect: { min_rows: 1 }        # an empty extract is a failure, not a success
```

The server keeps these per run: `GET /api/pipelines/{name}/quality` (accepted, rejected
and dropped rows over recent runs) and `GET /api/lineage` (which pipelines read and write
which datasets, from each pipeline's latest succeeded run). A Postgres source with a
`query` instead of a `table` is recorded as `query`: the tables inside it are not parsed.

## Quick start

Build from source (Rust 1.95 or later):

```sh
git clone https://github.com/ChadiDridi/datakiln
cd datakiln
cargo build --release
alias datakiln=$PWD/target/release/datakiln
```

Run the example in [examples/orders](examples/orders/pipeline.yaml). It reads raw order
exports with dates as `dd/MM/yyyy` text, types them, deduplicates, enriches them with
countries and writes a cleaned table, a daily revenue table and two reject files:

```sh
datakiln validate examples/orders/pipeline.yaml        # schemas on every port
datakiln preview  examples/orders/pipeline.yaml typed.reject
datakiln run      examples/orders/pipeline.yaml -p out_dir=/tmp/orders
datakiln sql "SELECT region, sum(revenue) FROM d GROUP BY region" -t d=/tmp/orders/daily_revenue
```

```text
+----------+-------------+------------+--------+---------+-----+--------------+-------------------------------------------------------------------------+--------------+
| order_id | customer_id | order_date | amount | country | ... | __error_code | __error_message                                                         | __error_step |
+----------+-------------+------------+--------+---------+-----+--------------+-------------------------------------------------------------------------+--------------+
| 3        | 103         | 04/01/2026 | N/A    | TN      | ... | CAST         | amount: cannot convert 'N/A' to decimal(12,2)                           | typed        |
| 4        | 101         | 31/02/2026 | 45.10  | FR      | ... | CAST         | order_date: cannot convert '31/02/2026' to date with format dd/MM/yyyy  | typed        |
+----------+-------------+------------+--------+---------+-----+--------------+-------------------------------------------------------------------------+--------------+
```

A step in a pipeline looks like this:

```yaml
  - id: typed
    type: transform.cast
    input: raw_orders
    config:
      columns:
        order_id: int64
        order_date: { to: date, format: dd/MM/yyyy }
        amount: decimal(12,2)

  - id: cast_rejects
    type: sink.csv
    input: typed.reject          # <step>.<port>
    config: { path: "${out_dir}/rejects/cast.csv", single_file: true }
```

## Server, workers and Studio

```sh
cargo build --release --features studio      # embeds the Studio (needs npm ci && npm run build in studio/ first)
DATAKILN_ADMIN_PASSWORD='choose-one' datakiln serve --data-dir /srv/datakiln
# optional: more executors on the same host
datakiln worker --data-dir /srv/datakiln --max-runs 4
```

The server listens on `127.0.0.1:7070`: REST API ([docs/api.md](docs/api.md)), the Studio
(visual pipeline editor with previews on every port, runs and logs, schedules, catalog,
SQL), users with roles and API tokens, encrypted connection secrets, cron schedules,
an audit log, and read-only SQL over the PostgreSQL protocol for BI tools (`--pg-bind`).

### Studio

| | |
|---|---|
| ![Preview of rejected rows](docs/images/05-editor-preview.png) | ![Run detail with quality counts](docs/images/08-run-detail.png) |
| Preview any port on real data, here the rows a cast step rejected | Each run: what it read and wrote, accepted, rejected and dropped rows |
| ![Run stopped by a quality check](docs/images/09-run-failed.png) | ![Lineage](docs/images/13-lineage.png) |
| A broken expectation stops the run before anything is committed | Which pipeline reads and writes which dataset |

The [Studio guide](docs/studio.md) walks through every screen. To try it with demo data,
see [examples/studio-demo](examples/studio-demo).

### Distributed SQL

One query can run across several machines. Start query workers, then give their addresses
to `datakiln sql`:

```sh
export DATAKILN_CLUSTER_TOKEN='a-long-random-string'     # same on every machine
datakiln query-worker --bind 0.0.0.0:7100                 # on each worker machine
datakiln sql "SELECT k, count(*) FROM t GROUP BY k" -t t=/shared/t \
  --workers http://w1:7100,http://w2:7100
```

The query is planned once, split into stages at shuffles, and the stages run as tasks on
the workers, which stream Arrow data to each other (built on
[datafusion-distributed](https://github.com/datafusion-contrib/datafusion-distributed)).
Workers read the files themselves, so the paths must exist on every worker (shared
filesystem or object storage). Workers refuse requests without the token; traffic is not
encrypted, so keep them on a private network. Lakehouse tables and pipeline runs are not
distributed yet: they run on one machine.

### Container image and Kubernetes

```sh
docker build -t datakiln .
docker run --rm -p 7070:7070 -v datakiln:/data -e DATAKILN_ADMIN_PASSWORD='choose-one' datakiln
helm install dk deploy/helm/datakiln --set image.repository=datakiln --set image.tag=dev \
  --set adminPassword='choose-one' --set workers.count=2 --set queryWorkers.replicas=3 \
  --set queryWorkers.clusterToken='a-long-random-string'
```

The chart runs the server with optional run workers in the same pod (they share its data
volume, as `datakiln worker` requires) and optional query workers as a StatefulSet with
stable names. See [deploy/helm/datakiln/values.yaml](deploy/helm/datakiln/values.yaml).

## Performance

Benchmarks live in [bench](bench/). Results are published with the hardware they ran on;
see [bench/RESULTS.md](bench/RESULTS.md). Measured on one laptop (Intel i7-1355U, 32 GB):

| Workload | Datakiln | DuckDB 2.0.1 |
|---|---|---|
| S1: 10 M-row CSV to typed Parquet, with rejects and an aggregate | 2.9 to 4.1 s | 2.0 to 2.1 s |
| TPC-H SF10, 22 queries over Parquet, sum of medians | 28.5 s | 15.1 to 16.2 s |

DuckDB is faster on one machine. Datakiln's engine is DataFusion with no tuning of its own
yet; what it adds is the platform around it (see above).

For a wider view, here are published [ClickBench](https://github.com/ClickHouse/ClickBench)
results (43 queries over 100 million rows) on one AWS c6a.4xlarge (16 vCPU, 32 GiB): the sum
of hot query times, from result files of December 2026. DataFusion is the engine inside
Datakiln, so it stands in for Datakiln's engine; Datakiln itself has not run ClickBench.

| ClickHouse | DuckDB | DuckDB on Parquet | DataFusion on Parquet |
|---|---|---|---|
| 9.0 s | 24.9 s | 33.1 s | 44.9 s |

[How Datakiln compares](docs/comparison.md) has the sources and caveats, the Snowflake and
Databricks results (which cannot be compared directly with these), the 100 TB TPC-DS record,
and the Informatica and Talend licence terms that restrict publishing benchmarks: we found
no published speed figures for either. Datakiln has not been tested beyond tens of millions
of rows.

## Repository layout

| Path | Content |
|---|---|
| [crates/kiln-spec](crates/kiln-spec) | Spec types, parameters, graph validation |
| [crates/kiln-engine](crates/kiln-engine) | Compiler to DataFusion plans, steps, function library, staged sinks, connectors |
| [crates/kiln-server](crates/kiln-server) | Server: REST API, metadata, run queue and workers, scheduler, auth, PostgreSQL endpoint |
| [crates/kiln-dist](crates/kiln-dist) | Distributed SQL: query workers and the distributed session |
| [studio](studio) | The Studio web app (React, TypeScript) |
| [deploy/helm](deploy/helm) | Helm chart |
| [crates/datakiln](crates/datakiln) | The `datakiln` command |
| [examples](examples) | Example pipelines with data, and the Studio demo |
| [bench](bench) | Benchmark scenarios |
| [docs](docs) | Plan, architecture, API reference and Studio guide |

## Contributing

Issues and pull requests are welcome. Run `cargo fmt`, `cargo clippy --workspace --all-targets`
and `cargo test --workspace` before opening a pull request. Contributions are accepted under
the Apache License 2.0, with signed-off commits (Developer Certificate of Origin).

## License

[Apache License 2.0](LICENSE).
