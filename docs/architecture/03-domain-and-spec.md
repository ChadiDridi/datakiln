# 03. Domain model and pipeline spec

## Concepts

```mermaid
erDiagram
  WORKSPACE ||--o{ PROJECT : contains
  PROJECT ||--o{ CONNECTION : defines
  PROJECT ||--o{ PIPELINE : contains
  PROJECT ||--o{ JOB : contains
  PROJECT ||--o{ ENVIRONMENT : "dev, test, prod"
  PIPELINE ||--o{ PIPELINE_VERSION : versions
  PIPELINE_VERSION ||--o{ STEP : "graph of"
  JOB ||--o{ TASK : "DAG of"
  JOB ||--o{ SCHEDULE : triggers
  TASK }o--|| PIPELINE : "may run"
  JOB ||--o{ RUN : produces
  RUN ||--o{ TASK_ATTEMPT : has
  TASK_ATTEMPT ||--o{ STEP_METRIC : records
  CATALOG ||--o{ SCHEMA : contains
  SCHEMA ||--o{ TABLE : contains
  STEP }o--o{ TABLE : "reads or writes"
```

| Concept | Definition |
|---|---|
| Workspace | Top-level boundary for a team: members, roles, quotas |
| Project | Unit of development and versioning; optionally backed by a Git repository |
| Environment | Named set of parameter and connection overrides (dev, test, prod) |
| Connection | Typed configuration for an external system, with secret fields stored encrypted |
| Pipeline | A directed acyclic graph (DAG) of steps that moves and transforms data |
| Step | A node in a pipeline: source, transform or sink. Has typed input and output ports |
| Port | A named edge endpoint. Most steps have `in` and `out`; some have `reject`, `left`/`right`, `lookup` |
| Job | A DAG of tasks (pipeline runs, SQL scripts, HTTP calls, waits, sub-jobs) with dependencies |
| Schedule | A trigger for a job: cron with time zone, file arrival, upstream success, webhook |
| Run | One execution of a job (or of a single pipeline), with parameters and a logical date |
| Task attempt | One try of one task inside a run, executed by one worker |
| Pipeline state | Persistent state between runs, for example the watermark of an incremental source |
| Table | A lakehouse table in the catalog (catalog.schema.table) |

## Pipeline spec

Every pipeline is stored as a versioned spec. The canvas reads and writes this format; it
is also what lives in Git. Format: YAML (JSON accepted). A JSON Schema is generated from
the Rust types and published for editor validation.

```yaml
apiVersion: datakiln.io/v1
kind: Pipeline
metadata:
  name: load_customers
  description: Daily load of customers from the CRM into the lakehouse
  labels: { domain: sales }
params:
  country: { type: string, default: TN }
steps:
  - id: crm_customers
    type: source.postgres
    connection: crm_db
    config:
      table: public.customers
      incremental:
        column: updated_at
        lookback: 10m              # re-read late rows
  - id: clean
    type: transform.derive
    input: crm_customers
    config:
      columns:
        email: lower(trim(email))
        phone: normalize_phone(phone, 'TN')
        full_name: concat_ws(' ', first_name, last_name)
  - id: typed
    type: transform.cast
    input: clean
    config:
      columns:
        birth_date: { to: date, format: '%d/%m/%Y' }
        credit_limit: { to: decimal(12,3) }
      on_error: reject             # bad rows go to the reject port
  - id: only_country
    type: transform.filter
    input: typed
    config:
      condition: country_code = ${country}
  - id: with_region
    type: transform.lookup
    inputs: { in: only_country, lookup: regions }
    config:
      keys: { governorate: code }
      columns: [region_name]
      on_no_match: keep_null       # or reject, or fail
  - id: regions
    type: source.lakehouse
    config: { table: ref.public.regions }
  - id: customers_table
    type: sink.lakehouse
    input: with_region
    config:
      table: sales.core.customers
      mode: merge
      keys: [customer_id]
      on_schema_change: add_columns
  - id: bad_rows
    type: sink.lakehouse
    input: typed.reject            # port reference: <step>.<port>
    config:
      table: sales.quarantine.customers_rejects
      mode: append
layout:                            # canvas positions, ignored by the engine
  crm_customers: [80, 120]
  clean: [300, 120]
```

Rules:

- `apiVersion` is mandatory. The server converts older versions on read and writes the
  current one. Conversions are pure functions tested on fixtures.
- Ids are unique within a pipeline, `[a-z][a-z0-9_]{0,62}`.
- `input` is shorthand for `inputs: { in: <ref> }`. A reference is `step` (default port
  `out`) or `step.port`.
- Parameters use `${name}`. They are typed and substituted as typed literals, never as raw
  text, so they cannot inject SQL.
- Secrets never appear in specs; connections are referenced by name and resolved per
  environment.
- `layout` changes do not create a new semantic version (the spec hash ignores it).

## Step catalog (v0.1)

| Type | Ports | Purpose |
|---|---|---|
| `source.<connector>` | out | Read a table, query, file set or API |
| `transform.select` | in, out | Keep, drop, rename and reorder columns |
| `transform.derive` | in, out | Add or replace columns with expressions |
| `transform.cast` | in, out, reject | Change types with formats; failed rows go to reject |
| `transform.filter` | in, out | Keep rows matching a condition |
| `transform.split` | in, one port per branch, default | Route rows to branches by conditions |
| `transform.join` | left, right, out | Inner, left, right, full, semi and anti joins |
| `transform.lookup` | in, lookup, out, reject | Enrich from a small reference set; configurable no-match behaviour |
| `transform.aggregate` | in, out | Group and aggregate |
| `transform.sort` | in, out | Order rows |
| `transform.dedupe` | in, out | Keep first or last row per key, by an order |
| `transform.union` | n inputs, out | Union by name, with type widening |
| `transform.pivot`, `transform.unpivot` | in, out | Reshape |
| `transform.sql` | named inputs, out | Arbitrary SQL query over the inputs (inputs appear as tables) |
| `transform.validate` | in, out, reject | Row-level rules; failures go to reject with reasons |
| `sink.<connector>` | in, reject | Write with a mode (append, overwrite, merge, delete); rows refused by the target go to reject |

Added in v0.2: `transform.scd2` (slowly changing dimension type 2), `transform.wasm`
(custom code), `transform.python` (plugin), `transform.normalize_json` (flatten nested data).

## Job spec

```yaml
apiVersion: datakiln.io/v1
kind: Job
metadata: { name: nightly_sales }
tasks:
  - key: customers
    pipeline: load_customers
    params: { country: TN }
  - key: orders
    pipeline: load_orders
  - key: build_marts
    sql: |
      CREATE OR REPLACE TABLE sales.mart.daily AS
      SELECT order_date, region_name, sum(amount) AS revenue
      FROM sales.core.orders JOIN sales.core.customers USING (customer_id)
      GROUP BY 1, 2
    depends_on: [customers, orders]
  - key: notify
    http: { method: POST, url: "${env.TEAMS_WEBHOOK}", body: '{"text":"sales loaded"}' }
    depends_on: [build_marts]
    run_if: all_done                # all_success (default), all_done, any_failed
schedules:
  - cron: "0 2 * * *"
    timezone: Africa/Tunis
policy:
  max_active_runs: 1
  timeout: 2h
  retries: { max: 2, backoff: exponential, initial: 1m }
  notify: { on: [failure], channels: [email_ops] }
```

## Expressions

Expressions use **SQL expression syntax**, the language most data developers already know.
They are parsed with `sqlparser` and type-checked at compile time against the input schema.

- Function library: DataFusion built-ins plus a Datakiln library: string helpers,
  `normalize_phone`, `parse_date(text, format)` accepting both strftime and Java patterns
  (for Talend migration), `try_cast`, `coalesce`, regular expressions, hashing (`sha256`,
  `xxhash64`), `uuid()`, JSON path access.
- Null semantics are SQL semantics. The Studio shows a warning when a comparison may
  silently drop null rows.
- Errors: functions that can fail per row (casts, parsing) have a `try_` form returning
  null and an error flag used by reject ports.
- Custom functions: WebAssembly modules (v0.2), registered per project, executed per batch.

## Type system

Apache Arrow types are the canonical types inside the engine. Every connector declares
how its native types map to Arrow and back.

| Datakiln type | Arrow | Postgres | MySQL | SQL Server | Oracle | Parquet / Delta | CSV / Excel |
|---|---|---|---|---|---|---|---|
| boolean | Boolean | boolean | tinyint(1) | bit | number(1) | boolean | parsed text / bool |
| int16, int32, int64 | Int16, Int32, Int64 | smallint, integer, bigint | smallint, int, bigint | smallint, int, bigint | number(5/10/19) | int16/32/64 | parsed |
| float32, float64 | Float32, Float64 | real, double precision | float, double | real, float | binary_float, binary_double | float, double | parsed |
| decimal(p, s) | Decimal128 (p ≤ 38), Decimal256 (p ≤ 76) | numeric(p, s) | decimal(p, s) | decimal(p, s) | number(p, s) | decimal | parsed with locale |
| string | Utf8View | text, varchar, char | varchar, text | nvarchar, varchar | varchar2, nvarchar2, clob | string | text |
| binary | BinaryView | bytea | blob, varbinary | varbinary | blob, raw | binary | base64 |
| date | Date32 | date | date | date | — (Oracle `DATE` maps to timestamp) | date | parsed with format |
| time | Time64(µs) | time | time | time | — | time | parsed |
| timestamp | Timestamp(µs) | timestamp | datetime | datetime2 | date, timestamp | timestamp_ntz | parsed |
| timestamp with time zone | Timestamp(µs, UTC) | timestamptz | timestamp | datetimeoffset (offset normalised to UTC) | timestamp with time zone | timestamp | parsed |
| uuid | FixedSizeBinary(16) + extension | uuid | char(36) / binary(16) | uniqueidentifier | raw(16) | fixed_len_byte_array(16) | text |
| json | Utf8 + extension | json, jsonb | json | nvarchar(max) | json / clob | string | text |
| list, struct, map | List, Struct, Map | arrays, composite | json | json | json | list, struct, map | json text |

Rules:

- Lossy conversions (for example Oracle `NUMBER` without precision, MySQL `DATETIME`
  without time zone into a timestamp with time zone, decimals wider than 38 digits) are
  flagged at compile time with the chosen default and can be overridden per column.
- Oracle `NUMBER` without precision maps to `decimal(38, 10)` by default, configurable to
  `float64`.
- Oracle `DATE` holds a time of day, so it maps to `timestamp`, never to `date`. Users can
  cast to `date` explicitly.
- Time zones: all zoned timestamps are normalised to UTC; display uses the user's zone.
- Strings use Arrow's view layout (`Utf8View`) for fast filtering and joins.
