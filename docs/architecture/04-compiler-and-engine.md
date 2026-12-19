# 04. Compiler and engine

## Why an own IR above DataFusion

DataFusion is the execution core, but a low-code pipeline is not a single query:

- A pipeline is a **DAG with several roots**: it can write to several sinks, and a step's
  output can feed several downstream steps. A DataFusion plan is a tree with one root.
- Steps have **reject ports**: row-level errors must be routed, not raised.
- Lineage, the Studio's per-port schemas, the Talend importer and remote workers all need a
  stable, serializable, engine-independent representation.

So the compiler produces a Datakiln IR, and the engine lowers the IR to DataFusion plans
plus a few custom operators.

## Compiler stages

```mermaid
flowchart LR
  A[Spec YAML] --> B[1 Parse]
  B --> C[2 Resolve]
  C --> D[3 Validate graph]
  D --> E[4 Type check]
  E --> F[5 Lower to IR]
  F --> G[6 Optimize IR]
  G --> H[7 Physical plan]
  H --> I[Execute]
```

| Stage | Input → output | Work | Errors reported |
|---|---|---|---|
| 1 Parse | text → `PipelineSpec` | serde with versioned `apiVersion`, conversion of older versions | syntax, unknown fields, with line and column |
| 2 Resolve | spec + environment → resolved spec | connections by name, parameters to typed literals, environment overrides, step type registry lookup | unknown connection, missing parameter, unknown step type |
| 3 Validate graph | resolved spec → graph | build the DAG, check acyclicity, required ports connected, port arity, unique ids | cycle (with path), dangling port, missing input |
| 4 Type check | graph → typed graph | topological pass; each step computes its output schemas from its input schemas and config; expressions parsed and typed; source schemas from connector discovery (cached) | type mismatch, unknown column, lossy cast warning, all located by step and field |
| 5 Lower to IR | typed graph → IR DAG | each step becomes one or more relational IR nodes | — |
| 6 Optimize IR | IR → IR | projection and filter pushdown into scans (negotiated with connectors), merge adjacent projections, constant folding, detect shared subgraphs and choose their strategy, choose join strategies | — |
| 7 Physical plan | IR → execution graph | one DataFusion logical plan per sink root, shared nodes replaced by tee references, then DataFusion optimization and physical planning with custom extension nodes | — |

Stages 1 to 4 run on every edit in the Studio (target: under 100 ms for 100 steps, with
cached source schemas). The result gives the Studio the schema on every port and a list of
located problems.

## IR

The IR is a DAG of relational nodes, serialized with `serde` (MessagePack on the wire,
JSON for debugging and tests).

```rust
pub struct IrPipeline {
    pub nodes: Vec<IrNode>,          // index = NodeId
    pub edges: Vec<IrEdge>,          // (from NodeId, port) -> (to NodeId, port)
    pub params: BTreeMap<String, ScalarValue>,
    pub spec_hash: [u8; 32],
}

pub struct IrNode {
    pub id: NodeId,
    pub step_id: StepId,             // back-reference for errors, metrics and lineage
    pub op: IrOp,
    pub outputs: Vec<(PortName, SchemaRef)>,
}

pub enum IrOp {
    Scan { connection: ConnectionRef, request: ReadRequest },   // pushed-down projection, filters, limit
    Project { exprs: Vec<(Expr, String)> },
    Filter { predicate: Expr },
    Split { branches: Vec<(PortName, Expr)>, default: Option<PortName> },
    TryProject { exprs: Vec<(Expr, String)>, reject: RejectPolicy }, // casts and validations with a reject port
    Join { kind: JoinKind, on: Vec<(Expr, Expr)>, filter: Option<Expr>, strategy: JoinStrategy },
    Lookup { keys: Vec<(String, String)>, columns: Vec<String>, no_match: NoMatch },
    Aggregate { group_by: Vec<Expr>, aggs: Vec<(AggExpr, String)> },
    Sort { keys: Vec<SortExpr>, fetch: Option<usize> },
    Dedupe { keys: Vec<String>, order: Vec<SortExpr>, keep: Keep },
    Union { by_name: bool },
    Sql { query: String, inputs: Vec<(String, NodeId)> },
    Sink { connection: ConnectionRef, request: WriteRequest },
    Tee { strategy: ShareStrategy },  // inserted by the optimizer at fan-out points
}
```

`Expr` is DataFusion's `Expr`; using it directly avoids a translation layer and lets
DataFusion optimize expressions.

## Executing a DAG with several roots

### Fan-out (shared subgraphs)

When a node's output feeds more than one consumer, the optimizer inserts a `Tee` and picks a
`ShareStrategy`:

| Strategy | How | When |
|---|---|---|
| `Stream` | The shared subplan runs **once**. `TeeExec` pushes each batch into one bounded channel per consumer. Consumers run concurrently. | Consumers can progress together |
| `StreamSpill` (default) | Like `Stream`, but when a consumer's channel is full the tee writes its batches to an Arrow IPC spill file and the consumer reads them back later | One consumer is much slower or blocks (for example a sort), and the shared input is large |
| `Materialize` | The shared subplan writes to a scratch Arrow IPC or Parquet file; consumers read the file | A consumer must start after another finishes (ordering dependencies), or a consumer needs to scan its input more than once |
| `Recompute` | Each consumer runs its own copy of the subplan | Only for cheap, deterministic, repeatable subplans (for example a filtered lakehouse scan); never for databases under change, APIs or queues |

Default: `StreamSpill`, so a slow branch never blocks the others and memory stays bounded.
`Recompute` is never chosen automatically for sources that are not snapshot-consistent.

### Reject ports

Steps that can fail per row (cast, validate, lookup with `on_no_match: reject`) are lowered
to `TryProject`, which evaluates expressions with `try_` semantics and produces, in one pass:

- the normal columns,
- a boolean `__ok` column,
- `__error_code`, `__error_message`, `__error_step` columns (null when ok).

A `SplitExec` then routes rows to the `out` and `reject` ports in one pass over each batch
(one `filter` kernel per output on the same batch), feeding two channels. The reject output
schema is the input schema plus the three error columns.

Unconnected reject ports follow the step's `on_error` policy:

| Policy | Behaviour |
|---|---|
| `fail` (default) | The run fails at the first rejected batch; the error shows up to 20 sample rows |
| `drop` | Rejected rows are counted in metrics and dropped |
| `reject` | Required to be connected; compile error otherwise |

Sinks can reject rows refused by the target. Detection happens in two places:

1. **Before writing (most cases):** the engine checks the constraints it knows from
   discovery (not null, string length, numeric precision, declared unique keys within the
   batch) in a `TryProject` in front of the sink. These rejects flow during the write phase
   like any other reject.
2. **At the target (remaining cases, such as foreign keys or triggers):**
   - `batched` and `transaction` strategies: on a failed batch the sink bisects it inside a
     savepoint to isolate failing rows (at most log2(batch size) extra round trips), sends
     them to `reject` and writes the rest.
   - `staging` strategy: the apply statement runs during **prepare**, inside the open
     transaction. If it fails, the sink re-applies in chunks under savepoints, bisecting
     failing chunks; isolated rows go to `reject`. The transaction stays open until commit.
   - Delta sinks: Delta has no target-side constraints beyond schema and declared check
     constraints, which the engine evaluates before writing.

Sinks fed by another sink's `reject` port depend on it: they can only finish their input
after the upstream sink has prepared. The engine therefore prepares sinks in topological
order of these dependencies, and commits in the same order (see
[05-connectors.md](05-connectors.md#commit-protocol-and-delivery-guarantees)).

### Running the roots

The engine builds one DataFusion `ExecutionPlan` per sink. Shared parts point to the same
`TeeExec` instance. All sink plans are driven concurrently on the Tokio runtime; the run
finishes when every sink has prepared its commit, in dependency order when a sink is fed by
another sink's reject port (see the commit protocol in
[05-connectors.md](05-connectors.md#commit-protocol-and-delivery-guarantees)).

## Execution model

- **Batches:** Arrow `RecordBatch`, default 8,192 rows, tunable per run.
- **Parallelism:** `target_partitions` = number of cores by default. Sources expose
  partitions (file splits, Parquet row groups, primary key ranges, Postgres block ranges),
  and DataFusion repartitions by hash for joins and aggregations.
- **Pull-based streaming:** DataFusion operators pull batches. Bounded channels in
  repartitions and tees provide backpressure, so a slow sink slows the sources down instead
  of filling memory.
- **Cancellation:** every run has a cancellation token; operators check it between batches;
  sinks abort their uncommitted writes.

### Memory and spilling

- Each worker has one memory pool (DataFusion `FairSpillPool`) sized by
  `worker.memory_limit` (default 70% of RAM). Each task gets a share by its declared slot
  size.
- Operators that spill: sort, grouped aggregation, sort-merge join, tee buffers.
- **Hash join does not appear to spill in released DataFusion versions** (secondary
  sources, conflicting drafts; **to verify** against DataFusion's own documentation before
  v0.1). Mitigations assume it does not:
  1. The optimizer uses source statistics (row counts from discovery, file metadata) to
     pick a hash join only when the build side is estimated below
     `engine.hash_join_max_build_bytes` (default 25% of the task's memory share), and a
     sort-merge join otherwise.
  2. If a hash join still exhausts memory, the engine retries the task once with
     sort-merge joins forced, and records a warning with the statistics so the user can fix
     the estimate. The automatic retry only applies when **no sink has made data visible**:
     every sink uses a deferred-visibility strategy (Delta, `staging`, `transaction`, files)
     or a `batched` database sink in merge mode, where re-writing is harmless. Otherwise
     (a `batched` sink in append mode, or a long-running CDC task) the task fails with the
     statistics and a suggestion, and the normal retry policy applies.
  3. When DataFusion gains a spilling hash join, the default changes; the retry remains as a
     safety net.
- Spill files go to a per-run scratch directory with a size cap
  (`worker.scratch_limit`, default 100 GB) and are deleted at the end of the run.

### Performance design

| Technique | Where |
|---|---|
| Columnar, vectorized kernels (SIMD) | Arrow compute and DataFusion |
| Projection and filter pushdown | Into SQL sent to databases, Parquet row-group and page pruning, Delta file skipping |
| Binary bulk protocols | Postgres `COPY ... (FORMAT binary)` for reads and writes; SQL Server bulk copy; MySQL streaming result sets |
| Parallel extraction | Primary key or block-range partitioning of database tables, configurable max connections per source |
| Zero-copy | Arrow buffers shared across operators; Arrow IPC to the Studio without conversion |
| String views | `Utf8View` for cheap comparisons and slicing |
| Parquet writing | ZSTD level 3, about 128 MB row groups, statistics and page indexes on, dictionary encoding for low-cardinality columns |
| Fast CSV | Arrow CSV reader in parallel chunks with schema inference on a sample |
| Allocation | mimalloc as global allocator |

## Preview

Preview gives the Studio the data on any port, quickly, while the user edits.

1. The compiler cuts the subgraph upstream of the selected port.
2. Each source in the subgraph reads a **sample**: first N rows (default 10,000) of a file
   or table, with `LIMIT` pushed down, or a database sampling clause when the connector
   supports it.
3. Source samples are cached in the preview cache (Arrow IPC files on scratch disk, keyed by
   connection, source config hash and sample size, LRU, 15-minute TTL). Editing a downstream
   step recomputes only the transforms, in memory.
4. The subgraph runs in preview mode: small memory budget (256 MB), 30-second timeout, no
   sink writes, no state changes.
5. The response is an Arrow IPC stream with the first 1,000 rows of the selected port plus
   row counts per step, so the canvas can show counts on every edge.

Joins and filters on samples can return few or no rows. The Studio labels results as
"sampled" and offers "Run on full data", which runs the subgraph as a real task with a
row limit on the output only.

Target: under 2 s at the 95th percentile when source samples are cached.
