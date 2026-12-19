# 11. Architecture decision records

Each record states the context, the decision, the alternatives considered and the
consequences. Status: **Accepted** unless noted.

## ADR-001: Rust as the implementation language

- **Context:** The product's value is speed and a small on-premises footprint. The engine
  must process millions of rows per second per core with predictable memory.
- **Decision:** Rust for everything except the Studio (TypeScript) and optional plugins.
- **Alternatives:** Go: simpler, but has no mature embeddable query engine (Arrow Go exists,
  but nothing like DataFusion), and garbage collection makes large in-memory batches less
  predictable. JVM: what incumbents use; the footprint and start-up time are what we want to
  beat. C++: fast, but slower development and memory-safety risk.
- **Consequences:** Access to Arrow, DataFusion, delta-rs, object_store. Slower compile
  times and a smaller hiring pool; contributors need Rust experience for the core.

## ADR-002: DataFusion as the execution engine

- **Context:** Writing a vectorized engine from scratch is years of work.
- **Decision:** Embed Apache DataFusion and extend it with custom table providers, logical
  extension nodes and physical operators.
- **Alternatives:** Polars: excellent DataFrame library but less designed for embedding
  custom sources, sinks and operators in its planner. DuckDB embedded: very fast, but a C++
  dependency (breaks the pure Rust build), single-process design and limited extensibility
  of operators from Rust. Own engine: not justified.
- **Consequences:** Strong SQL support, extensibility, active Apache community. We inherit
  DataFusion's limits (hash join likely does not spill yet, to verify, see [04](04-compiler-and-engine.md#memory-and-spilling))
  and follow its release cadence (breaking API changes about monthly); upgrades are
  scheduled work.

## ADR-003: Own DAG IR above DataFusion plans

- **Context:** Pipelines have several sinks, shared steps and reject ports; DataFusion
  plans are single-rooted trees.
- **Decision:** A Datakiln IR (DAG) between specs and DataFusion plans; tees for fan-out,
  split operators for rejects ([04](04-compiler-and-engine.md#executing-a-dag-with-several-roots)).
- **Alternatives:** Compile each sink to an independent plan (re-reads sources, breaks
  consistency, wastes work). Model rejects as errors (loses the main low-code feature).
- **Consequences:** One more layer to maintain, but stable for lineage, workers, the Studio
  and the Talend importer, and an option to change engines later.

## ADR-004: Delta Lake first, Iceberg later

- **Context:** Managed tables need ACID commits, merge, delete and compaction from Rust.
  As of iceberg-rust 0.10, it supports reads and appends, with row-level commits and
  compaction still groundwork; releases 0.11 and 0.12 exist and must be checked
  **(to verify)**. delta-rs (0.32 when checked; 1.1.2 is current on crates.io, to verify) lists merge, update, delete, optimize and Z-order as done.
- **Decision:** Delta Lake (delta-rs) for managed tables in v0.1 and v0.2, behind a
  `TableFormat` trait. Read Iceberg tables in v0.2; write Iceberg when iceberg-rust
  supports row deltas and rewrites.
- **Alternatives:** Iceberg only (blocks merge and maintenance); own format (lock-in).
- **Consequences:** Tables readable by Spark, Trino, DuckDB and others. Iceberg is the
  growing standard, so the dual-format work is planned, not optional. Avoid Delta features
  delta-rs cannot write (deletion vectors).

## ADR-005: SQLite for single node, Postgres for high availability

- **Context:** First install must be trivial; production needs HA.
- **Decision:** `kiln-meta` supports both through `sqlx`. The queue uses
  `FOR UPDATE SKIP LOCKED` on Postgres and an in-process dispatcher on SQLite.
- **Alternatives:** Postgres only (heavier first experience); embedded key-value store
  (no SQL for admins, harder HA).
- **Consequences:** Two migration sets and tests on both backends. Migration from SQLite to
  Postgres is provided as a command (`datakiln admin migrate-metadata`).

## ADR-006: SQL expression syntax for formulas

- **Context:** Low-code users need formulas; Talend uses Java, Informatica its own language.
- **Decision:** SQL expressions, typed at compile time, with a Datakiln function library
  that eases migration (Java date patterns, Talend-like helpers).
- **Alternatives:** Own language (learning cost, tooling cost); JavaScript or Python
  (per-row interpretation is slow and needs sandboxing).
- **Consequences:** Expressions vectorize through DataFusion; one syntax for expressions,
  SQL steps and the SQL editor.

## ADR-007: Versioned YAML specs as the source of truth

- **Decision:** Pipelines and jobs are declarative specs (`apiVersion`), stored in the
  metadata store and optionally in Git; the canvas is a view of the spec.
- **Alternatives:** Binary or opaque project files (Talend's approach makes diffs and reviews
  hard); code-first only (excludes low-code users).
- **Consequences:** Reviewable diffs, CI validation, promotion between environments. Spec
  evolution needs converters and tests.

## ADR-008: Core connectors in process, others through a plugin protocol on Arrow Flight

- **Decision:** High-volume connectors are native Rust in the binary; others (JDBC, Python,
  third party) run out of process and exchange Arrow batches over Flight.
- **Alternatives:** Everything in process (forces Rust for every connector, and native
  libraries into the binary); everything out of process (serialization costs on the hot
  path).
- **Consequences:** The single-binary promise holds for core connectors; the JDBC pack needs
  a Java runtime, stated clearly in the docs.

## ADR-009: Scale up first, scale out by distributing runs

- **Context:** Most on-premises pipelines fit on one modern server; distributed query
  execution is complex.
- **Decision:** v0.1 and v0.2 run each task on one worker using all its cores; many workers
  share the queue. Distributed execution of a single task (stages and shuffles over Arrow
  Flight, possibly building on DataFusion's distributed projects) is evaluated in v0.3.
- **Consequences:** Simpler failure handling and debugging. Very large single tasks are
  limited by one machine's disk and memory until v0.3.

## ADR-010: Custom code through WebAssembly; Python through plugins

- **Decision:** Custom functions and steps compile to WebAssembly and run sandboxed in
  `wasmtime`, batch at a time. Python runs only through the plugin protocol, off by default.
- **Consequences:** Safe by default on shared workers; Python users have a path without
  putting an interpreter in the engine.

## ADR-011: Licence Apache-2.0

- **Decision:** Apache License 2.0 for the whole repository. Contributions under the
  Developer Certificate of Origin (signed-off commits), no copyright assignment.
- **Alternatives:** AGPL (protects against cloud resale but scares enterprise adopters);
  BSL or source-available (not open source, harms adoption).
- **Consequences:** Maximum adoption. Any commercial model is built on support, long-term
  support builds and migration services rather than restricted features
  (see open questions in [12](12-roadmap-and-risks.md#open-questions)).

## ADR-012: No outbound telemetry

- **Decision:** The product makes no network calls the administrator did not configure.
  Optional, explicit, documented usage reporting may be added later, off by default.
- **Consequences:** Fit for regulated and air-gapped environments; product usage insights
  come from users, not telemetry.
