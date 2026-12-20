# Benchmark results

## Scenario S1: raw CSV to typed Parquet

[s1_orders.yaml](s1_orders.yaml) reads a CSV export where every column is text, casts four
columns (including a `dd/MM/yyyy` date and a decimal), sends rows that fail the cast to a
reject table, derives two columns, and writes:

- the cleaned rows to Parquet (ZSTD),
- a monthly aggregate by country (count, sum, approximate distinct customers),
- the rejected rows to Parquet.

Input: `datakiln gen-orders` with a 0.1% bad-row ratio. Reproduce with:

```sh
cargo build --release
bench/run.sh 10000000 /path/to/work_dir
```

### 2026-12-19, code at commit e5bdb13, laptop

Hardware: Intel Core i7-1355U (10 cores, 12 threads), 32 GB RAM, NVMe, Linux 6.8. The
machine was running other workloads (load average about 14 during the runs), so these
numbers are conservative and noisy. Release build, default settings (all cores, no memory
limit).

| Rows | CSV size | Wall time, 3 runs | Rows per second (best run) |
|---|---|---|---|
| 1,000,000 | 46 MB | 0.48 s, 0.40 s, 0.45 s | 2.5 million |
| 10,000,000 | 467 MB | 5.61 s, 6.29 s, 5.98 s | 1.8 million |

Wall time covers the whole `datakiln run` process: start, compile, read, transform, write
three outputs, commit. Output: 9,990,013 cleaned rows (113 MB Parquet), 384 monthly rows,
9,987 rejected rows.

**Known gap at that commit:** the CSV was read and cast three times, once per consumer.
Fixed in the next measurement.

### 2026-12-19, shared steps, DataFusion 55, same laptop

Outputs read by several consumers (here: the cast step's base feeding `out` and `reject`,
and the cleaned stream feeding two sinks) are now computed once per run and spilled to
Arrow IPC files (LZ4) in the run's scratch directory, which consumers then read. Load
average 10 to 12 during the runs.

| Rows | Wall time, 4 runs | Rows per second (best run) |
|---|---|---|
| 10,000,000 | 3.21 s, 3.12 s, 2.97 s, 4.70 s | 3.4 million |

About twice as fast as the first measurement, and every consumer now sees exactly the same
rows, which matters for database sources and non-deterministic expressions.

### SQL over the output

`datakiln sql` over the 10-million-row Parquet output, grouping by country and year with
count and sum: 0.10 to 0.12 s (3 runs), including registering the table.

### Memory budget

Sorting 10 million rows and deduplicating them by key, two sinks in one run, input CSV
read with types inferred, spill files on an NTFS partition mounted through FUSE (slow):

| `--memory-limit` | Result | Wall time | Peak process memory |
|---|---|---|---|
| 1G | succeeded (10,000,000 sorted rows, 9,900,944 deduplicated rows) | 46.8 s | 1.18 GB |
| 256M | failed: "Resources exhausted" in the external sort | — | 0.68 GB |
| 256M, `--partitions 4` | failed: "Resources exhausted" in the sort merge | — | 0.78 GB |

## Comparison with DuckDB, same laptop, same files

2026-12-20. Datakiln at commit 85c09a0 (DataFusion 55), release build; DuckDB 2.0.1 (Python
package). Same machine as above, still running other workloads: load average between 5 and
12 during the runs. Both engines use all cores and read the same Parquet files from the
same NVMe disk, which the OS had cached after the first run.

### TPC-H, scale factor 10 (60 million `lineitem` rows, 2.2 GB of Parquet)

Data and the 22 queries come from DuckDB's `tpch` extension ([tpch/gen.py](tpch/gen.py));
each query ran three times per engine and the table shows the median in seconds. Datakiln
times are the query's own, measured by `datakiln sql`, one process per run
([tpch/datakiln_run.sh](tpch/datakiln_run.sh)); DuckDB times come from
[tpch/duckdb_run.py](tpch/duckdb_run.py). All 22 queries completed on both engines.

| Query | Datakiln | DuckDB, one connection | DuckDB, new connection per run |
|---|---|---|---|
| Q01 | 1.43 | 0.66 | 0.41 |
| Q02 | 0.40 | 0.18 | 0.15 |
| Q03 | 0.98 | 0.80 | 0.53 |
| Q04 | 0.47 | 0.36 | 0.27 |
| Q05 | 1.49 | 0.85 | 0.55 |
| Q06 | 0.59 | 0.37 | 0.23 |
| Q07 | 2.45 | 0.86 | 0.88 |
| Q08 | 1.53 | 1.05 | 1.08 |
| Q09 | 2.51 | 1.79 | 1.84 |
| Q10 | 1.29 | 0.85 | 0.85 |
| Q11 | 0.34 | 0.18 | 0.16 |
| Q12 | 0.71 | 0.40 | 0.36 |
| Q13 | 0.95 | 1.14 | 1.17 |
| Q14 | 0.63 | 0.64 | 0.65 |
| Q15 | 1.27 | 0.64 | 0.61 |
| Q16 | 0.34 | 0.21 | 0.20 |
| Q17 | 2.34 | 0.90 | 0.86 |
| Q18 | 3.59 | 1.13 | 1.11 |
| Q19 | 0.96 | 0.68 | 0.62 |
| Q20 | 0.97 | 0.71 | 0.72 |
| Q21 | 3.08 | 1.59 | 1.59 |
| Q22 | 0.21 | 0.22 | 0.22 |
| **Total** | **28.5** | **16.2** | **15.1** |

**DuckDB is about 1.9 times faster in total** on this workload. Datakiln is faster or level
on Q13, Q14 and Q22, and between 1.2 and 3.2 times slower on the others. The largest gaps
(Q18, Q07, Q17) involve large joins and aggregations over `lineitem`. Datakiln adds no
query-engine optimizations of its own to DataFusion yet.

### Scenario S1 at 10 million rows

The same S1 work written as DuckDB SQL ([s1_duckdb.py](s1_duckdb.py)): read every column as
text, cast four columns with `try_cast` and `try_strptime`, route rows failing a cast to a
reject table, derive two columns, write cleaned rows, a monthly aggregate and the rejects
to Parquet (ZSTD). Both produced 9,990,013 cleaned rows, 384 monthly rows and 9,987
rejected rows.

| Engine | Wall time, 3 runs |
|---|---|
| DuckDB 2.0.1, script | 2.12 s, 2.06 s, 2.02 s |
| Datakiln, `datakiln run bench/s1_orders.yaml` | 2.86 s, 4.09 s, 4.10 s |

DuckDB is 1.4 to 2 times faster. The Datakiln run also does work the DuckDB script does not:
an error code, message and step for every rejected row, outputs staged and moved into place
only after every sink has finished writing, and Parquet directories written in parallel.
No measurement here isolates what each of those costs.

### What this means

On one machine, Datakiln's engine is not faster than DuckDB: on these runs it is behind it.
The reasons to choose Datakiln over a DuckDB script are elsewhere: versioned pipelines that
the Studio can edit, reject ports, staged commits, scheduling, users and secrets, the
connectors, and spreading one query over several machines. Speed work (tuning, Parquet
filter pushdown, DataFusion upgrades) has not started.

### Not measured yet

- Spilling hash joins and lookups.
- Distributed query speed: the distributed path was tested for correctness on one laptop,
  which says nothing about how it scales.
- The 100-million-row target in [01-scope-and-goals](../docs/architecture/01-scope-and-goals.md)
  (needs a quiet machine with more free disk than this one had).

## Scale test: 1 billion rows on one laptop

2026-12-20. [bench/scale](scale/): orders generated by `datakiln gen-orders` in 10-million-row
chunks with disjoint ids and stored as Parquet with **every column as text**, so the casts,
the reject routing and the date parsing happen inside the timed pipeline (CSV parsing is not
measured here). The ETL is scenario S1 ([scale/etl.yaml](scale/etl.yaml), DuckDB version
[scale/etl_duckdb.py](scale/etl_duckdb.py)); the queries ([scale/queries](scale/queries)) read
the cleaned orders that Datakiln wrote, the same files for both engines.

Hardware: the same laptop (Intel i7-1355U, 12 threads, 32 GB RAM). Data and temporary files on
an NTFS partition mounted through FUSE (slow). The machine ran other work: load average 20 to
28 during the 1-billion-row runs, so absolute times are pessimistic and noisy. Datakiln built
from this commit; DuckDB 2.0.1. Both engines limited to 12 GB of memory, one process per run,
each test run twice with the engine order alternated ([scale/run_size.sh](scale/run_size.sh)).
Times are the work itself; peak memory is the process's maximum resident size.

Both engines gave identical results on every test: 999,000,458 cleaned orders, 999,542
rejected rows, 384 monthly rows, and the same query answers.

| 1,000,000,000 rows | Datakiln | DuckDB | Datakiln peak memory | DuckDB peak memory |
|---|---|---|---|---|
| ETL: cast, rejects, derive, 3 Parquet outputs | 651 s, 850 s | 312 s, 349 s | 1.3 GB | 0.9 to 1.7 GB |
| Q1 scan and aggregate by country and month | 16.8 s, 15.9 s | 12.3 s, 10.4 s | 0.4 GB | 0.7 GB |
| Q2 top customers (1 million groups) | 44.8 s, 40.5 s | 36.4 s, 35.0 s | 0.5 GB | 3.0 GB |
| Q3 join with a dimension table | 29.4 s, 27.8 s | 14.8 s, 11.4 s | 0.4 GB | 1.4 GB |
| Q4 duplicate ids (about 1 billion groups) | 205 s, spilled 15 GB to disk | stopped before it finished | 7.4 GB | — |

The test was stopped during Q4 to save time, so Q4 has no DuckDB time and Q5 (top 100
orders) did not run at this size.

At 100 million rows (same setup, load average 2 to 14):

| 100,000,000 rows | Datakiln | DuckDB |
|---|---|---|
| ETL | 48.7 s, 66.1 s | 28.2 s, 28.4 s |
| Q1 scan and aggregate | 0.70 s, 0.57 s | 0.48 s, 0.48 s |
| Q2 top customers | 2.83 s, 2.89 s | 2.46 s, 2.66 s |
| Q3 join | 2.09 s, 1.86 s | 0.60 s, 0.77 s |
| Q4 duplicate ids | 6.10 s, 5.35 s (6.5 GB memory) | 2.46 s, 2.75 s (3.6 GB) |
| Q5 top 100 orders | 1.34 s, 1.03 s | 0.78 s, 1.06 s |

What this shows:

- Datakiln processes a billion rows on a laptop with a 12 GB memory limit: the ETL used at
  most 1.3 GB, and the billion-group aggregation spilled to disk and finished.
- DuckDB is faster: about 2 to 2.5 times on the ETL, 1.1 to 2.5 times on the queries. Times
  grow roughly linearly from 100 million to 1 billion rows for both engines.
- **Shared outputs do not scale on disk.** By default `datakiln run` computes an output read by
  several steps once and spills it to the scratch directory. For this pipeline that is about
  300 bytes per row: at 100 million rows it had written 30 GB without finishing (twice). The
  runs above use `--no-share`, which recomputes those outputs instead. Spilling only what
  cannot be streamed, or compressing it better, is needed before sharing is usable at scale.
