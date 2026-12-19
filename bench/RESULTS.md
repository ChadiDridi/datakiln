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

### Not measured yet

- Spilling hash joins and lookups.
- Comparisons with other tools on the same hardware.
- The 100-million-row target in [01-scope-and-goals](../docs/architecture/01-scope-and-goals.md)
  (needs a quiet machine with more free disk than this one had).
