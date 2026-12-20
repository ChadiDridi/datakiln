# How Datakiln compares

This page compares Datakiln with DuckDB, ClickHouse, Snowflake, Databricks, Informatica
and Talend on heavy analytical work, using results other people published and our own
measurements. It was written on 2026-12-20.

Read it with three limits in mind:

- **Datakiln has not run any of the public benchmarks below** (ClickBench, TPC-DS). Its
  query engine is [Apache DataFusion](https://datafusion.apache.org/), so DataFusion's
  published results are shown as a **proxy for the engine only**. They leave out what
  Datakiln adds on top (pipeline compilation, staging and commit, quality checks), and
  ClickBench builds DataFusion 54.0.0 while Datakiln uses 55.3.
- **Numbers from different tables cannot be compared with each other.** They differ in
  hardware, data, timing method and caching. The text points out where.
- **The largest data Datakiln has been tested on is TPC-H scale factor 10** (60 million
  `lineitem` rows, 2.2 GB of Parquet) on a laptop. Nothing here shows how it behaves
  on billions of rows.

## 1. Datakiln, measured by us

One laptop (Intel i7-1355U, 10 cores, 32 GB, NVMe, Linux), shared with other work, details in
[bench/RESULTS.md](../bench/RESULTS.md):

| Workload | Datakiln | DuckDB 2.0.1 |
|---|---|---|
| S1: 10 M-row CSV to typed Parquet, with rejects and an aggregate | 2.9 to 4.1 s | 2.0 to 2.1 s |
| TPC-H SF10, 22 queries over Parquet, sum of medians | 28.5 s | 15.1 to 16.2 s |

DuckDB is about 1.4 to 2 times faster on one machine. Distributed SQL (several query
workers) gave the same results as one machine on TPC-H SF1 queries 1, 3, 9 and 18, run on
one laptop; it has not been timed on a real cluster.

## 2. Single machine: ClickBench

[ClickBench](https://github.com/ClickHouse/ClickBench) runs 43 queries over one table of
about 100 million rows (web analytics `hits`, 14.8 GB as Parquet). Each query runs three
times. Below, **hot** is the sum over the 43 queries of the faster of runs 2 and 3, and
**cold** the sum of the first runs. These are our own sums of the published result files,
computed with [bench/published/clickbench_sum.py](../bench/published/clickbench_sum.py);
they are not ClickBench's own score (a geometric mean of ratios to the best system).
Results files are from the repository at commit
[`82dea34`](https://github.com/ClickHouse/ClickBench/tree/82dea34d).

AWS [c6a.4xlarge](https://aws.amazon.com/ec2/instance-types/c6a/) (16 vCPU, 32 GiB, 500 GB gp2 disk, ClickBench's reference machine):

| System | Result file (date) | Hot | Cold | Load |
|---|---|---|---|---|
| ClickHouse | [clickhouse/…/20261219/c6a.4xlarge.json](https://github.com/ClickHouse/ClickBench/blob/82dea34d/clickhouse/results/20261219/c6a.4xlarge.json) | 8.98 s | 90.1 s | 161 s |
| DuckDB, own format | [duckdb/…/20261212/c6a.4xlarge.json](https://github.com/ClickHouse/ClickBench/blob/82dea34d/duckdb/results/20261212/c6a.4xlarge.json) | 24.9 s | 114.3 s | 109 s |
| DuckDB, Parquet | [duckdb-parquet/…/20261212/c6a.4xlarge.json](https://github.com/ClickHouse/ClickBench/blob/82dea34d/duckdb-parquet/results/20261212/c6a.4xlarge.json) | 33.1 s | 123.3 s | none |
| DataFusion, Parquet (engine proxy) | [datafusion/…/20261212/c6a.4xlarge.json](https://github.com/ClickHouse/ClickBench/blob/82dea34d/datafusion/results/20261212/c6a.4xlarge.json) | 44.9 s | 183.2 s | none |

AWS [c6a.metal](https://aws.amazon.com/ec2/instance-types/c6a/) (192 vCPU, 384 GiB):

| System | Date | Hot | Cold |
|---|---|---|---|
| ClickHouse | 2026-12-19 | 2.25 s | 75.8 s |
| DuckDB, own format | 2026-12-12 | 7.13 s | 166.3 s |
| DuckDB, Parquet | 2026-12-12 | 10.5 s | 126.9 s |
| DataFusion, Parquet (engine proxy) | 2026-12-12 | 14.8 s | 173.7 s |

What this says: on one machine, the engine under Datakiln is behind DuckDB (about 1.4
times on Parquet) and well behind ClickHouse with its own storage format. Our own TPC-H
measurement above points the same way.

## 3. Managed warehouses: ClickBench

The same 43 queries on Snowflake and Databricks SQL warehouses. These rows **cannot be
compared with section 2**: the result files do not state the hardware behind a warehouse size, the first
run is not a true cold start (ClickBench tags them `no-cold`), and Databricks times come
from its query history API (server side), not from the client.

| System | Size | Date | Hot | Load |
|---|---|---|---|---|
| Snowflake | L | 2022-07-01 | 28.5 s | 2524 s |
| Snowflake | XL | 2022-07-01 | 19.2 s | 2524 s |
| Snowflake, standard Gen1 | L | 2026-07-27 | 81.4 s | 67 s |
| Snowflake, standard Gen2 | L | 2026-07-27 | 59.5 s | 67 s |
| Snowflake, interactive | L | 2026-07-27 | 9.7 s | 67 s |
| Databricks SQL | 2X-Small | 2025-11-10 | 71.7 s | 90 s |
| Databricks SQL | Large | 2025-11-13 | 29.9 s | 45 s |
| Databricks SQL | X-Large | 2025-11-13 | 27.5 s | 41 s |

Notes on these rows:

- The 2026 Snowflake Gen1 results stay at about 81 s from XS to 2XL, while the 2022 run
  went from 121 s (XS) to 15 s (2XL). We do not know why; do not read 81 s as Snowflake's
  speed.
- The 2022 Snowflake load (2524 s) was a `COPY` of gzip CSV; the 2026 loads took 67 s.
- We left out the Databricks results of 2025-11-06: every query took about 0.1 s at every
  size, which looks like answers served from the result cache. The current script turns that
  cache off (`SET use_cached_result = false`).
- ClickBench's notes for Snowflake (from 2022) give "One credit is: $2.016/hour" and 16
  credits per hour for X-Large, about $32 per hour. Current prices differ by region and
  edition.

## 4. Very large scale: TPC-DS 100 TB

The only audited result in this comparison. In November 2021 Databricks published an
official [TPC-DS](https://www.tpc.org/tpcds/) result at 100,000 GB
([executive summary](https://www.tpc.org/results/individual_results/Databricks/databricks~tpcds~100000~databricks_SQL_8.3~es~2021-11-02~v01.pdf),
report date 2021-11-02):

| Metric | Value |
|---|---|
| System | Databricks SQL 8.3, 1 × i3.16xlarge + 256 × i3.2xlarge (2,112 vCPU) |
| Throughput | 32,941,245 QphDS@100000GB |
| Price/performance | $157.57 per kQphDS |
| 3-year system cost | $5,190,345 |

Snowflake published a response disputing how this was presented (its page refused our
automated fetch, so we know its content only through Databricks' reply); read all three:
[Databricks' announcement](https://www.databricks.com/blog/2021/11/02/databricks-sets-official-data-warehousing-performance-record.html),
[Snowflake's response](https://www.snowflake.com/en/blog/industry-benchmarks-and-competing-with-integrity/),
[Databricks' reply](https://www.databricks.com/blog/2021/11/15/snowflake-claims-similar-price-performance-to-databricks-but-not-so-fast.html).

At the other end, DuckDB Labs ran TPC-H at scale factor 100,000 on **one** machine
(i8g.48xlarge: 192 cores, 1.5 TB RAM, 12 NVMe disks): it "completed all 22 queries", with
a median query time of 1.19 hours, spilling "about 7 terabytes of data" for some queries
([DuckDB, 2025-10-09](https://duckdb.org/2025/10/09/benchmark-results-14-lts.html)). On a
small machine, TPC-H SF100 took 166.2 s on an r6id.xlarge (4 vCPU, 32 GB)
([DuckDB, 2024-12-06](https://duckdb.org/2024/12/06/duckdb-tpch-sf100-on-mobile.html)).
Neither is an official TPC result.

Datakiln has nothing at this scale yet. Its distributed SQL is the starting point, but
pipelines and lakehouse tables still run on one machine.

## 5. Informatica and Talend

We found **no published throughput figures** (rows per second, GB per hour) for Informatica
PowerCenter, Informatica Cloud Data Integration or Talend, from the vendors or from
independent tests we could check. The licence terms we found (dated 2018, 2019 and 2024)
restrict publishing benchmarks:

| Document | Text | Source |
|---|---|---|
| Informatica License and Services Agreement (PDF from 2018) | "You can't use the Products for benchmarking or other competitive purposes." | [PDF](https://marketplace.informatica.com/content/dam/informatica-marketplace/public/eula/INFORMATICA%20LICENSE%20AND%20SERVICES%20AGREEMENT.pdf) |
| Informatica Cloud Evaluation Agreement | the customer agrees "not to disclose … the results of any performance or functional evaluation, benchmarking or test(s) of the Cloud Service" | [PDF](https://trust-sit.informatica.com/content/dam/informatica-com/en/docs/legal/cloud-evaluation-agreement.pdf) |
| Talend Cloud Services Addendum (v10.2019) | the customer may not "disclose results of any benchmark tests or performance tests of the Talend Cloud Services without Talend's prior written consent" | [PDF](https://res.cloudinary.com/talend/image/upload/v1623806939/docs/legal/cloud-services-addendum_lfqs3n.pdf) |
| Qlik Customer Agreement (2024; Qlik owns Talend) | §3.4.5: not to use the products "for any purpose that is to Qlik's detriment, including benchmarking, collecting and publishing data or analysis relating to the performance of the Qlik Products" | [PDF](https://res.cloudinary.com/talend/image/upload/v1717164967/qlik/docs/Legal/license-agreements/qlik-customer-agreement-en_veh10t.pdf) |

So the comparison with these tools is about how the work is done, not about speed:

| | Informatica / Talend | Datakiln |
|---|---|---|
| Pipeline format | Proprietary repository or generated Java | YAML in git, also editable on a canvas |
| Execution | Their own engine (PowerCenter, Cloud Data Integration) or generated Java and Spark jobs (Talend) | Vectorized columnar engine (Arrow, DataFusion) on all cores |
| Rejected rows | Reject files and error handling configured per job | `reject` ports with error code and message; quality expectations that block the commit |
| Results | Writes to databases and files | Also a Delta Lake lakehouse with SQL, time travel and a PostgreSQL endpoint for BI tools |
| Licence | Commercial | Apache 2.0 |
| Maturity | Many years of production use and a large connector catalogue | Early: a handful of connectors, no importer for existing Talend or Informatica jobs yet |

## Summary

- On one machine, Datakiln's engine is slower than DuckDB and ClickHouse. Our tests and
  the public ClickBench results agree.
- Snowflake and Databricks run on clusters sized by the customer, and Databricks holds an
  audited 100 TB TPC-DS result on 2,112 vCPU. Datakiln has not been tested at that scale or
  on a real cluster.
- Informatica and Talend publish no speed figures and their terms restrict benchmarks, so
  no fair speed comparison exists. Datakiln's case against them is open specs in git, a
  columnar engine, built-in data quality, a lakehouse and no licence fee, not measured
  speed.
