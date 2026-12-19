"""Run the TPC-H queries with DuckDB over the Parquet files; print one CSV line per run.

    python duckdb_run.py <data dir> <runs>
"""
import glob
import os
import sys
import time

import duckdb

data, runs = sys.argv[1], int(sys.argv[2])
con = duckdb.connect()
for path in sorted(glob.glob(os.path.join(data, "*.parquet"))):
    name = os.path.basename(path)[: -len(".parquet")]
    con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
for qf in sorted(glob.glob(os.path.join(data, "queries", "q*.sql"))):
    q = open(qf).read()
    for r in range(runs):
        t = time.perf_counter()
        try:
            rows = len(con.execute(q).fetchall())
            print(f"duckdb,{os.path.basename(qf)[:-4]},{r},{time.perf_counter() - t:.4f},{rows}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"duckdb,{os.path.basename(qf)[:-4]},{r},error,{str(e).splitlines()[0]}", flush=True)
