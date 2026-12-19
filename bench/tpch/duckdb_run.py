"""Run the TPC-H queries with DuckDB over the Parquet files; print one CSV line per run.

    python duckdb_run.py <data dir> <runs> [fresh]

With `fresh`, every run uses a new connection (no caches carried between runs), like a
`datakiln sql` process per run.
"""
import glob
import os
import sys
import time

import duckdb

data, runs = sys.argv[1], int(sys.argv[2])
fresh = len(sys.argv) > 3 and sys.argv[3] == "fresh"
label = "duckdb-fresh" if fresh else "duckdb"


def connect():
    c = duckdb.connect()
    for path in sorted(glob.glob(os.path.join(data, "*.parquet"))):
        name = os.path.basename(path)[: -len(".parquet")]
        c.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
    return c


con = connect()
for qf in sorted(glob.glob(os.path.join(data, "queries", "q*.sql"))):
    q = open(qf).read()
    for r in range(runs):
        if fresh:
            con = connect()
        t = time.perf_counter()
        try:
            rows = len(con.execute(q).fetchall())
            print(f"{label},{os.path.basename(qf)[:-4]},{r},{time.perf_counter() - t:.4f},{rows}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"{label},{os.path.basename(qf)[:-4]},{r},error,{str(e).splitlines()[0]}", flush=True)
