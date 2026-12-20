"""Run one benchmark query with DuckDB over the orders Parquet files, in a fresh process.

    python duckdb_query.py <orders dir> <query file> <temp dir> <memory limit>

Prints the query's own time (connection and view creation excluded) and the result rows.
"""
import sys
import time

import duckdb

data, qfile, tmp, mem = sys.argv[1:5]
con = duckdb.connect(config={"memory_limit": mem, "temp_directory": tmp, "max_temp_directory_size": "30GB"})
con.execute(f"CREATE VIEW orders AS SELECT * FROM read_parquet('{data}/**/*.parquet')")
t = time.perf_counter()
rows = con.execute(open(qfile).read()).fetchall()
elapsed = time.perf_counter() - t
for r in rows:
    print(" | ".join(str(v) for v in r))
print(f"query time: {elapsed:.3f}s")
