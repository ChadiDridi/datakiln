"""Generate TPC-H data as Parquet with DuckDB's dbgen, and the 22 queries.

    python gen.py <scale factor> <out dir>

Writes <out dir>/<table>.parquet and <out dir>/queries/qNN.sql.
"""
import os
import sys

import duckdb

sf, out = float(sys.argv[1]), sys.argv[2]
os.makedirs(os.path.join(out, "queries"), exist_ok=True)
con = duckdb.connect()
con.execute("INSTALL tpch; LOAD tpch")
con.execute(f"CALL dbgen(sf={sf})")
for (table,) in con.execute("SHOW TABLES").fetchall():
    con.execute(f"COPY {table} TO '{out}/{table}.parquet' (FORMAT parquet, COMPRESSION zstd)")
for nr, query in con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall():
    with open(os.path.join(out, "queries", f"q{nr:02d}.sql"), "w") as f:
        f.write(query)
print("ok", out)
