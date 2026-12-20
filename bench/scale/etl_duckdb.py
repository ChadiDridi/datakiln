"""Scale test ETL (etl.yaml) in DuckDB SQL.

    python etl_duckdb.py <input dir> <out dir> <temp dir> <memory limit, e.g. 12GB>

Same work as etl.yaml: cast four text columns (a dd/MM/yyyy date, a decimal), send rows
that fail a cast to a reject table, derive two columns, write the cleaned rows, a monthly
aggregate and the rejects to Parquet (ZSTD). Unlike ../s1_duckdb.py, the typed rows are a
view, not a temporary table, so nothing the size of the input is held in memory or on disk;
each output re-reads the input, as `datakiln run --no-share` does.
"""
import os
import shutil
import sys
import time

import duckdb

t0 = time.perf_counter()
src, out, tmp, mem = sys.argv[1:5]
shutil.rmtree(out, ignore_errors=True)
os.makedirs(out)
con = duckdb.connect(config={"memory_limit": mem, "temp_directory": tmp, "max_temp_directory_size": "30GB"})
con.execute(f"""
CREATE VIEW typed AS
SELECT *,
       try_cast(order_id AS BIGINT) AS t_order_id,
       try_cast(customer_id AS BIGINT) AS t_customer_id,
       try_strptime(order_date, '%d/%m/%Y')::DATE AS t_order_date,
       try_cast(amount AS DECIMAL(12,2)) AS t_amount
FROM read_parquet('{src}/*.parquet')
""")
bad = """(order_id IS NOT NULL AND t_order_id IS NULL)
      OR (customer_id IS NOT NULL AND t_customer_id IS NULL)
      OR (order_date IS NOT NULL AND t_order_date IS NULL)
      OR (amount IS NOT NULL AND t_amount IS NULL)"""
con.execute(f"""
CREATE VIEW clean AS
SELECT t_order_id AS order_id, t_customer_id AS customer_id, t_order_date AS order_date,
       t_amount AS amount, upper(trim(country)) AS country, status, channel,
       date_trunc('month', t_order_date) AS order_month
FROM typed WHERE NOT ({bad})
""")
con.execute(f"COPY clean TO '{out}/orders' (FORMAT parquet, COMPRESSION zstd, PER_THREAD_OUTPUT true)")
con.execute(f"""COPY (SELECT order_month, country, count(*) AS orders, sum(amount) AS revenue,
                      approx_count_distinct(customer_id) AS customers
                      FROM clean GROUP BY ALL)
               TO '{out}/monthly.parquet' (FORMAT parquet, COMPRESSION zstd)""")
con.execute(f"""COPY (SELECT order_id, customer_id, order_date, amount, country, status, channel
                      FROM typed WHERE {bad})
               TO '{out}/rejects.parquet' (FORMAT parquet, COMPRESSION zstd)""")
elapsed = time.perf_counter() - t0  # the checks below are not timed
orders, revenue = con.execute(f"SELECT count(*), sum(amount) FROM '{out}/orders/*.parquet'").fetchone()
monthly = con.execute(f"SELECT count(*) FROM '{out}/monthly.parquet'").fetchone()[0]
rejects = con.execute(f"SELECT count(*) FROM '{out}/rejects.parquet'").fetchone()[0]
print(f"duckdb etl: {elapsed:.2f}s orders={orders} revenue={revenue} monthly={monthly} rejects={rejects}")
