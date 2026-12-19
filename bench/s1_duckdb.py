"""Scenario S1 in DuckDB SQL, for comparison with `datakiln run s1_orders.yaml`.

    python s1_duckdb.py <input csv> <out dir>

Same work: read every column as text, cast four columns (a dd/MM/yyyy date, a decimal),
route rows that fail a cast to a reject table with the failing input, derive two columns,
write the cleaned rows, a monthly aggregate and the rejects to Parquet (ZSTD).
Prints the wall time, including connection start.
"""
import os
import shutil
import sys
import time

import duckdb

t0 = time.perf_counter()
src, out = sys.argv[1], sys.argv[2]
shutil.rmtree(out, ignore_errors=True)
os.makedirs(out)
con = duckdb.connect()
con.execute(f"""
CREATE TEMP TABLE typed AS
SELECT *,
       try_cast(order_id AS BIGINT) AS t_order_id,
       try_cast(customer_id AS BIGINT) AS t_customer_id,
       try_strptime(order_date, '%d/%m/%Y')::DATE AS t_order_date,
       try_cast(amount AS DECIMAL(12,2)) AS t_amount
FROM read_csv('{src}', all_varchar = true, header = true)
""")
bad = """(order_id IS NOT NULL AND t_order_id IS NULL)
      OR (customer_id IS NOT NULL AND t_customer_id IS NULL)
      OR (order_date IS NOT NULL AND t_order_date IS NULL)
      OR (amount IS NOT NULL AND t_amount IS NULL)"""
con.execute(f"""
CREATE TEMP VIEW clean AS
SELECT t_order_id AS order_id, t_customer_id AS customer_id, t_order_date AS order_date,
       t_amount AS amount, upper(trim(country)) AS country, status, channel,
       date_trunc('month', t_order_date) AS order_month
FROM typed WHERE NOT ({bad})
""")
con.execute(f"COPY clean TO '{out}/orders.parquet' (FORMAT parquet, COMPRESSION zstd)")
con.execute(f"""COPY (SELECT order_month, country, count(*) AS orders, sum(amount) AS revenue,
                      approx_count_distinct(customer_id) AS customers
                      FROM clean GROUP BY ALL)
               TO '{out}/monthly.parquet' (FORMAT parquet, COMPRESSION zstd)""")
con.execute(f"""COPY (SELECT order_id, customer_id, order_date, amount, country, status, channel
                      FROM typed WHERE {bad})
               TO '{out}/rejects.parquet' (FORMAT parquet, COMPRESSION zstd)""")
rows = [con.execute(f"SELECT count(*) FROM '{out}/{t}.parquet'").fetchone()[0] for t in ("orders", "monthly", "rejects")]
print(f"duckdb s1: {time.perf_counter() - t0:.2f}s orders={rows[0]} monthly={rows[1]} rejects={rows[2]}")
