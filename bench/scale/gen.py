"""Generate the scale benchmark input: N orders as all-text Parquet files.

    python gen.py <datakiln binary> <rows, multiple of 10 M> <out dir> <tmp dir>

Each 10-million-row chunk is written by `datakiln gen-orders` (disjoint id ranges, one seed
per chunk) to a temporary CSV, converted by DuckDB to Parquet with every column as text, and
the CSV is deleted. Keeping the columns as text means the cast, the reject routing and the
date parsing still happen inside the timed pipeline; only CSV parsing is left out.
"""
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb

CHUNK = 10_000_000
binary, rows, out, tmp = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
assert rows % CHUNK == 0, "rows must be a multiple of 10 M"
os.makedirs(out, exist_ok=True)
os.makedirs(tmp, exist_ok=True)


def chunk(k: int) -> str:
    target = os.path.join(out, f"part-{k:04d}.parquet")
    if os.path.exists(target):
        return f"{target} exists"
    csv = os.path.join(tmp, f"chunk-{k}.csv")
    subprocess.run(
        [binary, "gen-orders", "--rows", str(CHUNK), "--out", csv, "--seed", str(k + 1), "--first-id", str(k * CHUNK + 1)],
        check=True,
        capture_output=True,
    )
    con = duckdb.connect(config={"threads": 4, "memory_limit": "2GB", "temp_directory": tmp})
    partial = target + ".partial"
    con.execute(
        f"COPY (SELECT * FROM read_csv('{csv}', all_varchar = true, header = true)) "
        f"TO '{partial}' (FORMAT parquet, COMPRESSION zstd)"
    )
    con.close()
    os.remove(csv)
    os.rename(partial, target)
    return target


start = time.perf_counter()
with ThreadPoolExecutor(3) as pool:
    for i, done in enumerate(pool.map(chunk, range(rows // CHUNK)), 1):
        print(f"{i}/{rows // CHUNK} {done} {time.perf_counter() - start:.0f}s", flush=True)
