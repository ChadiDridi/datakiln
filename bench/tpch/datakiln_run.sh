#!/usr/bin/env bash
# Run the TPC-H queries with `datakiln sql` over the Parquet files; one CSV line per run.
#   bench/tpch/datakiln_run.sh <datakiln binary> <data dir> <runs>
# The time is the query's own (printed by datakiln on stderr), not process start-up.
set -u
bin=$1 data=$2 runs=$3
tables=()
for f in "$data"/*.parquet; do n=$(basename "$f" .parquet); tables+=(-t "$n=$f"); done
for qf in "$data"/queries/q*.sql; do
  q=$(basename "$qf" .sql)
  for ((r = 0; r < runs; r++)); do
    out=$("$bin" sql "$(cat "$qf")" "${tables[@]}" 2>&1 >/dev/null)
    t=$(printf '%s\n' "$out" | grep -E '^[0-9]+\.[0-9]+s$' | tail -1 | tr -d s)
    if [ -n "$t" ]; then echo "datakiln,$q,$r,$t"; else echo "datakiln,$q,$r,error,$(printf '%s' "$out" | head -1)"; fi
  done
done
