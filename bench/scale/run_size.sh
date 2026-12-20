#!/usr/bin/env bash
# Run the scale tests for the input already in <work>/text; append results to <results.jsonl>.
#   bench/scale/run_size.sh <datakiln binary> <python with duckdb> <work dir> <label> <results.jsonl> [share]
# Each test runs twice per engine, alternating which engine goes first. Both engines get a
# 12 GB memory limit and spill to <work>/tmp. With `share`, also runs the Datakiln ETL with
# shared outputs (computed once, spilled to disk), which the harness caps at 30 GB of temp.
# QUERIES_ONLY=1 skips the ETL and queries the orders an earlier run wrote.
set -u
bin=$1 py=$2 work=$3 size=$4 results=$5 share=${6:-}
here=$(cd "$(dirname "$0")" && pwd)
h() { "$py" -I "$here/harness.py" "$@"; }

dk_etl() { h "etl-dk-noshare-$size-$1" "$results" "$work/tmp/dk" -- "$bin" run "$here/etl.yaml" \
  -p input="$work/text" -p out_dir="$work/out-dk" --memory-limit 12G --scratch-dir "$work/tmp/dk" --no-share; }
duck_etl() { h "etl-duck-$size-$1" "$results" "$work/tmp/duck" -- "$py" -I "$here/etl_duckdb.py" \
  "$work/text" "$work/out-duck" "$work/tmp/duck" 12GB; }

if [ -z "${QUERIES_ONLY:-}" ]; then
if [ "$share" = share ]; then
  h "etl-dk-share-$size" "$results" "$work/tmp/dk" -- "$bin" run "$here/etl.yaml" \
    -p input="$work/text" -p out_dir="$work/out-dk" --memory-limit 12G --scratch-dir "$work/tmp/dk"
fi
dk_etl 1; duck_etl 1; duck_etl 2; dk_etl 2
rm -rf "$work/out-duck"
fi

# Queries over the cleaned orders written by the Datakiln ETL, same files for both engines.
for qf in "$here"/queries/q*.sql; do
  q=$(basename "$qf" .sql)
  dk_q() { h "$q-dk-$size-$1" "$results" "$work/tmp/dk" -- "$bin" sql \
    -t orders="$work/out-dk/orders" --memory-limit 12G --scratch-dir "$work/tmp/dk" -- "$(cat "$qf")"; }
  duck_q() { h "$q-duck-$size-$1" "$results" "$work/tmp/duck" -- "$py" -I "$here/duckdb_query.py" \
    "$work/out-dk/orders" "$qf" "$work/tmp/duck" 12GB; }
  dk_q 1; duck_q 1; duck_q 2; dk_q 2
done
echo "done $size"
