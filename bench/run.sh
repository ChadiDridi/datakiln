#!/usr/bin/env bash
# Usage: bench/run.sh <rows> <work_dir>
# Generates the S1 input once, then times `datakiln run` three times.
set -euo pipefail
rows=${1:?rows}
work=${2:?work dir}
bin=${DATAKILN:-target/release/datakiln}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
input="$work/orders_$rows.csv"
[ -f "$input" ] || "$bin" gen-orders --rows "$rows" --out "$input"
echo "input: $(du -h "$input" | cut -f1), $rows rows; $(nproc) cores"
for i in 1 2 3; do
  "$bin" run "$here/s1_orders.yaml" -p input="$input" -p out_dir="$work/out" ${EXTRA_ARGS:-}
done
