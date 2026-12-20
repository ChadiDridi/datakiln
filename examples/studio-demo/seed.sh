#!/usr/bin/env bash
# Seed a fresh Datakiln server with the demo state used for screenshots.
# usage: seed.sh BASE_URL ADMIN_PASSWORD [SPECS_DIR]
# The server must see examples/orders/data/*.csv under <data root>/data/ (see README.md).
set -euo pipefail
U=$1; PW=$2; SPECS=${3:-$(dirname "$0")}
TOK=$(curl -sf -X POST "$U/api/login" -H 'content-type: application/json' \
  -d "{\"name\":\"admin\",\"password\":\"$PW\"}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
H=(-H "authorization: Bearer $TOK" -H 'content-type: application/json')

for f in load_orders orders_to_lake revenue_by_region orders_quality_gate; do
  python3 -c 'import sys,json;print(json.dumps({"yaml":open(sys.argv[1]).read()}))' "$SPECS/$f.yaml" \
    | curl -sf -X PUT "$U/api/pipelines/$f" "${H[@]}" -d @- >/dev/null
done

run() {
  local id
  id=$(curl -sf -X POST "$U/api/pipelines/$1/runs" "${H[@]}" -d '{}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
  for _ in $(seq 60); do
    st=$(curl -sf "$U/api/runs/$id" "${H[@]}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["status"])')
    case $st in queued|running) sleep 0.5;; *) echo "run $id $1: $st"; return;; esac
  done
  echo "run $id $1 did not finish"; exit 1
}
run load_orders
run orders_to_lake
run revenue_by_region
run orders_quality_gate
run load_orders
run orders_to_lake

curl -sf -X POST "$U/api/schedules" "${H[@]}" -d '{"pipeline":"load_orders","cron":"0 2 * * *"}' >/dev/null
curl -sf -X POST "$U/api/schedules" "${H[@]}" -d '{"pipeline":"revenue_by_region","cron":"15 * * * *"}' >/dev/null
curl -sf -X PUT "$U/api/secrets/crm_password" "${H[@]}" -d '{"value":"not-a-real-password"}' >/dev/null
curl -sf -X PUT "$U/api/connections/crm" "${H[@]}" -d '{"type":"postgres","url":"postgres://etl:${secret.crm_password}@crm-db:5432/crm"}' >/dev/null
curl -sf -X PUT "$U/api/connections/events" "${H[@]}" -d '{"type":"kafka","url":"kafka://broker-1:9092,broker-2:9092"}' >/dev/null
curl -sf -X POST "$U/api/users" "${H[@]}" -d '{"name":"amira","password":"amira-demo-pw","role":"editor"}' >/dev/null
echo seeded
