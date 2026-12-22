#!/usr/bin/env bash
# Full stack test: Kafka, Flink, Postgres. Sends 200k events, kills the Flink
# worker half way, and checks that Postgres ends up with exactly the alerts the
# Python reference expects.
set -euo pipefail
cd "$(dirname "$0")/.."
N=200000
mkdir -p data/e2e/alerts
db() { docker compose exec -T postgres psql -U tapguard -tA -c "$1"; }

docker compose up -d --build
go run ./cmd/txgen -count $N -out data/e2e/transactions.ndjson -labels data/e2e/labels.ndjson
want=$(python3 tools/replay.py --input data/e2e/transactions.ndjson --out data/e2e/reference.json --count-only)

go run ./cmd/txgen -count $N -rate 5000 -brokers localhost:29092 -labels data/e2e/labels.ndjson &
sender=$!
sleep 20
coordinator=$(docker compose ps -q jobmanager)
echo "killing the Flink worker"
docker compose kill -s SIGKILL taskmanager
sleep 5
docker compose start taskmanager   # "up" may also recreate the JobManager, which is a different failure
wait $sender
[ "$(docker compose ps -q jobmanager)" = "$coordinator" ] || { echo "the JobManager was replaced, test is invalid"; exit 1; }

for _ in $(seq 60); do
  got=$(db "SELECT count(*) FROM alerts")
  echo "alerts in Postgres: $got of $want"
  [ "$got" -ge "$want" ] && break
  sleep 5
done
sleep 10 # anything unexpected would show up now
db "SELECT json_build_object('txn_id', txn_id, 'decision', decision, 'score', score, 'reasons', reasons) FROM alerts" \
  > data/e2e/alerts/alerts.ndjson
python3 tools/verify_flink.py --input data/e2e/transactions.ndjson --output data/e2e --alerts-only
