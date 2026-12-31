#!/usr/bin/env bash
# Kafka loses every message and topic while order sagas run. MySQL alone has to bring them all to an end.
set -euo pipefail
cd "$(dirname "$0")/.."
RUN=${RUN:-kafka-loss-$(date +%H%M%S)} RATE=${RATE:-200} COUNT=${COUNT:-4000}
OUT=results/raw/$RUN
# Order keys come from the run name, so a repeated name would find the old orders instead of placing new ones.
[ ! -e "$OUT/load.json" ] || { echo "run $RUN exists, choose another name" >&2; exit 1; }
mkdir -p "$OUT"
export FAILURE_RATE=${FAILURE_RATE:-0.1}
bench() { docker compose run --rm -T bench "$@"; }
docker compose --profile demo up -d --wait >/dev/null 2>&1
bench orders --engine http://engine:8080 --run "$RUN" --rate "$RATE" --count "$COUNT" > "$OUT/load.json" &
LOAD=$!
sleep 10
docker compose rm -sf kafka >/dev/null 2>&1 # the broker has no volume, so its data is gone
echo "removed Kafka with all its data" | tee "$OUT/faults.txt"
docker compose up -d --wait kafka >/dev/null 2>&1
echo "started an empty Kafka" | tee -a "$OUT/faults.txt"
wait $LOAD
bench verify-orders --run "$RUN" --count "$COUNT" | tee "$OUT/verify.json"
