#!/usr/bin/env bash
# Order sagas with failing handlers while services, engines, MySQL and Kafka are killed. Checks every saga afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."
RUN=${RUN:-chaos-$(date +%H%M%S)} RATE=${RATE:-200} COUNT=${COUNT:-9000}
OUT=results/raw/$RUN
# Order keys come from the run name, so a repeated name would find the old orders instead of placing new ones.
[ ! -e "$OUT/load.json" ] || { echo "run $RUN exists, choose another name" >&2; exit 1; }
mkdir -p "$OUT"
export FAILURE_RATE=${FAILURE_RATE:-0.1}
bench() { docker compose run --rm -T bench "$@"; }
docker compose --profile demo up -d --wait >/dev/null 2>&1
bench orders --engine http://engine:8080 --run "$RUN" --rate "$RATE" --count "$COUNT" > "$OUT/load.json" &
LOAD=$!
start=$SECONDS
note() { echo "t+$((SECONDS - start))s $*" | tee -a "$OUT/faults.txt"; }
crash() { # crash <service> <seconds down>
  local id; id=$(docker compose --profile demo ps -q "$1" | head -1)
  docker kill -s KILL "$id" >/dev/null; note "SIGKILL $1"
  sleep "$2"; docker start "$id" >/dev/null; note "started $1"
}
sleep 6
crash payment 3
crash engine 3
crash inventory 2
crash mysql 4
sleep 5
crash kafka 4
sleep 3
crash shipping 2
wait $LOAD
bench verify-orders --run "$RUN" --count "$COUNT" | tee "$OUT/verify.json"
