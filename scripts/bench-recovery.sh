#!/usr/bin/env bash
# SIGKILL one worker or one engine under load and measure how long work stood still.
set -euo pipefail
cd "$(dirname "$0")/.."
TARGET=${TARGET:-bench-worker} RUN=${RUN:-kill-$(date +%H%M%S)} RATE=${RATE:-300} COUNT=${COUNT:-6000} KILL_AFTER=${KILL_AFTER:-10}
OUT=results/raw/$RUN; mkdir -p "$OUT"
bench() { docker compose run --rm -T bench "$@"; }
export WORK_MS=${WORK_MS:-200}
docker compose up -d --wait mysql kafka engine >/dev/null 2>&1
docker compose --profile bench up -d bench-worker >/dev/null 2>&1
bench load --engine http://engine:8080 --run "$RUN" --rate "$RATE" --count "$COUNT" > "$OUT/load.json" &
LOAD=$!
sleep "$KILL_AFTER"
read -r VICTIM < <(docker compose --profile bench ps -q "$TARGET")
# Taken before the signal, so the measured time includes the kill itself.
AT=$(date +%s%3N)
docker kill -s KILL "$VICTIM" >/dev/null
echo "killed $TARGET at $AT" | tee "$OUT/kill.txt"
wait $LOAD
bench recovery --run "$RUN" --at "$AT" | tee "$OUT/recovery.json"
bench report --run "$RUN" --count "$COUNT" > "$OUT/report.json"
grep -E 'statuses|COMPLETED|stillOpen|tasksSucceeded|expectedTasks' "$OUT/report.json"
docker compose --profile bench up -d "$TARGET" >/dev/null 2>&1
