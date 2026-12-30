#!/usr/bin/env bash
# Many open workflows at a fixed start rate.  RATE x TASKS = tasks/s;  open workflows = RATE x (TASKS - 1) x WAIT_MS / 1000.
set -euo pipefail
cd "$(dirname "$0")/.."
RUN=${RUN:-load-$(date +%H%M%S)} RATE=${RATE:-1000} COUNT=${COUNT:-30000} TASKS=${TASKS:-5} WAIT_MS=${WAIT_MS:-0}
OUT=results/raw/$RUN; mkdir -p "$OUT"
bench() { docker compose run --rm -T bench "$@"; }
docker compose up -d --wait mysql kafka engine >/dev/null 2>&1
docker compose --profile bench up -d bench-worker >/dev/null 2>&1
uptime > "$OUT/host-load.txt"
bench load --engine http://engine:8080 --run "$RUN" --rate "$RATE" --count "$COUNT" --tasks "$TASKS" --wait-ms "$WAIT_MS" | tee "$OUT/load.json"
uptime >> "$OUT/host-load.txt"
bench report --run "$RUN" --count "$COUNT" --tasks "$TASKS" --wait-ms "$WAIT_MS" --window "${WINDOW:-60}" | tee "$OUT/report.json"
