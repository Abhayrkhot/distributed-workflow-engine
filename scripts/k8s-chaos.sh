#!/usr/bin/env bash
# Order sagas in Kubernetes while pods are force-deleted and the engine is rolled. Checks every saga afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG=${KUBECONFIG_FILE:-$PWD/run/kubeconfig}
RUN=${RUN:-k8s-$(date +%H%M%S)} RATE=${RATE:-100} COUNT=${COUNT:-6000}
OUT=results/raw/$RUN; mkdir -p "$OUT"
k() { kubectl -n workflow "$@"; }
bench() { # bench <pod name> <args...>
  local name=$1; shift
  local args; args=$(printf '"%s",' "$@")
  k run "$name" --rm -i --quiet --restart=Never --image=workflow-bench:local --overrides="$(cat <<J
{"spec":{"automountServiceAccountToken":false,"containers":[{"name":"bench","image":"workflow-bench:local","args":[${args%,}],
"envFrom":[{"configMapRef":{"name":"$(k get deploy engine -o jsonpath='{.spec.template.spec.containers[0].envFrom[0].configMapRef.name}')"}}],
"env":[{"name":"DB_PASSWORD","valueFrom":{"secretKeyRef":{"name":"workflow-secrets","key":"DB_PASSWORD"}}},{"name":"WORKFLOW_API_KEY","valueFrom":{"secretKeyRef":{"name":"workflow-secrets","key":"WORKFLOW_API_KEY"}}}]}]}}
J
)"
}
start=$SECONDS
note() { echo "t+$((SECONDS - start))s $*" | tee -a "$OUT/faults.txt"; }
crash() { k delete pod "$(k get pod -l app="$1" -o jsonpath='{.items[0].metadata.name}')" --grace-period=0 --force >/dev/null 2>&1; note "force-deleted a $1 pod"; }
bench "load-$RUN" orders --engine http://engine:8080 --run "$RUN" --rate "$RATE" --count "$COUNT" > "$OUT/load.json" &
LOAD=$!
sleep 10; crash payment
sleep 5; crash engine
sleep 8; crash kafka
sleep 8; crash mysql
sleep 12; k rollout restart deployment/engine >/dev/null; note "rolling restart of the engine"
sleep 8; crash inventory
wait $LOAD
bench "verify-$RUN" verify-orders --run "$RUN" --count "$COUNT" | tee "$OUT/verify.json"
k get pods -o wide > "$OUT/pods.txt"
