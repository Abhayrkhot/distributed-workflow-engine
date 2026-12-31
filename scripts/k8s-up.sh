#!/usr/bin/env bash
# Runs the whole platform in a one-node kind cluster called "workflow".
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG=${KUBECONFIG_FILE:-$PWD/run/kubeconfig}; mkdir -p run
kind get clusters 2>/dev/null | grep -qx workflow || kind create cluster --name workflow --kubeconfig "$KUBECONFIG" --wait 90s
kind load docker-image --name workflow workflow-engine:local workflow-demo:local workflow-bench:local mysql:8.4.13 apache/kafka:4.2.2
kubectl create namespace workflow --dry-run=client -o yaml | kubectl apply -f -
# Random secrets, created once and never written to disk.
kubectl -n workflow get secret workflow-secrets >/dev/null 2>&1 || kubectl -n workflow create secret generic workflow-secrets \
  --from-literal=DB_PASSWORD="$(openssl rand -hex 16)" --from-literal=MYSQL_ROOT_PASSWORD="$(openssl rand -hex 16)" --from-literal=WORKFLOW_API_KEY="$(openssl rand -hex 16)"
kubectl apply -k deploy/k8s
kubectl -n workflow rollout status statefulset/mysql statefulset/kafka --timeout=240s
kubectl -n workflow rollout status deployment/engine deployment/inventory deployment/payment deployment/shipping --timeout=240s
