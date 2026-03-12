#!/usr/bin/env bash
# cleanup.sh — Retail Analytics Pipeline — Teardown
#
# Usage:
#   ./cleanup.sh --mode light   # delete namespace + operators + Helm releases (keeps kind cluster)
#   ./cleanup.sh --mode full    # delete kind cluster entirely + Docker images

set -euo pipefail

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[WARN]${NC}  $*"; }
log_step() { echo -e "\n${B}── $* ${NC}"; }

NAMESPACE="retail-analytics"
CLUSTER_NAME="fraud-detection"
MODE="${1:-}"

if [[ -z "$MODE" ]]; then
  echo "Usage: $0 --mode light|full"
  echo ""
  echo "  light — delete Kubernetes namespace, Helm releases, and operators"
  echo "          (keeps kind cluster running for fast re-deploy)"
  echo ""
  echo "  full  — delete the entire kind cluster + loaded Docker images"
  echo "          (clean slate — re-run ./startup.sh to redeploy)"
  exit 1
fi

case "$MODE" in
  --mode) MODE="$2" ;;
esac

# ─────────────────────────────────────────────────────────────────────────────
#  Shared teardown steps (run for both light and full)
# ─────────────────────────────────────────────────────────────────────────────
common_cleanup() {

  # ── 1. FlinkDeployment CRD (delete before namespace for graceful shutdown) ──
  log_step "Deleting FlinkDeployment CRD"
  if kubectl get flinkdeployment retail-analytics-job -n "${NAMESPACE}" &>/dev/null; then
    kubectl delete flinkdeployment retail-analytics-job -n "${NAMESPACE}" \
      --ignore-not-found=true --timeout=60s || true
    log_ok "FlinkDeployment deleted."
  else
    log_info "FlinkDeployment not found — skipping."
  fi

  # ── 2. Retail-analytics namespace (deletes all workloads) ──
  log_step "Deleting namespace '${NAMESPACE}'"
  kubectl delete namespace "${NAMESPACE}" --ignore-not-found=true --timeout=120s || true
  log_ok "Namespace '${NAMESPACE}' deleted (or not found)."

  # ── 3. MinIO operator namespace ──
  log_step "Deleting MinIO operator namespace"
  kubectl delete namespace minio-operator --ignore-not-found=true --timeout=60s || true
  log_ok "MinIO operator namespace deleted (or not found)."

  # ── 4. Helm releases ──
  log_step "Removing Helm releases"

  if helm list -n "${NAMESPACE}" 2>/dev/null | grep -q "flink-kubernetes-operator"; then
    helm uninstall flink-kubernetes-operator -n "${NAMESPACE}" --ignore-not-found 2>/dev/null || true
    log_ok "Helm: flink-kubernetes-operator removed."
  else
    log_info "Helm: flink-kubernetes-operator not found — skipping."
  fi

  if helm list -n minio-operator 2>/dev/null | grep -q "minio-operator"; then
    helm uninstall minio-operator -n minio-operator --ignore-not-found 2>/dev/null || true
    log_ok "Helm: minio-operator removed."
  else
    log_info "Helm: minio-operator not found — skipping."
  fi

  # ── 5. Cluster-scoped RBAC ──
  log_step "Removing cluster-scoped RBAC"
  kubectl delete clusterrole \
    retail-flink-role \
    retail-prometheus-role \
    strimzi-kafka-broker \
    strimzi-cluster-operator-watched \
    strimzi-cluster-operator-global \
    strimzi-cluster-operator-namespaced \
    strimzi-entity-operator \
    strimzi-cluster-operator-leader-election \
    strimzi-kafka-client \
    --ignore-not-found=true 2>/dev/null || true

  kubectl delete clusterrolebinding \
    retail-flink-role-binding \
    retail-prometheus-role-binding \
    strimzi-cluster-operator \
    strimzi-cluster-operator-kafka-broker-delegation \
    strimzi-cluster-operator-kafka-client-delegation \
    --ignore-not-found=true 2>/dev/null || true
  log_ok "Cluster-scoped RBAC removed."

  # ── 6. Strimzi CRDs ──
  log_step "Removing Strimzi CRDs"
  kubectl get crd -o name 2>/dev/null | grep "strimzi.io" | xargs -r kubectl delete --ignore-not-found=true || true
  log_ok "Strimzi CRDs removed (or not found)."

  # ── 7. Flink operator CRDs ──
  log_step "Removing Flink operator CRDs"
  kubectl get crd -o name 2>/dev/null | grep "flink.apache.org" | xargs -r kubectl delete --ignore-not-found=true || true
  log_ok "Flink operator CRDs removed (or not found)."

  # ── 8. MinIO operator CRDs ──
  log_step "Removing MinIO operator CRDs"
  kubectl get crd -o name 2>/dev/null | grep "min.io" | xargs -r kubectl delete --ignore-not-found=true || true
  log_ok "MinIO operator CRDs removed (or not found)."

  # ── 9. Mode file ──
  log_step "Removing pipeline state files"
  rm -f /tmp/retail-backfill-mode
  log_ok "/tmp/retail-backfill-mode removed."
}

# ─────────────────────────────────────────────────────────────────────────────
#  Mode: light
# ─────────────────────────────────────────────────────────────────────────────
do_light() {
  echo ""
  echo -e "${Y}╔══════════════════════════════════════════════════════════╗${NC}"
  echo -e "${Y}║  Retail Analytics Pipeline — Light Cleanup               ║${NC}"
  echo -e "${Y}║  Removing all workloads, keeping kind cluster alive      ║${NC}"
  echo -e "${Y}╚══════════════════════════════════════════════════════════╝${NC}"
  echo ""

  common_cleanup

  echo ""
  log_ok "Light cleanup complete."
  log_info "Kind cluster '${CLUSTER_NAME}' is still running."
  log_info "Re-deploy with:  ./startup.sh --from 3"
  echo ""
}

# ─────────────────────────────────────────────────────────────────────────────
#  Mode: full
# ─────────────────────────────────────────────────────────────────────────────
do_full() {
  echo ""
  echo -e "${R}╔══════════════════════════════════════════════════════════╗${NC}"
  echo -e "${R}║  Retail Analytics Pipeline — Full Cleanup                ║${NC}"
  echo -e "${R}║  Deleting kind cluster + Docker images                   ║${NC}"
  echo -e "${R}╚══════════════════════════════════════════════════════════╝${NC}"
  echo ""

  # Common teardown first (best-effort — cluster may already be gone)
  common_cleanup 2>/dev/null || true

  # ── 10. Delete kind cluster ──
  log_step "Deleting kind cluster '${CLUSTER_NAME}'"
  kind delete cluster --name "${CLUSTER_NAME}" 2>/dev/null || true
  log_ok "Kind cluster '${CLUSTER_NAME}' deleted (or not found)."

  # ── 11. Remove Docker images from local daemon ──
  log_step "Removing retail-analytics Docker images"
  for img in \
    "retail-analytics/flink-jobs:latest" \
    "retail-analytics/generator:latest" \
    "retail-analytics/spark-backfill:latest"; do
    if docker image inspect "${img}" &>/dev/null; then
      docker rmi "${img}" --force 2>/dev/null || true
      log_ok "Removed: ${img}"
    else
      log_info "Not found: ${img} — skipping."
    fi
  done

  # ── 12. Prune Docker build cache ──
  log_step "Pruning Docker build cache"
  docker builder prune -f --filter "until=24h" 2>/dev/null || true
  log_ok "Build cache pruned."

  echo ""
  log_ok "Full cleanup complete. System returned to clean state."
  log_info "Re-deploy from scratch:  ./startup.sh"
  echo ""
}

# ─────────────────────────────────────────────────────────────────────────────
#  Dispatch
# ─────────────────────────────────────────────────────────────────────────────
case "$MODE" in
  light) do_light ;;
  full)  do_full  ;;
  *)
    echo "Unknown mode: '${MODE}'. Use --mode light or --mode full"
    exit 1
    ;;
esac