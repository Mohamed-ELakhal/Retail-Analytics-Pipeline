#!/usr/bin/env bash
# step-03-create-cluster.sh — same pattern as fraud-detection-pipeline
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CLUSTER_NAME="fraud-detection"   # reuses same cluster — add retail-analytics namespace on top
CONFIG="${ROOT_DIR}/k8s/00-cluster/kind-config.yaml"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

if kind get clusters 2>/dev/null | grep -q "^${CLUSTER_NAME}$"; then
    log_warn "Kind cluster '${CLUSTER_NAME}' already exists — skipping."
    kubectl config use-context "kind-${CLUSTER_NAME}"
else
    [[ -f "$CONFIG" ]] || { log_err "Config not found: ${CONFIG}"; exit 1; }
    log_info "Creating kind cluster '${CLUSTER_NAME}'..."
    kind create cluster --name "${CLUSTER_NAME}" --config "${CONFIG}" --wait 120s
    kubectl config use-context "kind-${CLUSTER_NAME}"
    log_ok "Cluster created."
fi

log_info "Applying namespace and RBAC..."
kubectl apply -f "${ROOT_DIR}/k8s/00-cluster/namespace.yaml"

NODE_COUNT=$(kubectl get nodes --no-headers 2>/dev/null | wc -l | tr -d ' ')
[[ "${NODE_COUNT}" -ge 2 ]] && log_ok "Cluster ready — ${NODE_COUNT} nodes." \
|| { log_err "Expected ≥ 2 nodes, got ${NODE_COUNT}."; exit 1; }
