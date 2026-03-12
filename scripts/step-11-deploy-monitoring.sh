#!/usr/bin/env bash
# step-11-deploy-monitoring.sh
# Deploys Prometheus + Grafana with pre-configured datasources.
# Same pattern as fraud-detection step-10.
set -euo pipefail

NAMESPACE="retail-analytics"
R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

wait_for_deployment() {
    local name="$1" timeout="${2:-180}"
    local deadline=$((SECONDS + timeout))
    until kubectl get pods -l "app=${name}" -n "${NAMESPACE}" --no-headers 2>/dev/null | grep -q .; do
        [[ $SECONDS -lt $deadline ]] || { log_err "Timeout: ${name} pod never created"; exit 1; }
        sleep 5
    done
    kubectl wait deployment/"${name}" -n "${NAMESPACE}" \
        --for=condition=Available --timeout="${timeout}s" || {
        log_err "${name} did not become Available"; exit 1; }
    log_ok "${name} ready"
}

# ── Apply manifests ────────────────────────────────────────────
log_info "Applying monitoring manifests..."
kubectl apply -f "${ROOT_DIR}/k8s/07-monitoring/monitoring.yaml"

# ── Wait for Prometheus ────────────────────────────────────────
wait_for_deployment prometheus 180

# Verify Prometheus scrape targets API
PROM_POD=$(kubectl get pod -l app=prometheus -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
for i in $(seq 1 12); do
    TARGETS=$(kubectl exec "${PROM_POD}" -n "${NAMESPACE}" -- \
        wget -qO- http://localhost:9090/api/v1/targets 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); print(len(d.get('data',{}).get('activeTargets',[])))" \
        2>/dev/null || echo "0")
    if [[ "${TARGETS}" -gt 0 ]]; then
        log_ok "Prometheus has ${TARGETS} active scrape targets"
        break
    fi
    [[ $i -lt 12 ]] || log_warn "Prometheus targets not yet populated (scrape cycle pending)"
    sleep 5
done

# ── Wait for Grafana ──────────────────────────────────────────
wait_for_deployment grafana 180

log_ok "Monitoring stack deployed."
echo ""
log_info "Access points:"
echo "  Prometheus → http://localhost:9090"
echo "  Grafana    → http://localhost:3000  (admin / admin)"
echo ""
log_info "Pre-configured Grafana datasources:"
echo "  - Prometheus (default)"
echo "  - ClickHouse (retail DB, real-time panels)"
