#!/usr/bin/env bash
# step-10-deploy-olap.sh
# Deploys: ClickHouse (real-time OLAP), Superset (dashboards), Trino (ad-hoc SQL)
# Also deploys the data generator (writes to Postgres → triggers Debezium CDC).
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
    log_info "Waiting for deployment/${name}..."
    # Two-phase wait: poll until pod exists, then use kubectl wait
    local deadline=$((SECONDS + timeout))
    until kubectl get pods -l "app=${name}" -n "${NAMESPACE}" \
        --no-headers 2>/dev/null | grep -q .; do
        [[ $SECONDS -lt $deadline ]] || { log_err "Timeout waiting for ${name} pod"; exit 1; }
        sleep 5
    done
    kubectl wait deployment/"${name}" \
        -n "${NAMESPACE}" \
        --for=condition=Available \
        --timeout="${timeout}s" || { log_err "${name} did not become Available"; exit 1; }
    log_ok "${name} ready"
}

# ── 1. ClickHouse ──────────────────────────────────────────────
if kubectl get deployment clickhouse -n "${NAMESPACE}" &>/dev/null; then
    log_warn "ClickHouse already deployed"
else
    log_info "Deploying ClickHouse..."
    kubectl apply -f "${ROOT_DIR}/k8s/05-clickhouse/clickhouse.yaml"
fi
wait_for_deployment clickhouse 240

# Verify ClickHouse is responding.
# NOTE: clickhouse/clickhouse-server:24.3 does NOT include curl.
# Use clickhouse-client (always present in the image) instead.
# "SELECT 1" returns "1\n" on success and exits 0 — reliable health check.
log_info "Verifying ClickHouse HTTP API..."
CH_POD=$(kubectl get pod -l app=clickhouse -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
for i in $(seq 1 12); do
    if kubectl exec "${CH_POD}" -n "${NAMESPACE}" -- \
        clickhouse-client --query "SELECT 1" &>/dev/null; then
        log_ok "ClickHouse responding (clickhouse-client SELECT 1 OK)"
        break
    fi
    [[ $i -lt 12 ]] || { log_err "ClickHouse not responding after 60s"; exit 1; }
    sleep 5
done

# Verify Kafka engine tables were created by init SQL
log_info "Checking ClickHouse tables..."
TABLE_COUNT=$(kubectl exec "${CH_POD}" -n "${NAMESPACE}" -- \
    clickhouse-client --query "SELECT count() FROM system.tables WHERE database='retail'" 2>/dev/null || echo "0")
if [[ "${TABLE_COUNT}" -ge 4 ]]; then
    log_ok "ClickHouse tables created: ${TABLE_COUNT} tables in retail DB"
else
    log_warn "ClickHouse tables: ${TABLE_COUNT} (expected ≥4 — init SQL may still be running)"
fi

# ── 2. Iceberg REST Catalog (idempotent re-apply) ──────────────
# Re-apply here as a safety net: Flink job calls /v1/config at startup.
# If catalog was not up when step-09 ran, this ensures it's current.
log_info "Ensuring Iceberg REST catalog is current..."
kubectl apply -f "${ROOT_DIR}/k8s/04-flink/iceberg-rest-catalog.yaml"
kubectl wait deployment/iceberg-rest-catalog \
    -n "${NAMESPACE}" \
    --for=condition=Available \
    --timeout=120s || { log_err "Iceberg REST catalog not available"; exit 1; }
log_ok "Iceberg REST catalog ready"

# ── 3. Trino ──────────────────────────────────────────────────
if kubectl get deployment trino -n "${NAMESPACE}" &>/dev/null; then
    log_warn "Trino already deployed"
else
    log_info "Deploying Trino..."
    kubectl apply -f "${ROOT_DIR}/k8s/06-superset/trino.yaml"
fi
wait_for_deployment trino 240

# ── 4. Superset ───────────────────────────────────────────────
if kubectl get deployment superset -n "${NAMESPACE}" &>/dev/null; then
    log_warn "Superset already deployed"
else
    log_info "Deploying Superset (includes pip install of DB drivers — may take 2min)..."
    kubectl apply -f "${ROOT_DIR}/k8s/06-superset/superset.yaml"
fi
# Superset init downloads drivers so allow longer timeout
wait_for_deployment superset 360

# ── 5. Data Generator ─────────────────────────────────────────
if kubectl get deployment retail-generator -n "${NAMESPACE}" &>/dev/null; then
    log_warn "Data generator already deployed"
else
    log_info "Deploying data generator (writes orders to Postgres → CDC)..."
    kubectl apply -f "${ROOT_DIR}/k8s/05-clickhouse/generator-deployment.yaml"
fi
wait_for_deployment retail-generator 120

log_ok "OLAP stack deployed."
echo ""
log_info "Access points:"
echo "  ClickHouse HTTP  → http://localhost:8123  (query: ?query=SELECT+1)"
echo "  Superset         → http://localhost:8088  (admin / admin123)"
echo "  Trino            → http://localhost:8083  (trino CLI or JDBC)"