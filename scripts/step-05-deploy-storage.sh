#!/usr/bin/env bash
# step-05-deploy-storage.sh
# Deploys MinIO tenant + PostgreSQL with retail schema.
# MinIO: same pattern as fraud-detection (curl pod for health, no exec)
# Postgres: wait for readiness, then load init.sql via psql
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="retail-analytics"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

# ── MinIO ─────────────────────────────────────────────────────
minio_ready() {
    local phase
    phase=$(kubectl get pod -l v1.min.io/tenant=retail-minio -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].status.phase}' 2>/dev/null)
    [[ "$phase" == "Running" ]] || return 1
    kubectl run minio-probe-$$ --image=curlimages/curl:8.6.0 --restart=Never \
        --rm --attach -n "${NAMESPACE}" --command -- \
        curl -sf --max-time 5 "http://minio-nodeport.${NAMESPACE}:9000/minio/health/live" \
        &>/dev/null 2>&1
}

if minio_ready; then
    log_warn "MinIO already healthy — skipping."
else
    log_info "Applying MinIO tenant..."
    kubectl apply -f "${ROOT_DIR}/k8s/02-minio/minio-tenant.yaml"

    log_info "Waiting for MinIO pod to appear..."
    MAX=60; elapsed=0
    until kubectl get pod -l v1.min.io/tenant=retail-minio -n "${NAMESPACE}" \
          --no-headers 2>/dev/null | grep -q .; do
        [[ $elapsed -ge $MAX ]] && { log_err "MinIO pod not created in ${MAX}s"; exit 1; }
        sleep 3; elapsed=$((elapsed+3))
    done

    kubectl wait --for=condition=ready pod -l v1.min.io/tenant=retail-minio \
        -n "${NAMESPACE}" --timeout=180s

    # Verify health via curl pod (minio image has no curl/wget)
    for i in $(seq 1 18); do
        kubectl run minio-hc-${i} --image=curlimages/curl:8.6.0 --restart=Never \
            --rm --attach -n "${NAMESPACE}" --command -- \
            curl -sf --max-time 5 "http://minio-nodeport.${NAMESPACE}:9000/minio/health/live" \
            &>/dev/null 2>&1 && { log_ok "MinIO S3 API healthy."; break; }
        sleep 5
    done

    # Create buckets via mc inside MinIO pod
    MINIO_POD=$(kubectl get pod -l v1.min.io/tenant=retail-minio -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    kubectl exec "${MINIO_POD}" -n "${NAMESPACE}" -- \
        mc alias set myminio http://localhost:9000 admin password123 --quiet 2>/dev/null || true
    for bucket in retail-warehouse retail-checkpoints retail-landing; do
        kubectl exec "${MINIO_POD}" -n "${NAMESPACE}" -- \
            mc mb --ignore-existing "myminio/${bucket}" 2>/dev/null \
            && log_ok "Bucket '${bucket}' ready." \
            || log_warn "Bucket '${bucket}' may already exist."
    done
fi

# ── PostgreSQL ────────────────────────────────────────────────
postgres_ready() {
    local avail
    avail=$(kubectl get deployment postgres -n "${NAMESPACE}" \
        -o jsonpath='{.status.availableReplicas}' 2>/dev/null)
    [[ "${avail:-0}" -ge 1 ]]
}

if postgres_ready; then
    log_warn "Postgres already running — skipping."
else
    log_info "Applying Postgres deployment..."
    # Init SQL (schema + seed data + wal_level + publication) is embedded as
    # a ConfigMap inside k8s/01-postgres/postgres.yaml — no external SQL file needed.
    kubectl apply -f "${ROOT_DIR}/k8s/01-postgres/postgres.yaml"

    log_info "Waiting for Postgres to be ready..."
    kubectl wait --for=condition=available deployment/postgres \
        -n "${NAMESPACE}" --timeout=120s

    log_ok "Postgres ready."
    POSTGRES_POD=$(kubectl get pod -l app=postgres -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    log_info "  Tables created. Checking row counts..."
    kubectl exec "${POSTGRES_POD}" -n "${NAMESPACE}" -- \
        psql -U retail -d retail_db -c "\
          SELECT 'stores' AS t, COUNT(*) FROM stores UNION ALL \
          SELECT 'products', COUNT(*) FROM products UNION ALL \
          SELECT 'customers', COUNT(*) FROM customers UNION ALL \
          SELECT 'orders', COUNT(*) FROM orders UNION ALL \
          SELECT 'order_items', COUNT(*) FROM order_items;" 2>/dev/null || true
fi

log_ok "Storage ready."
log_info "  MinIO Console → http://localhost:9001  (admin / password123)"
log_info "  Postgres      → localhost:5432  (retail / retail123)"