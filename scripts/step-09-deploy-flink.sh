#!/usr/bin/env bash
# step-09-deploy-flink.sh
# Deploys Flink retail analytics job via FlinkDeployment CRD.
# Same patterns as fraud-detection step-08:
#   - Pre-create MinIO buckets before Flink starts
#   - Deploy Iceberg REST catalog first
#   - Two-phase pod wait (appear → ready)
#   - Wait for STABLE lifecycle state
#   - Verify RUNNING via REST API
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="retail-analytics"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

flink_job_ready() {
    local state
    state=$(kubectl get flinkdeployment retail-analytics-job -n "${NAMESPACE}" \
        -o jsonpath='{.status.lifecycleState}' 2>/dev/null)
    [[ "$state" == "STABLE" ]] || return 1

    local jm_phase jm_restarts
    jm_phase=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].status.phase}' 2>/dev/null)
    jm_restarts=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null)
    [[ "$jm_phase" == "Running" ]] || return 1
    [[ "${jm_restarts:-99}" -lt 3 ]] || return 1

    local tm_ready
    tm_ready=$(kubectl get pod -l component=taskmanager -n "${NAMESPACE}" \
        --no-headers 2>/dev/null | grep -c "Running" || echo "0")
    [[ "${tm_ready:-0}" -ge 1 ]]
}

if flink_job_ready; then
    log_ok "Flink job 'retail-analytics-job' already STABLE — skipping."
    exit 0
fi

# ── Pre-create MinIO buckets ────────────────────────────────────
# Must exist before Flink starts — missing bucket causes IcebergFilesCommitter
# to throw NoSuchBucket → TM FAILED → infinite restart loop.
MINIO_POD=$(kubectl get pod -l v1.min.io/tenant=retail-minio -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
[[ -z "$MINIO_POD" ]] && { log_err "MinIO pod not found. Run step 5 first."; exit 1; }

log_info "Ensuring MinIO buckets exist..."
kubectl exec "${MINIO_POD}" -n "${NAMESPACE}" -- \
    mc alias set myminio http://localhost:9000 admin password123 --quiet 2>/dev/null || true
for bucket in retail-warehouse retail-checkpoints retail-landing; do
    kubectl exec "${MINIO_POD}" -n "${NAMESPACE}" -- \
        mc mb --ignore-existing "myminio/${bucket}" 2>/dev/null \
        && log_ok "  Bucket '${bucket}' ready." \
        || log_err "  Failed to create '${bucket}'."
done

# ── Deploy Iceberg REST catalog ─────────────────────────────────
log_info "Deploying Iceberg REST catalog..."
kubectl apply -f "${ROOT_DIR}/k8s/04-flink/iceberg-rest-catalog.yaml"

for i in $(seq 1 12); do
    kubectl get pod -l app=iceberg-rest-catalog -n "${NAMESPACE}" \
        -o name 2>/dev/null | grep -q . && break
    sleep 5
done
kubectl wait --for=condition=ready pod -l app=iceberg-rest-catalog \
    -n "${NAMESPACE}" --timeout=120s
log_ok "Iceberg REST catalog ready."

# ── Apply Hadoop ConfigMap ──────────────────────────────────────
kubectl apply -f "${ROOT_DIR}/k8s/04-flink/hadoop-configmap.yaml"

# ── Deploy FlinkDeployment ──────────────────────────────────────
log_info "Applying FlinkDeployment CRD..."

# If a FlinkDeployment already exists but is NOT STABLE (e.g., stuck UPGRADING
# because a previous crashed job had upgradeMode:savepoint and no savepoint
# was ever taken), delete it first so the operator starts completely fresh.
# A clean delete+create is always safe here — upgradeMode:stateless means no
# savepoint is needed and state is rebuilt from Kafka offsets on restart.
EXISTING_STATE=$(kubectl get flinkdeployment retail-analytics-job \
    -n "${NAMESPACE}" -o jsonpath='{.status.lifecycleState}' 2>/dev/null || echo "")
if [[ -n "$EXISTING_STATE" && "$EXISTING_STATE" != "STABLE" ]]; then
    log_info "  FlinkDeployment exists in state '${EXISTING_STATE}' (not STABLE) — deleting for clean restart..."
    kubectl delete flinkdeployment retail-analytics-job -n "${NAMESPACE}" --timeout=60s 2>/dev/null || true
    kubectl delete pod -l component=jobmanager -n "${NAMESPACE}" --ignore-not-found 2>/dev/null || true
    kubectl delete pod -l component=taskmanager -n "${NAMESPACE}" --ignore-not-found 2>/dev/null || true
    sleep 5
fi

kubectl apply -f "${ROOT_DIR}/k8s/04-flink/flink-deployment.yaml"

# ── Two-phase wait: JobManager ─────────────────────────────────
log_info "Waiting for JobManager pod to appear (phase 1/2)..."
for i in $(seq 1 48); do
    kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        -o name 2>/dev/null | grep -q . && break
    log_info "  JM not yet created (${i}/48) — waiting 5s..."
    sleep 5
done

log_info "Waiting for JobManager pod Ready (phase 2/2)..."
kubectl wait --for=condition=ready pod -l component=jobmanager \
    -n "${NAMESPACE}" --timeout=300s
log_ok "JobManager Ready."

# ── Two-phase wait: TaskManager ────────────────────────────────
# TMs are created dynamically by the JM's ResourceManager AFTER the Python
# job calls stmt_set.execute() and slot requests are dispatched. This can
# take 60–120s after the JM becomes Ready, especially on first run when
# Iceberg catalog setup runs synchronously before execute().
log_info "Waiting for TaskManager pod to appear (phase 1/2)..."
TM_FOUND=false
for i in $(seq 1 60); do
    if kubectl get pod -l component=taskmanager -n "${NAMESPACE}" \
            -o name 2>/dev/null | grep -q .; then
        TM_FOUND=true
        break
    fi
    log_info "  TM not yet created (${i}/60) — waiting 5s..."
    sleep 5
done

if [[ "$TM_FOUND" != "true" ]]; then
    log_err "TaskManager pod did not appear after 5 minutes."
    log_info "FlinkDeployment status:"
    kubectl get flinkdeployment retail-analytics-job -n "${NAMESPACE}" \
        -o jsonpath='{.status}' 2>/dev/null | python3 -m json.tool 2>/dev/null || true
    log_info "JobManager logs (last 40 lines):"
    JM_POD=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    kubectl logs "${JM_POD}" -n "${NAMESPACE}" --tail=40 2>/dev/null || true
    exit 1
fi

log_info "Waiting for TaskManager pod Ready (phase 2/2)..."
kubectl wait --for=condition=ready pod -l component=taskmanager \
    -n "${NAMESPACE}" --timeout=300s
log_ok "TaskManager Ready."

# ── Wait for STABLE state ───────────────────────────────────────
log_info "Waiting for FlinkDeployment to reach STABLE..."
last_state=""
for i in $(seq 1 60); do
    state=$(kubectl get flinkdeployment retail-analytics-job -n "${NAMESPACE}" \
        -o jsonpath='{.status.lifecycleState}' 2>/dev/null)
    [[ "$state" == "STABLE" ]] && { log_ok "FlinkDeployment: STABLE"; break; }
    [[ "$state" != "$last_state" ]] && { log_info "  State: ${state:-pending}"; last_state="$state"; }
    [[ "$state" == "FAILED" || "$state" == "ROLLED_BACK" ]] \
        && { log_err "FlinkDeployment terminal state: ${state}"; exit 1; }
    sleep 5
done

# ── Verify RUNNING via REST API ─────────────────────────────────
JM_POD=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
for j in $(seq 1 12); do
    RUNNING=$(kubectl exec "${JM_POD}" -n "${NAMESPACE}" -- \
        curl -sf http://localhost:8081/jobs 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); \
          print(sum(1 for x in d.get('jobs',[]) if x.get('status')=='RUNNING'))" \
        2>/dev/null || echo "0")
    [[ "${RUNNING:-0}" -ge 1 ]] && { log_ok "Job RUNNING (${RUNNING} job(s))."; break; }
    sleep 5
done

log_ok "Flink deployment complete."
log_info "  Flink Web UI → http://localhost:8082"
log_info "  Job: retail_job.py — 6 sinks (bronze + silver + gold + 3× Kafka agg)"