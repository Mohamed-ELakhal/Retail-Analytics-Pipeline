#!/usr/bin/env bash
# step-12-deploy-spark.sh
# Deploy the Spark backfill CronJob and trigger an initial run.
#
# What this step does:
#   1. Verifies the spark-backfill image is loaded in kind (built in step-08)
#   2. Applies the CronJob manifest  (scheduled: 02:00 UTC nightly)
#   3. Triggers an immediate first run via kubectl create job --from=cronjob
#   4. Waits up to 10 minutes for the initial run to complete
#   5. Reports final Iceberg row counts from the completed job logs
#
# Re-running is always safe — MERGE INTO is idempotent on:
#   silver.sales_enriched        key: event_id = "{order_id}_{item_id}"
#   gold.daily_store_metrics     key: (dt, store_id, category)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="retail-analytics"
CLUSTER_NAME="fraud-detection"
IMAGE="retail-analytics/spark-backfill:latest"
CRONJOB_NAME="spark-backfill-nightly"
FIRST_RUN_JOB="spark-backfill-initial"

# Log file — written incrementally so we never miss output regardless of --tail
LOG_FILE="/tmp/spark-backfill-initial.log"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'
C='\033[0;36m'; W='\033[1;37m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[WARN]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*" >&2; }
log_step() { echo -e "\n${C}── $* ${NC}"; }

# ── dump_full_error ───────────────────────────────────────────────────────────
# Called on any failure. Prints:
#   1. The last 60 lines of the accumulated log (covers most errors)
#   2. Every line that looks like an error/exception (deduplicated)
#   3. A kubectl describe of the pod for OOMKilled / eviction signals
dump_full_error() {
    local pod="${1:-}"
    echo ""
    echo -e "${R}╔══════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${R}║  FULL ERROR DUMP                                             ║${NC}"
    echo -e "${R}╚══════════════════════════════════════════════════════════════╝${NC}"

    # 1. Full accumulated log
    if [[ -s "$LOG_FILE" ]]; then
        echo -e "\n${Y}── Accumulated pod log (${LOG_FILE}) ──────────────────────────${NC}"
        cat "$LOG_FILE"
    else
        echo -e "\n${Y}── No accumulated log yet — fetching all logs directly ────────${NC}"
        if [[ -n "$pod" ]]; then
            kubectl logs "$pod" -n "${NAMESPACE}" --previous 2>/dev/null || true
            kubectl logs "$pod" -n "${NAMESPACE}" 2>/dev/null || true
        fi
    fi

    # 2. Distilled error lines (exceptions, errors, tracebacks)
    if [[ -s "$LOG_FILE" ]]; then
        echo -e "\n${Y}── Distilled errors (Exception / Error / WARN / Traceback) ────${NC}"
        grep -iE \
            "exception|error|traceback|caused by|exit code|killed|oomkilled|evict|fail" \
            "$LOG_FILE" \
            | grep -v "^$" \
            | uniq \
            || echo "(no error-pattern lines found)"
    fi

    # 3. Pod describe — catches OOMKilled, ImagePullBackOff, node pressure
    if [[ -n "$pod" ]]; then
        echo -e "\n${Y}── kubectl describe pod ${pod} ─────────────────────────────────${NC}"
        kubectl describe pod "$pod" -n "${NAMESPACE}" 2>/dev/null || true
    fi

    # 4. Job describe — shows backoff / conditions
    echo -e "\n${Y}── kubectl describe job ${FIRST_RUN_JOB} ──────────────────────────${NC}"
    kubectl describe job "${FIRST_RUN_JOB}" -n "${NAMESPACE}" 2>/dev/null || true

    echo ""
    log_err "Full log saved to: ${LOG_FILE}"
    log_err "Re-run after fixing:"
    echo "    kubectl delete job ${FIRST_RUN_JOB} -n ${NAMESPACE} --ignore-not-found"
    echo "    kubectl create job ${FIRST_RUN_JOB} --from=cronjob/${CRONJOB_NAME} -n ${NAMESPACE}"
}

# ── 1. Verify kind cluster exists ────────────────────────────────────────────
log_step "Verifying kind cluster is reachable"

if ! kind get clusters 2>/dev/null | grep -q "^${CLUSTER_NAME}$"; then
    log_err "kind cluster '${CLUSTER_NAME}' not found."
    log_err "Ensure steps 01-03 have completed successfully."
    exit 1
fi

if ! kubectl get namespace "${NAMESPACE}" &>/dev/null; then
    log_err "Namespace '${NAMESPACE}' not found — has step-03 run?"
    exit 1
fi

log_ok "Cluster '${CLUSTER_NAME}' reachable, namespace '${NAMESPACE}' exists"

# ── 2. Apply CronJob manifest ─────────────────────────────────────────────────
log_step "Applying Spark backfill CronJob"

MANIFEST="${ROOT_DIR}/k8s/08-spark/spark-backfill-cronjob.yaml"
if [[ ! -f "$MANIFEST" ]]; then
    log_err "Manifest not found: ${MANIFEST}"
    exit 1
fi

kubectl delete job spark-backfill -n "${NAMESPACE}" --ignore-not-found 2>/dev/null || true

MANIFEST_KIND=$(grep "^kind:" "${MANIFEST}" | awk "{print \$2}" | tr -d "[:space:]")
if [[ "$MANIFEST_KIND" != "CronJob" ]]; then
    log_err "Manifest kind is '${MANIFEST_KIND}', expected 'CronJob'."
    exit 1
fi
log_ok "Manifest validated: kind=CronJob"

kubectl apply -f "${MANIFEST}"
log_ok "CronJob '${CRONJOB_NAME}' applied (schedule: 02:00 UTC nightly)"

CJ_STATUS=$(kubectl get cronjob "${CRONJOB_NAME}" -n "${NAMESPACE}" \
    --no-headers -o custom-columns=":metadata.name" 2>/dev/null || echo "")
if [[ -z "$CJ_STATUS" ]]; then
    log_err "CronJob not found after apply."
    exit 1
fi
log_ok "CronJob registered: ${CJ_STATUS}"

# ── 3. Trigger initial run ────────────────────────────────────────────────────
log_step "Triggering initial backfill run"

kubectl delete job "${FIRST_RUN_JOB}" -n "${NAMESPACE}" \
    --ignore-not-found --wait=true 2>/dev/null || true

# Clear previous log file (no background processes — no trap needed)
> "$LOG_FILE"

log_info "Checking Flink job is RUNNING before backfill..."
JM_POD=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

if [[ -n "$JM_POD" ]]; then
    for i in $(seq 1 12); do
        FLINK_RUNNING=$(kubectl exec "${JM_POD}" -n "${NAMESPACE}" -- \
            curl -sf http://localhost:8081/jobs 2>/dev/null | \
            python3 -c "import sys,json; jobs=json.load(sys.stdin).get('jobs',[]); \
                        print(any(j.get('status')=='RUNNING' for j in jobs))" \
            2>/dev/null || echo "False")
        if [[ "$FLINK_RUNNING" == "True" ]]; then
            log_ok "Flink job is RUNNING — proceeding with backfill"
            break
        fi
        [[ $i -eq 12 ]] && log_warn "Flink not RUNNING after 60s — backfill will proceed anyway"
        log_info "  Waiting for Flink... (${i}/12)"
        sleep 5
    done
else
    log_warn "Flink JobManager pod not found — backfill will proceed (Iceberg tables may be empty)"
fi

kubectl create job "${FIRST_RUN_JOB}" \
    --from="cronjob/${CRONJOB_NAME}" \
    -n "${NAMESPACE}"
log_ok "Job '${FIRST_RUN_JOB}' created from CronJob"

# ── 4. Wait for the job pod to start ─────────────────────────────────────────
log_step "Waiting for job pod to become Running/Succeeded"

SPARK_POD=""
for i in $(seq 1 30); do
    SPARK_POD=$(kubectl get pods -n "${NAMESPACE}" \
        -l "job-name=${FIRST_RUN_JOB}" \
        --no-headers -o custom-columns=":metadata.name,:status.phase" 2>/dev/null \
        | head -1)
    POD_NAME=$(echo "$SPARK_POD" | awk '{print $1}')
    POD_PHASE=$(echo "$SPARK_POD" | awk '{print $2}')

    case "$POD_PHASE" in
        Running|Succeeded)
            log_ok "Pod ${POD_NAME} is ${POD_PHASE}"
            SPARK_POD_NAME="$POD_NAME"
            break
            ;;
        Failed)
            log_err "Pod entered Failed phase immediately"
            dump_full_error "$POD_NAME"
            exit 1
            ;;
        *)
            if [[ $i -eq 30 ]]; then
                log_err "Pod never became Running after 60s (last phase: ${POD_PHASE:-Pending})"
                dump_full_error "$POD_NAME"
                exit 1
            fi
            log_info "  ${POD_PHASE:-Pending} — waiting... (${i}/30)"
            sleep 2
            ;;
    esac
done

# ── 5. Poll job status + snapshot full logs each iteration ───────────────────
# IMPORTANT: never use --follow — it creates fsnotify watchers and hits the OS
# inotify limit ("too many open files") on busy nodes.
# Instead: dump ALL logs (no line limit) into LOG_FILE each poll, print only
# the new lines by tracking offset. This is stateless and uses zero watches.
log_step "Polling job (every 10s, timeout: 10 min) — logs → ${LOG_FILE}"
echo ""

LOG_PRINT_OFFSET=0

# Snapshot all logs into LOG_FILE and print new lines since last snapshot.
# Uses --tail=-1 (= all lines, no truncation) with no --follow.
snapshot_logs() {
    kubectl logs "${SPARK_POD_NAME}" -n "${NAMESPACE}" \
        --tail=-1 2>/dev/null > "$LOG_FILE" || true

    if [[ -s "$LOG_FILE" ]]; then
        TOTAL_LINES=$(wc -l < "$LOG_FILE")
        if (( TOTAL_LINES > LOG_PRINT_OFFSET )); then
            tail -n +"$((LOG_PRINT_OFFSET + 1))" "$LOG_FILE" | grep -v "^$" || true
            LOG_PRINT_OFFSET=$TOTAL_LINES
        fi
    fi
}

for i in $(seq 1 60); do
    sleep 10

    snapshot_logs

    # Use .status.succeeded / .status.failed integer fields — these are always
    # present and unambiguous. Never grep .status.conditions JSON: field ordering
    # is not guaranteed and "Complete"/"Failed" never appear adjacent to
    # "status":"True" in practice, causing the match to silently never fire.
    JOB_SUCCEEDED=$(kubectl get job "${FIRST_RUN_JOB}" -n "${NAMESPACE}" \
        -o jsonpath='{.status.succeeded}' 2>/dev/null || echo "0")
    JOB_FAILED=$(kubectl get job "${FIRST_RUN_JOB}" -n "${NAMESPACE}" \
        -o jsonpath='{.status.failed}' 2>/dev/null || echo "0")
    BACKOFF_LIMIT=$(kubectl get job "${FIRST_RUN_JOB}" -n "${NAMESPACE}" \
        -o jsonpath='{.spec.backoffLimit}' 2>/dev/null || echo "2")

    if [[ "${JOB_SUCCEEDED:-0}" -ge 1 ]]; then
        snapshot_logs  # final flush
        log_ok "Job completed successfully (after ~$((i * 10))s)"
        break
    fi

    if [[ "${JOB_FAILED:-0}" -gt "${BACKOFF_LIMIT:-2}" ]]; then
        snapshot_logs
        dump_full_error "$SPARK_POD_NAME"
        exit 1
    fi

    # Also check pod phase directly — catches OOMKilled / Error before
    # the job controller increments .status.failed
    POD_PHASE=$(kubectl get pod "$SPARK_POD_NAME" -n "${NAMESPACE}" \
        --no-headers -o custom-columns=":status.phase" 2>/dev/null || echo "Unknown")
    POD_REASON=$(kubectl get pod "$SPARK_POD_NAME" -n "${NAMESPACE}" \
        -o jsonpath='{.status.containerStatuses[0].state.terminated.reason}' \
        2>/dev/null || echo "")

    if [[ "$POD_PHASE" == "Failed" ]] || \
       [[ "$POD_REASON" == "OOMKilled" ]] || \
       [[ "$POD_REASON" == "Error" ]]; then
        snapshot_logs
        log_err "Pod terminated unexpectedly: phase=${POD_PHASE} reason=${POD_REASON}"
        dump_full_error "$SPARK_POD_NAME"
        exit 1
    fi

    # Pod Completed = container exited 0; job controller may not have updated
    # .status.succeeded yet — treat this as success without waiting for it.
    if [[ "$POD_PHASE" == "Succeeded" ]]; then
        snapshot_logs
        log_ok "Pod completed successfully (after ~$((i * 10))s)"
        break
    fi

    if [[ $i -eq 60 ]]; then
        snapshot_logs
        log_err "Job did not complete within 10 minutes"
        dump_full_error "$SPARK_POD_NAME"
        exit 1
    fi

    log_info "  Still running... (${i}/60 polls, pod=${POD_PHASE})"
done
log_ok "Initial backfill run completed successfully"

# ── 6. Quick row count summary ────────────────────────────────────────────────
log_step "Iceberg row counts (from job logs)"
echo ""
grep -E "rows|MERGE|complete|silver|gold|bronze" "$LOG_FILE" \
    | tail -20 || true

# ── 7. Summary ────────────────────────────────────────────────────────────────
echo ""
echo -e "${W}╔══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${W}║  Step 12: Spark Backfill — Complete                         ║${NC}"
echo -e "${W}╚══════════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "  ${G}✔${NC}  CronJob '${CRONJOB_NAME}' registered (02:00 UTC nightly)"
echo -e "  ${G}✔${NC}  Initial backfill run completed"
echo -e "  ${G}✔${NC}  silver.sales_enriched + gold.daily_store_metrics populated"
echo -e "  ${G}✔${NC}  Full log retained at: ${LOG_FILE}"
echo ""
echo -e "  ${C}Manual re-run:${NC}"
echo "    kubectl delete job ${FIRST_RUN_JOB} -n ${NAMESPACE} --ignore-not-found"
echo "    kubectl create job ${FIRST_RUN_JOB} --from=cronjob/${CRONJOB_NAME} -n ${NAMESPACE}"
echo ""
echo -e "  ${C}Check next scheduled run:${NC}"
echo "    kubectl get cronjob ${CRONJOB_NAME} -n ${NAMESPACE}"
echo ""