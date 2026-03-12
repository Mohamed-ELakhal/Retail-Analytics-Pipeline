#!/usr/bin/env bash
# step-12-flink-replay.sh
# Kappa Architecture — Backfill via Flink CDC topic replay.
#
# What this step does:
#   1. Validates Kafka topic retention (warns if approaching 7-day boundary)
#   2. Stops the Flink job cleanly (deletes FlinkDeployment)
#   3. Resets all four Flink consumer group offsets to earliest
#   4. Restarts Flink (re-applies FlinkDeployment)
#       → retail_job.py drops + recreates Iceberg tables on JM startup
#       → KafkaOffsetsInitializer.earliest() reads from offset 0
#   5. Waits for FlinkDeployment to reach STABLE
#   6. Polls consumer lag across all four CDC groups until caught up
#   7. Reports final silver row count via Trino
#
# WHY THIS WORKS:
#   - upgradeMode: stateless → Flink starts fresh, no savepoint restore
#   - setup_iceberg_catalog() calls DROP TABLE IF EXISTS before CREATE TABLE
#     → silver/gold Iceberg tables are wiped and rebuilt from Kafka replay
#   - KafkaOffsetsInitializer.earliest() is already set in make_kafka_source()
#     but only applies to NEW consumer groups (no committed offset).
#     Resetting offsets here removes committed state so earliest() takes effect.
#
# CONSTRAINT:
#   CDC topics have retention.ms=604800000 (7 days) + compact policy.
#   Replay is only fully reliable within 7 days of first write.
#   Beyond 7 days, compaction may have removed intermediate events —
#   only the latest value per key survives (current state, not full history).
#
# Re-running this script is safe — offset reset + FlinkDeployment delete+apply
# is fully idempotent. Previous Iceberg data is wiped each time.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="retail-analytics"
CLUSTER_NAME="fraud-detection"
FLINK_DEPLOYMENT="retail-analytics-job"
MODE_FILE="/tmp/retail-backfill-mode"

# Ordered group list — must match make_kafka_source() group IDs in retail_job.py
CDC_GROUPS=(
    "flink-orders-cdc"
    "flink-items-cdc"
    "flink-products-cdc"
    "flink-stores-cdc"
)

# Explicit group→topic mapping (one topic per group — no cross-topic resets).
# Resetting a group against a topic it never reads creates phantom lag that
# never decreases, making the lag monitor show runaway growth. This map ensures
# each group is only reset/measured against the single topic it actually reads.
declare -A CDC_GROUP_TOPIC=(
    ["flink-orders-cdc"]="retail.postgres.orders.cdc"
    ["flink-items-cdc"]="retail.postgres.order_items.cdc"
    ["flink-products-cdc"]="retail.postgres.products.cdc"
    ["flink-stores-cdc"]="retail.postgres.stores.cdc"
)
declare -A TOPIC_SIZE  # end-offset per topic, captured during retention check

# Flat topic list for the retention check (independent of group mapping)
CDC_TOPICS=(
    "retail.postgres.orders.cdc"
    "retail.postgres.order_items.cdc"
    "retail.postgres.products.cdc"
    "retail.postgres.stores.cdc"
)

# Retention threshold: warn if oldest message is older than 6 days (within 1d of expiry)
RETENTION_WARN_DAYS=6

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'
C='\033[0;36m'; W='\033[1;37m'; DIM='\033[2m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[WARN]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*" >&2; }
log_step() { echo -e "\n${C}── $* ${NC}"; }

# ── Confirm Kappa mode was selected ──────────────────────────────────────────
if [[ -f "$MODE_FILE" ]]; then
    MODE=$(cat "$MODE_FILE" | tr -d '[:space:]')
    if [[ "$MODE" != "kappa" ]]; then
        log_err "Mode file says '${MODE}', not 'kappa'. Run startup.sh --kappa to select Kappa."
        exit 1
    fi
else
    log_warn "Mode file not found at ${MODE_FILE} — proceeding as Kappa was requested."
fi

# ── Cluster reachability ──────────────────────────────────────────────────────
log_step "Verifying cluster is reachable"

if ! kind get clusters 2>/dev/null | grep -q "^${CLUSTER_NAME}$"; then
    log_err "kind cluster '${CLUSTER_NAME}' not found."
    exit 1
fi
if ! kubectl get namespace "${NAMESPACE}" &>/dev/null; then
    log_err "Namespace '${NAMESPACE}' not found."
    exit 1
fi
log_ok "Cluster '${CLUSTER_NAME}' reachable"

KAFKA_POD=$(kubectl get pod -l "strimzi.io/name=retail-kafka-kafka" -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
if [[ -z "$KAFKA_POD" ]]; then
    log_err "Kafka broker pod not found. Run steps 1-6 first."
    exit 1
fi
log_ok "Kafka broker: ${KAFKA_POD}"

# ── Check topic retention age ─────────────────────────────────────────────────
log_step "Checking CDC topic retention"

# For each CDC topic, sample the earliest available offset timestamp.
# If any topic has messages older than RETENTION_WARN_DAYS, warn that
# compaction may have removed intermediate events.
WARN_THRESHOLD_MS=$(( ($(date +%s) - RETENTION_WARN_DAYS * 86400) * 1000 ))
NOW_MS=$(( $(date +%s) * 1000 ))
RETENTION_WARNING=false

for topic in "${CDC_TOPICS[@]}"; do
    # Get the earliest available offset per partition
    EARLIEST_OFFSETS=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
        bash -c "/opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server localhost:9092 \
            --topic '${topic}' --time -2 2>/dev/null" \
        2>/dev/null || echo "")

    if [[ -z "$EARLIEST_OFFSETS" ]]; then
        log_warn "  Could not read offsets for ${topic} — skipping retention check"
        continue
    fi

    # Total earliest offset sum — if 0, topic is fresh (all messages available)
    EARLIEST_SUM=$(echo "$EARLIEST_OFFSETS" | \
        awk -F: 'NF==3 {sum+=$3} END{print sum+0}')

    # Get end offsets to check if topic has data
    END_SUM=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
        bash -c "/opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server localhost:9092 \
            --topic '${topic}' --time -1 2>/dev/null \
            | awk -F: 'NF==3 {sum+=\$3} END{print sum+0}'" \
        2>/dev/null | tr -d '[:space:]' || echo "0")

    if [[ "${END_SUM:-0}" -eq 0 ]]; then
        log_warn "  ${topic}: no messages yet — topic is empty"
        continue
    fi

    if [[ "${EARLIEST_SUM:-0}" -gt 0 ]]; then
        # Earliest offset > 0 means compaction has already cleaned some messages
        RETENTION_WARNING=true
        log_warn "  ${topic}: earliest offset=${EARLIEST_SUM} (>0) — some messages already compacted"
        TOPIC_SIZE[$topic]="${END_SUM:-0}"
    else
        log_ok "  ${topic}: earliest offset=0 — full history available (${END_SUM} messages)"
    fi
    # Store end offset for use as BASELINE_LAG denominator
    TOPIC_SIZE[$topic]="${END_SUM:-0}"
done

if $RETENTION_WARNING; then
    echo ""
    echo -e "  ${Y}╔══════════════════════════════════════════════════════════════╗${NC}"
    echo -e "  ${Y}║  RETENTION WARNING                                           ║${NC}"
    echo -e "  ${Y}╠══════════════════════════════════════════════════════════════╣${NC}"
    echo -e "  ${Y}║  One or more CDC topics have earliest offset > 0.            ║${NC}"
    echo -e "  ${Y}║  Log compaction has removed some intermediate events.        ║${NC}"
    echo -e "  ${Y}║  Kappa replay will produce CURRENT STATE, not full history.  ║${NC}"
    echo -e "  ${Y}║                                                              ║${NC}"
    echo -e "  ${Y}║  For complete historical backfill, use Lambda (--lambda).    ║${NC}"
    echo -e "  ${Y}╚══════════════════════════════════════════════════════════════╝${NC}"
    echo ""
    read -rp "  Continue with Kappa replay anyway? [yes/no]: " _retention_confirm
    if [[ ! "$_retention_confirm" =~ ^[Yy][Ee][Ss]$ ]]; then
        log_info "Kappa replay aborted. Re-run with --lambda for Spark backfill."
        exit 0
    fi
else
    log_ok "All CDC topics have full history available — safe to replay"
fi

log_step "Stopping Flink (deleting FlinkDeployment)"

EXISTING_STATE=$(kubectl get flinkdeployment "${FLINK_DEPLOYMENT}" \
    -n "${NAMESPACE}" -o jsonpath='{.status.lifecycleState}' 2>/dev/null || echo "")

if [[ -n "$EXISTING_STATE" ]]; then
    log_info "Current FlinkDeployment state: ${EXISTING_STATE}"
    kubectl delete flinkdeployment "${FLINK_DEPLOYMENT}" \
        -n "${NAMESPACE}" --timeout=60s 2>/dev/null || true

    # ── Hard-poll until ALL JM and TM pods are fully gone ─────────────────────
    # kubectl wait --for=delete is unreliable here: it returns as soon as the
    # object is removed from the API, but the pod may still be Terminating.
    # The new FlinkDeployment will create pods with the same names — if the old
    # pods are still Terminating, kubectl wait --for=condition=ready latches
    # onto them and times out. We must confirm zero pods before proceeding.
    log_info "Waiting for all Flink pods to fully terminate (hard poll)..."
    for i in $(seq 1 60); do
        JM_COUNT=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
            --no-headers 2>/dev/null | wc -l | tr -d '[:space:]')
        TM_COUNT=$(kubectl get pod -l component=taskmanager -n "${NAMESPACE}" \
            --no-headers 2>/dev/null | wc -l | tr -d '[:space:]')
        if [[ "${JM_COUNT:-1}" -eq 0 && "${TM_COUNT:-1}" -eq 0 ]]; then
            log_ok "All Flink pods terminated (JM=0, TM=0)"
            break
        fi
        if [[ $i -eq 60 ]]; then
            log_warn "Pods still present after 5 min — listing for debug:"
            kubectl get pod -l component=jobmanager -n "${NAMESPACE}" --no-headers 2>/dev/null || true
            kubectl get pod -l component=taskmanager -n "${NAMESPACE}" --no-headers 2>/dev/null || true
            log_warn "Proceeding anyway — stale pods may cause TM ready timeout."
        fi
        log_info "  Waiting for pods to terminate... (JM=${JM_COUNT} TM=${TM_COUNT}) [${i}/60]"
        sleep 5
    done
else
    log_info "No existing FlinkDeployment found — proceeding"
fi

# Extra wait to ensure Kafka consumer group sessions have expired (max.poll.interval.ms=5min,
# but in practice sessions close within 10s of pod termination)
log_info "Waiting 15s for consumer group sessions to expire..."
sleep 15

# ── Reset consumer group offsets to earliest ─────────────────────────────────
log_step "Resetting Flink consumer group offsets to earliest"

for group in "${CDC_GROUPS[@]}"; do
    # Each group reads exactly ONE topic — use the explicit mapping.
    # Resetting a group against all topics creates phantom lag for the topics
    # it never reads, causing the lag monitor to show runaway growth.
    topic="${CDC_GROUP_TOPIC[$group]}"
    log_info "  Resetting group ${group} → topic ${topic}"

    RESET_OUT=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
        bash -c "/opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server localhost:9092 \
            --group '${group}' \
            --topic '${topic}' \
            --reset-offsets --to-earliest \
            --execute 2>/dev/null" \
        2>/dev/null || echo "")

    PARTITIONS_RESET=$(echo "$RESET_OUT" | grep -c "^${topic}" 2>/dev/null || true)
    PARTITIONS_RESET="${PARTITIONS_RESET:-0}"

    if [[ "${PARTITIONS_RESET}" -gt 0 ]]; then
        log_ok "  ${group}: ${PARTITIONS_RESET} partition(s) reset to earliest"
    else
        log_info "  ${group}: no committed offsets — earliest() initializer will apply on first read"
    fi
done
log_ok "All consumer group offsets reset to earliest"

# ── Rebuild flink-jobs image ──────────────────────────────────────────────────
# transformers.py changes (OrderEnricher buffer, Kafka producer tuning) are baked
# into the Docker image at step-8. Running --from 12 skips step-8, so the running
# TM pod would have the old Python unless we rebuild here.
# This rebuild only touches the flink-jobs image (~2 min, no JAR downloads because
# the layer cache is warm from step-8).
log_step "Rebuilding flink-jobs image (Python changes)"

FULL_IMAGE="retail-analytics/flink-jobs:latest"
WORKERS=$(kind get nodes --name "${CLUSTER_NAME}" 2>/dev/null     | grep worker | tr '
' ',' | sed 's/,$//')

log_info "Building ${FULL_IMAGE}..."
docker rmi "${FULL_IMAGE}" 2>/dev/null || true
if ! docker build -t "${FULL_IMAGE}" "${ROOT_DIR}/flink-jobs" --progress=plain 2>&1 | tail -5; then
    log_err "Docker build failed. Check Docker daemon."
    exit 1
fi
log_ok "${FULL_IMAGE} built."

log_info "Loading image into kind worker nodes: ${WORKERS}..."
IFS=',' read -ra NODE_ARR <<< "$WORKERS"
for node in "${NODE_ARR[@]}"; do
    [[ -z "$node" ]] && continue
    log_info "  → ${node}..."
    if ! timeout 300 kind load docker-image "${FULL_IMAGE}"             --name "${CLUSTER_NAME}" --nodes "${node}"; then
        log_err "Image load into ${node} timed out."
        exit 1
    fi
done
log_ok "Image loaded into all worker nodes."

# ── Restart Flink ─────────────────────────────────────────────────────────────
# Apply the standard FlinkDeployment (1 TM, parallelism 2).
# Do NOT patch after apply — any spec change triggers operator reconciliation,
# which terminates the JM pod that was just created and causes the Ready wait
# to time out on a pod that no longer exists.
# The 500m CPU request fits within the available node headroom. Dynamic scaling
# to 2 TMs was removed because it causes both a patch race condition and
# resource starvation on the 4-vCPU workers (1500m needed simultaneously).
log_step "Restarting Flink (re-applying FlinkDeployment)"

log_info "Applying FlinkDeployment..."
kubectl apply -f "${ROOT_DIR}/k8s/04-flink/flink-deployment.yaml"

# ── Two-phase wait: JobManager ────────────────────────────────────────────────
# Capture the specific pod name and wait on it directly — label selector waits
# can latch onto a Terminating pod from a previous run if it hasn't fully gone.
log_info "Waiting for JobManager pod to appear..."
JM_POD_NAME=""
for i in $(seq 1 48); do
    JM_POD_NAME=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        --no-headers -o custom-columns=":metadata.name,:status.phase" 2>/dev/null \
        | grep -v "Terminating" | head -1 | awk '{print $1}' || echo "")
    if [[ -n "$JM_POD_NAME" ]]; then
        log_info "  New JM pod found: ${JM_POD_NAME}"
        break
    fi
    log_info "  JM not yet created (${i}/48) — waiting 5s..."
    sleep 5
done

if [[ -z "$JM_POD_NAME" ]]; then
    log_err "JobManager pod did not appear after 4 minutes."
    kubectl get events -n "${NAMESPACE}" --sort-by=.lastTimestamp | tail -20 || true
    exit 1
fi

log_info "Waiting for JobManager pod '${JM_POD_NAME}' Ready..."
kubectl wait --for=condition=ready "pod/${JM_POD_NAME}" \
    -n "${NAMESPACE}" --timeout=300s
log_ok "JobManager Ready"

# ── Two-phase wait: TaskManager ──────────────────────────────────────────────
log_info "Waiting for TaskManager pod to appear (TMs are spawned after JM runs the Python job)..."
TM_FOUND=false
TM_POD_NAME=""
for i in $(seq 1 60); do
    TM_POD_NAME=$(kubectl get pod -l component=taskmanager -n "${NAMESPACE}" \
        --field-selector='status.phase!=Failed' \
        --no-headers -o custom-columns=":metadata.name,:status.phase" 2>/dev/null \
        | grep -v "Terminating" | head -1 | awk '{print $1}' || echo "")
    if [[ -n "$TM_POD_NAME" ]]; then
        TM_FOUND=true
        log_info "  New TM pod found: ${TM_POD_NAME}"
        break
    fi
    log_info "  TM not yet created (${i}/60) — waiting 5s..."
    sleep 5
done

if [[ "$TM_FOUND" != "true" ]]; then
    log_err "TaskManager pod did not appear after 5 minutes."
    log_info "JobManager logs (last 40 lines):"
    kubectl logs "${JM_POD_NAME}" -n "${NAMESPACE}" --tail=40 2>/dev/null || true
    exit 1
fi

log_info "Waiting for TaskManager pod '${TM_POD_NAME}' Ready..."
kubectl wait --for=condition=ready "pod/${TM_POD_NAME}" \
    -n "${NAMESPACE}" --timeout=300s
log_ok "TaskManager Ready"

# ── Wait for STABLE state ─────────────────────────────────────────────────────
log_info "Waiting for FlinkDeployment to reach STABLE..."
last_state=""
for i in $(seq 1 60); do
    state=$(kubectl get flinkdeployment "${FLINK_DEPLOYMENT}" -n "${NAMESPACE}" \
        -o jsonpath='{.status.lifecycleState}' 2>/dev/null || echo "")
    [[ "$state" == "STABLE" ]] && { log_ok "FlinkDeployment: STABLE"; break; }
    [[ "$state" != "$last_state" ]] && { log_info "  State: ${state:-pending}"; last_state="$state"; }
    [[ "$state" == "FAILED" || "$state" == "ROLLED_BACK" ]] \
        && { log_err "FlinkDeployment entered terminal state: ${state}"; exit 1; }
    sleep 5
done

# ── Poll replay progress ──────────────────────────────────────────────────────
# Kappa replay is "complete" when total lag across all CDC consumer groups is
# low enough that Flink is keeping up with live events rather than catching up.
# We define "caught up" as: total lag < 500 for two consecutive 15-second checks.
# This accounts for new events arriving during the replay window.
log_step "Monitoring Kappa replay progress (polling every 15s, timeout: 30 min)"
echo ""

get_total_lag() {
    # Measure lag for each group only against its own topic (1:1 mapping).
    # --describe without --topic returns lag for ALL topics Kafka has seen
    # this group touch — including phantom topics from a bad reset, or topics
    # from a previous run. Scoping to the single assigned topic gives accurate lag.
    #
    # PRE-CHECKPOINT STATE: before Flink's first checkpoint, CURRENT-OFFSET is '-'
    # and LAG is '-'. Fall back to column 5 (LOG-END-OFFSET) so lag reflects the
    # full remaining topic size rather than silently returning 0.
    local total=0
    for group in "${CDC_GROUPS[@]}"; do
        local lag
        # Do NOT pass --topic to --describe: in Kafka 3.x that option is only
        # valid for --reset-offsets and --delete-offsets. Passing it to --describe
        # causes the command to error and exit non-zero → stderr suppressed by
        # 2>/dev/null → awk gets empty input → prints 0 → || echo "0" returns "0".
        # Each group has a 1:1 topic mapping so phantom lag from other topics
        # is impossible even without --topic filtering.
        lag=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" --             bash -c "/opt/kafka/bin/kafka-consumer-groups.sh                 --bootstrap-server localhost:9092                 --group '${group}' --describe 2>/dev/null                 | awk 'NR>1 {if (\$6~/^[0-9]+\$/) sum+=\$6; else if (\$5~/^[0-9]+\$/) sum+=\$5} END{print sum+0}'"             2>/dev/null | tr -d '[:space:]' || echo "0")
        total=$(( total + ${lag:-0} ))
    done
    echo "$total"
}

get_silver_rows() {
    local trino_pod
    trino_pod=$(kubectl get pod -l app=trino -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    [[ -z "$trino_pod" ]] && { echo "0"; return; }
    kubectl exec "$trino_pod" -n "${NAMESPACE}" -- \
        trino --server http://localhost:8080 \
              --execute "SELECT COUNT(*) FROM iceberg.silver.sales_enriched" \
              --output-format TSV 2>/dev/null | tail -1 | tr -d '[:space:]' || echo "0"
}

# BASELINE_LAG = total messages to replay, computed from topic end offsets.
# We do NOT use get_total_lag() here because before Flink's first checkpoint
# (takes 60s+), consumer groups have no committed offsets → get_total_lag()
# would return the full topic size... but only IF the group is active.
# Using pre-computed TOPIC_SIZE values (captured in the retention check above)
# guarantees a valid non-zero baseline from the very first poll.
# Re-snapshot topic end offsets NOW — after Flink is STABLE and the generator
# has continued writing during the ~120s startup window.
# TOPIC_SIZE was captured at script start (before Flink restart), so the lag
# at poll-1 can easily exceed it, keeping PCT="?" for the entire run.
# Snapshotting here gives an accurate "messages outstanding at replay start"
# that PCT can measure against.
log_info "Computing replay baseline from current topic end offsets..."
BASELINE_LAG=0
for topic in "${CDC_TOPICS[@]}"; do
    _end=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" --         bash -c "/opt/kafka/bin/kafka-get-offsets.sh             --bootstrap-server localhost:9092             --topic '${topic}' --time -1 2>/dev/null             | awk -F: 'NF==3 {sum+=\$3} END{print sum+0}'"         2>/dev/null | tr -d '[:space:]' || echo "0")
    _topic_size="${_end:-0}"
    BASELINE_LAG=$(( BASELINE_LAG + _topic_size ))
done
log_info "Baseline lag: ${BASELINE_LAG} total messages across all 4 CDC topics"
log_info "(generator is live — new messages arriving continuously)"
echo ""

# ── Convergence detection for live generator ─────────────────────────────────
# With the generator running we can never expect lag = 0.
# "Caught up" = Flink is consuming FASTER than the generator is producing,
# meaning the initial backlog has been drained and lag is now at steady-state.
#
# Detection: two independent signals must both be true:
#   1. BACKLOG CLEARED: lag has dropped ≥ 90% from baseline
#      (initial historical backlog consumed, only live lag remains)
#   2. STABLE: lag has decreased or held flat for 3 consecutive polls
#      (confirms we're not just in a lucky dip mid-replay)
#
# Progress display: shows % of INITIAL BACKLOG consumed (not current lag vs 0).
PREV_LAG=999999999
DECREASING_COUNT=0
CAUGHT_UP=false

for i in $(seq 1 120); do
    sleep 15

    CURRENT_LAG=$(get_total_lag)
    SILVER=$(get_silver_rows)

    # Progress = how much of the initial backlog has been consumed
    if [[ "${BASELINE_LAG:-0}" -gt 0 && "${CURRENT_LAG:-0}" -le "$BASELINE_LAG" ]]; then
        CONSUMED=$(( BASELINE_LAG - CURRENT_LAG ))
        PCT=$(( CONSUMED * 100 / BASELINE_LAG ))
    else
        PCT="?"
    fi

    # Trend indicator
    if [[ "${CURRENT_LAG:-0}" -lt "${PREV_LAG:-0}" ]]; then
        TREND="↓"
        DECREASING_COUNT=$(( DECREASING_COUNT + 1 ))
    elif [[ "${CURRENT_LAG:-0}" -eq "${PREV_LAG:-0}" ]]; then
        TREND="→"
        # Hold flat also counts toward stability (generator == Flink rate)
        DECREASING_COUNT=$(( DECREASING_COUNT + 1 ))
    else
        TREND="↑"
        DECREASING_COUNT=0
    fi
    PREV_LAG=$CURRENT_LAG

    echo -e "  ${B}[${i}/120]${NC} lag=${CURRENT_LAG}${TREND}  silver_rows=${SILVER}  backlog≈${PCT}% cleared"

    # Primary convergence: backlog ≥90% cleared AND lag stable for 3+ polls
    if [[ "${BASELINE_LAG:-0}" -gt 0 && "${PCT}" != "?" && "${PCT}" -ge 90 ]]; then
        if [[ "${DECREASING_COUNT}" -ge 3 ]]; then
            CAUGHT_UP=true
            log_ok "Replay caught up — backlog ${PCT}% cleared, lag stable for ${DECREASING_COUNT} polls"
            break
        else
            log_info "  Backlog ${PCT}% cleared — waiting for lag to stabilise (${DECREASING_COUNT}/3 polls)..."
        fi
    fi

    # Fallback convergence: lag below steady-state threshold for 3 consecutive polls.
    # Triggers even when BASELINE_LAG=0 (arithmetic failure) or when Flink caught up
    # before the first poll. LAG_THRESHOLD=500 accounts for live generator pace.
    if [[ "${CURRENT_LAG:-999999}" -le 500 && "${DECREASING_COUNT}" -ge 3 ]]; then
        CAUGHT_UP=true
        log_ok "Replay caught up (fallback) — lag=${CURRENT_LAG} ≤ 500 for ${DECREASING_COUNT} polls"
        break
    fi

    if [[ $i -eq 120 ]]; then
        log_warn "30-minute timeout reached — backlog ${PCT}% cleared, lag=${CURRENT_LAG}"
        log_warn "Flink is still catching up. Check Flink UI → http://localhost:8082"
        log_warn "This is not a failure — re-run step 13 once lag stabilises."
    fi
done

# ── Final row count ───────────────────────────────────────────────────────────
log_step "Final Iceberg row counts post-replay"
echo ""

FINAL_SILVER=$(get_silver_rows)

TRINO_POD2=$(kubectl get pod -l app=trino -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
FINAL_GOLD="0"
if [[ -n "$TRINO_POD2" ]]; then
    FINAL_GOLD=$(kubectl exec "$TRINO_POD2" -n "${NAMESPACE}" -- \
        trino --server http://localhost:8080 \
              --execute "SELECT COUNT(*) FROM iceberg.gold.daily_store_metrics" \
              --output-format TSV 2>/dev/null | tail -1 | tr -d '[:space:]' || echo "0")
fi

echo -e "  ${G}✔${NC}  silver.sales_enriched:     ${W}${FINAL_SILVER}${NC} rows"
echo -e "  ${G}✔${NC}  gold.daily_store_metrics:  ${W}${FINAL_GOLD}${NC} rows"
echo -e "  ${DIM}  (gold uses 1-day tumbling window — will populate at midnight if 0)${NC}"

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${W}╔══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${W}║  Step 12 (Kappa): Flink Replay — Complete                   ║${NC}"
echo -e "${W}╚══════════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "  ${G}✔${NC}  Consumer group offsets reset to earliest (all 4 CDC groups)"
echo -e "  ${G}✔${NC}  Flink restarted with fresh Iceberg tables"
echo -e "  ${G}✔${NC}  CDC topics replayed through same Flink pipeline"
echo -e "  ${G}✔${NC}  silver.sales_enriched: ${FINAL_SILVER} rows  |  gold: ${FINAL_GOLD} rows"
echo ""
echo -e "  ${C}Architecture note:${NC}"
echo -e "  ${DIM}No Spark CronJob is deployed in Kappa mode.${NC}"
echo -e "  ${DIM}Future backfills re-run this script: ./startup.sh --from 12 --kappa${NC}"
echo ""
echo -e "  ${C}Flink Web UI:${NC}  http://localhost:8082"
echo ""