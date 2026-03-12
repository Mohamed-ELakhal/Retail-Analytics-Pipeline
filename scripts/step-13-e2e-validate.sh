#!/usr/bin/env bash
# step-13-e2e-validate.sh
# End-to-end pipeline validation (all 13 steps).
#
# Checks:
#   1.  All pods Running
#   2.  Postgres reachable + schema exists
#   3.  Debezium connector RUNNING (not just deployed)
#   4.  CDC topics have messages (generator is producing)
#   5.  Flink job RUNNING (not just pod Running)
#   6.  retail.events.sales topic is receiving enriched events
#   7.  ClickHouse tables have rows (Kafka engine ingestion working)
#   8.  Iceberg REST catalog /v1/namespaces lists bronze/silver/gold
#   9.  Trino can query Iceberg tables
#  10.  Consumer lag on CDC topics is bounded (< 50,000)
#  11.  Spark CronJob registered and last run succeeded
#  12.  Iceberg silver + gold tables have rows (Spark backfill ran)
set -euo pipefail

NAMESPACE="retail-analytics"
R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'
C='\033[0;36m'; W='\033[1;37m'; DIM='\033[2m'; NC='\033[0m'
TICK="${G}✔${NC}"; CROSS="${R}✘${NC}"; WARN="${Y}⚠${NC}"

PASS=0; FAIL=0; WARN_COUNT=0
RESULTS=()

record() {
    local label="$1" status="$2" detail="${3:-}"
    RESULTS+=("${status}|${label}|${detail}")
    case "$status" in
        PASS) PASS=$((PASS+1)) ;;
        FAIL) FAIL=$((FAIL+1)) ;;
        WARN) WARN_COUNT=$((WARN_COUNT+1)) ;;
    esac
}

get_pod() { kubectl get pod -l "$1" -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null; }

print_results() {
    echo ""
    echo -e "${W}╔══════════════════════════════════════════════════════════╗${NC}"
    echo -e "${W}║    Retail Analytics Pipeline — Validation Report (13)    ║${NC}"
    echo -e "${W}╚══════════════════════════════════════════════════════════╝${NC}"
    echo ""
    for entry in "${RESULTS[@]}"; do
        IFS='|' read -r status label detail <<< "$entry"
        case "$status" in
            PASS) echo -e "  ${TICK} ${label}${detail:+  ${DIM}${detail}${NC}}" ;;
            FAIL) echo -e "  ${CROSS} ${label}${detail:+  ${R}${detail}${NC}}" ;;
            WARN) echo -e "  ${WARN} ${label}${detail:+  ${Y}${detail}${NC}}" ;;
        esac
    done
    echo ""
    echo -e "  ${W}Results:${NC} ${G}${PASS} passed${NC}  ${Y}${WARN_COUNT} warnings${NC}  ${R}${FAIL} failed${NC}"
    echo ""
}

echo ""
echo -e "${C}══════════════════════════════════════════════════════════════${NC}"
echo -e "${W}  Retail Analytics Pipeline — End-to-End Validation (Step 13)${NC}"
echo -e "${C}══════════════════════════════════════════════════════════════${NC}"
echo ""

# ── Read backfill architecture mode ───────────────────────────
# Written by startup.sh choose_backfill_mode() before step 12 runs.
# Determines whether checks 11 and 12 validate Lambda (Spark CronJob)
# or Kappa (Flink replay — lag-based validation).
MODE_FILE="/tmp/retail-backfill-mode"
BACKFILL_MODE="lambda"   # safe default if file missing
if [[ -f "$MODE_FILE" ]]; then
    BACKFILL_MODE=$(cat "$MODE_FILE" | tr -d '[:space:]')
    echo -e "  ${DIM}Backfill architecture: ${BACKFILL_MODE} (from ${MODE_FILE})${NC}"
else
    echo -e "  ${Y}[WARN]${NC}  ${MODE_FILE} not found — assuming Lambda. Run startup.sh to set mode."
fi
echo ""

# ── CHECK 1: Pod health ────────────────────────────────────────
echo -e "${B}[1/12]${NC} Checking pod health..."
# ALL expected pods — not deployed or not Running = FAIL.
# Rule: deployment failures are always FAIL, regardless of component.
# Data/logic issues (empty topics, consumer lag, etc.) = WARN in later checks.
declare -A EXPECTED_PODS=(
    ["app=postgres"]="Postgres"
    ["app=kafka-connect"]="Kafka Connect (Debezium)"
    ["app=schema-registry"]="Schema Registry"
    ["app=kafka-ui"]="Kafka UI"
    ["component=jobmanager"]="Flink JobManager"
    ["component=taskmanager"]="Flink TaskManager"
    ["v1.min.io/tenant=retail-minio"]="MinIO"
    ["strimzi.io/name=retail-kafka-kafka"]="Kafka Broker"
    ["app=clickhouse"]="ClickHouse"
    ["app=trino"]="Trino"
    ["app=superset"]="Superset"
    ["app=iceberg-rest-catalog"]="Iceberg REST Catalog"
    ["app=retail-generator"]="Data Generator"
    ["app=prometheus"]="Prometheus"
    ["app=grafana"]="Grafana"
)
for selector in "${!EXPECTED_PODS[@]}"; do
    label="${EXPECTED_PODS[$selector]}"
    pod_name=$(get_pod "$selector")
    if [[ -z "$pod_name" ]]; then
        record "$label pod" FAIL "not deployed (selector: $selector)"
    else
        phase=$(kubectl get pod "$pod_name" -n "${NAMESPACE}"             -o jsonpath='{.status.phase}' 2>/dev/null)
        ready=$(kubectl get pod "$pod_name" -n "${NAMESPACE}"             -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)
        if [[ "$phase" == "Running" && "$ready" == "True" ]]; then
            record "$label pod" PASS "$pod_name Running"
        elif [[ "$phase" == "Running" ]]; then
            record "$label pod" WARN "$pod_name Running but not Ready yet"
        else
            record "$label pod" FAIL "$pod_name phase=${phase:-unknown}"
        fi
    fi
done

# ── CHECK 2: Postgres CDC prerequisites ───────────────────────
echo -e "${B}[2/12]${NC} Checking Postgres CDC setup..."
PG_POD=$(get_pod "app=postgres")
if [[ -n "$PG_POD" ]]; then
    WAL=$(kubectl exec "$PG_POD" -n "${NAMESPACE}" -- \
        psql -U retail_user -d retail_db -tAc "SHOW wal_level" 2>/dev/null || echo "unknown")
    [[ "$WAL" == "logical" ]] && \
        record "Postgres wal_level=logical" PASS "" || \
        record "Postgres wal_level=logical" FAIL "got: $WAL"

    PUB=$(kubectl exec "$PG_POD" -n "${NAMESPACE}" -- \
        psql -U retail_user -d retail_db -tAc \
        "SELECT count(*) FROM pg_publication WHERE pubname='debezium_pub'" 2>/dev/null || echo "0")
    [[ "${PUB// /}" == "1" ]] && \
        record "Postgres debezium_pub publication" PASS "" || \
        record "Postgres debezium_pub publication" FAIL "publication not found"

    ORDERS=$(kubectl exec "$PG_POD" -n "${NAMESPACE}" -- \
        psql -U retail_user -d retail_db -tAc "SELECT count(*) FROM orders" 2>/dev/null || echo "0")
    [[ "${ORDERS// /}" -gt 0 ]] && \
        record "Postgres orders table" PASS "${ORDERS// /} rows (generator running)" || \
        record "Postgres orders table" WARN "0 rows (generator may still be starting)"
else
    record "Postgres CDC checks" FAIL "pod not found"
fi

# ── CHECK 3: Debezium connector status ────────────────────────
echo -e "${B}[3/12]${NC} Checking Debezium connector..."
CONNECT_POD=$(get_pod "app=kafka-connect")
if [[ -n "$CONNECT_POD" ]]; then
    CONNECTOR_STATUS=$(kubectl exec "$CONNECT_POD" -n "${NAMESPACE}" -- \
        curl -sf http://localhost:8083/connectors/retail-postgres-cdc/status 2>/dev/null || echo "{}")
    CONN_STATE=$(echo "$CONNECTOR_STATUS" | python3 -c \
        "import sys,json; d=json.load(sys.stdin); print(d.get('connector',{}).get('state','UNKNOWN'))" 2>/dev/null || echo "UNKNOWN")
    if [[ "$CONN_STATE" == "RUNNING" ]]; then
        record "Debezium connector" PASS "state=RUNNING"
    elif [[ "$CONN_STATE" == "UNKNOWN" ]]; then
        record "Debezium connector" WARN "not registered yet (run step-07 to register)"
    else
        record "Debezium connector" FAIL "state=$CONN_STATE"
    fi
else
    record "Debezium connector" FAIL "Kafka Connect pod not found"
fi

# ── CHECK 4: CDC topics have messages ─────────────────────────
echo -e "${B}[4/12]${NC} Checking CDC topic message flow..."
KAFKA_POD=$(get_pod "strimzi.io/name=retail-kafka-kafka")
if [[ -n "$KAFKA_POD" ]]; then
    # ROOT CAUSE FIX: Strimzi Kafka scripts live in /opt/kafka/bin/ which is NOT
    # in $PATH. All previous attempts failed with "command not found" exit 127,
    # silently caught by 2>/dev/null, returning 0. Use full absolute paths.
    # kafka-get-offsets.sh confirmed present at /opt/kafka/bin/kafka-get-offsets.sh.
    get_topic_msg_count() {
        local topic="$1"
        kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
            bash -c "/opt/kafka/bin/kafka-get-offsets.sh \
                --bootstrap-server localhost:9092 \
                --topic '${topic}' --time -1 2>/dev/null \
                | awk -F: 'NF==3 {sum+=\$3} END{print sum+0}'" \
            2>/dev/null | tr -d '[:space:]'
    }
    for topic in "retail.postgres.orders.cdc" "retail.postgres.order_items.cdc"; do
        END_OFFSET=$(get_topic_msg_count "$topic")
        if [[ "${END_OFFSET:-0}" -gt 0 ]]; then
            record "Topic ${topic}" PASS "${END_OFFSET} messages"
        else
            record "Topic ${topic}" WARN "0 messages (Debezium may not be running)"
        fi
    done
else
    record "CDC topic checks" FAIL "Kafka broker pod not found"
fi

# ── CHECK 5: Flink job RUNNING ────────────────────────────────
echo -e "${B}[5/12]${NC} Checking Flink job status..."
JM_POD=$(get_pod "component=jobmanager")
if [[ -n "$JM_POD" ]]; then
    # RESTARTING is a transient state — the Flink operator replaces TaskManager pods
    # under node memory pressure (e.g. after Spark runs). The job recovers within ~30s
    # once the new TM registers with the JM. Poll for up to 60s before failing to avoid
    # burning a full startup-level retry on a normal TM handoff.
    FLINK_CHECK_ATTEMPTS=6
    RUNNING_JOBS=0
    ALL_JOBS=""
    for _fi in $(seq 1 ${FLINK_CHECK_ATTEMPTS}); do
        JOBS=$(kubectl exec "$JM_POD" -n "${NAMESPACE}" -- \
            curl -sf http://localhost:8081/jobs 2>/dev/null || echo '{"jobs":[]}')
        RUNNING_JOBS=$(echo "$JOBS" | python3 -c \
            "import sys,json; jobs=json.load(sys.stdin).get('jobs',[]); \
             print(sum(1 for j in jobs if j.get('status')=='RUNNING'))" 2>/dev/null || echo "0")
        if [[ "${RUNNING_JOBS}" -gt 0 ]]; then
            break
        fi
        ALL_JOBS=$(echo "$JOBS" | python3 -c \
            "import sys,json; print([(j.get('id','?'),j.get('status','?')) for j in json.load(sys.stdin).get('jobs',[])])" 2>/dev/null)
        IS_RESTARTING=$(echo "$JOBS" | python3 -c \
            "import sys,json; jobs=json.load(sys.stdin).get('jobs',[]); \
             print(any(j.get('status')=='RESTARTING' for j in jobs))" 2>/dev/null || echo "False")
        if [[ "$IS_RESTARTING" == "True" && $_fi -lt ${FLINK_CHECK_ATTEMPTS} ]]; then
            echo -e "    ${Y}[check 5]${NC} Flink RESTARTING (TM handoff) — waiting 10s... (${_fi}/${FLINK_CHECK_ATTEMPTS})"
            sleep 10
        else
            break
        fi
    done
    if [[ "${RUNNING_JOBS}" -gt 0 ]]; then
        record "Flink job" PASS "${RUNNING_JOBS} job(s) RUNNING"
    else
        record "Flink job" FAIL "no RUNNING jobs — jobs: ${ALL_JOBS}"
    fi
else
    record "Flink job" FAIL "JobManager pod not found"
fi

# ── CHECK 6: Enriched events topic ───────────────────────────
echo -e "${B}[6/12]${NC} Checking enriched sales topic..."
if [[ -n "${KAFKA_POD:-}" ]]; then
    ENRICHED=$(get_topic_msg_count "retail.events.sales")
    if [[ "${ENRICHED:-0}" -gt 0 ]]; then
        record "retail.events.sales topic" PASS "${ENRICHED} messages"
    else
        record "retail.events.sales topic" WARN "0 messages (Flink silver stream may still be warming up — check Flink UI)"
    fi
fi

# ── CHECK 7: ClickHouse receiving data ────────────────────────
echo -e "${B}[7/12]${NC} Checking ClickHouse data ingestion..."
CH_POD=$(get_pod "app=clickhouse")
if [[ -n "$CH_POD" ]]; then
    CH_ROWS=$(kubectl exec "$CH_POD" -n "${NAMESPACE}" -- \
        clickhouse-client --query \
        "SELECT count() FROM retail.sales_1min" 2>/dev/null || echo "0")
    if [[ "${CH_ROWS:-0}" -gt 0 ]]; then
        record "ClickHouse sales_1min" PASS "${CH_ROWS} rows"
    else
        record "ClickHouse sales_1min" WARN "0 rows (Kafka engine consumes on window close — wait 1min)"
    fi
else
    record "ClickHouse data ingestion" FAIL "ClickHouse pod not found"
fi

# ── CHECK 8: Iceberg REST catalog namespaces ──────────────────
echo -e "${B}[8/12]${NC} Checking Iceberg REST catalog..."
# ROOT CAUSE FIX: curl is not in the iceberg-rest-catalog container PATH.
# Query the REST catalog from the Flink JobManager pod (confirmed to have
# python3) using the K8s service DNS name: iceberg-rest-catalog:8181.
# The Flink pod is already communicating with this service for table writes.
ICEBERG_POD=$(get_pod "app=iceberg-rest-catalog")
JM_POD_IC=$(get_pod "component=jobmanager")
if [[ -n "$ICEBERG_POD" && -n "$JM_POD_IC" ]]; then
    NAMESPACES=$(kubectl exec "$JM_POD_IC" -n "${NAMESPACE}" -- \
        python3 -c "
import urllib.request, json, sys
try:
    r = urllib.request.urlopen('http://iceberg-rest-catalog:8181/v1/namespaces', timeout=5)
    print(r.read().decode())
except Exception as e:
    print('{\"namespaces\":[]}')
" 2>/dev/null || echo '{"namespaces":[]}')
    NS_LIST=$(echo "$NAMESPACES" | python3 -c \
        "import sys,json; nss=json.load(sys.stdin).get('namespaces',[]); \
         print(','.join([n[0] if isinstance(n,list) else str(n) for n in nss]))" 2>/dev/null || echo "")
    if echo "$NS_LIST" | grep -q "silver"; then
        # Also report silver row count from Flink IcebergFilesCommitter metrics
        SILVER_ROWS=$(kubectl logs "$(get_pod 'app=retail-analytics,component=taskmanager')" \
            -n "${NAMESPACE}" 2>/dev/null \
            | grep -o 'totalRecords=CounterResult{unit=COUNT, value=[0-9]*}' \
            | grep -v '"value=0"' | tail -1 \
            | grep -o 'value=[0-9]*' | cut -d= -f2 || echo "")
        record "Iceberg namespaces" PASS "${NS_LIST}${SILVER_ROWS:+ (silver ~${SILVER_ROWS} records)}"
    elif echo "$NS_LIST" | grep -q "bronze\|gold"; then
        record "Iceberg namespaces" WARN "partial: ${NS_LIST} (Flink still initializing)"
    else
        record "Iceberg namespaces" WARN "empty — Flink job hasn't created tables yet"
    fi
    # ── CHECK 8b: Gold daily window explanation ────────────────
    # gold.daily_store_metrics uses TUMBLE(INTERVAL '1' DAY) — Flink only emits
    # when the watermark crosses midnight. This is expected on day-1 of deployment.
    # The 1-min window (ClickHouse) fires every minute; daily fires once per day.
    record "Iceberg gold table" WARN "daily_store_metrics uses 1-day tumbling window — will emit at midnight (expected on day 1)"
else
    record "Iceberg REST catalog" FAIL "iceberg pod or flink jobmanager pod not found"
fi

# ── CHECK 9: Trino can query Iceberg ─────────────────────────
echo -e "${B}[9/12]${NC} Checking Trino → Iceberg connectivity..."
TRINO_POD=$(get_pod "app=trino")
if [[ -n "$TRINO_POD" ]]; then
    TRINO_HEALTH=$(kubectl exec "$TRINO_POD" -n "${NAMESPACE}" -- \
        curl -sf http://localhost:8080/v1/info 2>/dev/null || echo "{}")
    TRINO_STARTING=$(echo "$TRINO_HEALTH" | python3 -c \
        "import sys,json; print(json.load(sys.stdin).get('starting','true'))" 2>/dev/null || echo "true")
    if [[ "$TRINO_STARTING" == "False" || "$TRINO_STARTING" == "false" ]]; then
        record "Trino coordinator" PASS "ready (starting=false)"
    else
        record "Trino coordinator" WARN "still starting (run ad-hoc query once startup completes)"
    fi
else
    record "Trino coordinator" WARN "pod not found (optional — deploy with step 10)"
fi

# ── CHECK 10: Consumer lag ────────────────────────────────────
echo -e "${B}[10/12]${NC} Checking Flink consumer lag..."
if [[ -n "${KAFKA_POD:-}" ]]; then
    # The DataStream KafkaSource registers consumer groups asynchronously.
    # Under StatementSet execution the group name may be prefixed or suffixed.
    # List ALL groups and find any that contain "flink" — don't hardcode the exact name.
    ALL_GROUPS=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
        bash -c "/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
            --list 2>/dev/null" \
        2>/dev/null | tr -d '\r' | grep -i "flink" || true)

    if [[ -z "$ALL_GROUPS" ]]; then
        # No flink group registered yet. Cross-check: ClickHouse having rows proves
        # Flink IS consuming (retail.agg.sales-1min topic is active). Flag as WARN.
        CH_POD=$(get_pod "app=clickhouse")
        CH_ROWS="0"
        [[ -n "$CH_POD" ]] && CH_ROWS=$(kubectl exec "$CH_POD" -n "${NAMESPACE}" -- \
            clickhouse-client --query "SELECT count() FROM retail.sales_1min" 2>/dev/null \
            | tr -d '[:space:]' || echo "0")
        if [[ "${CH_ROWS:-0}" -gt 0 ]]; then
            record "Flink consumer lag" WARN "consumer group not listed yet, but ClickHouse has ${CH_ROWS} rows — Flink is consuming"
        else
            record "Flink consumer lag" WARN "no Flink consumer group registered yet (still initializing)"
        fi
    else
        # Found at least one flink group — check lag on CDC topics
        FLINK_GROUP=$(echo "$ALL_GROUPS" | head -1 | tr -d '[:space:]')
        FLINK_LAG=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
            bash -c "/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
                --group '${FLINK_GROUP}' --describe 2>/dev/null \
                | awk 'NR>1 && \$6~/^[0-9]+\$/ {sum+=\$6} END{print sum+0}'" \
            2>/dev/null | tr -d '[:space:]')
        FLINK_LAG="${FLINK_LAG:-0}"
        if [[ "$FLINK_LAG" -eq 0 ]]; then
            record "Flink consumer lag (${FLINK_GROUP})" PASS "lag=0 (fully caught up)"
        elif [[ "$FLINK_LAG" -lt 50000 ]]; then
            record "Flink consumer lag (${FLINK_GROUP})" WARN "lag=${FLINK_LAG} (catching up)"
        else
            record "Flink consumer lag (${FLINK_GROUP})" FAIL "lag=${FLINK_LAG} (> 50,000 — Flink falling behind)"
        fi
    fi
fi


# ── CHECK 11: Backfill validation (Lambda or Kappa) ───────────
echo -e "${B}[11/12]${NC} Checking backfill (mode: ${BACKFILL_MODE})..."

if [[ "$BACKFILL_MODE" == "kappa" ]]; then
    # ── Kappa check: Flink RUNNING + all CDC consumer groups lag ≈ 0 ──────────
    # In Kappa mode there is no Spark CronJob. Success is defined as:
    #   (a) Flink job RUNNING (already checked in check 5 — validate again here
    #       to be explicit in the backfill context)
    #   (b) Total lag across all four CDC consumer groups is < 1000
    #       (accounts for live events arriving during the check window)
    JM_POD_K=$(kubectl get pod -l component=jobmanager -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

    if [[ -z "$JM_POD_K" ]]; then
        record "Kappa replay — Flink" FAIL "JobManager pod not found"
    else
        KAPPA_RUNNING=$(kubectl exec "$JM_POD_K" -n "${NAMESPACE}" -- \
            curl -sf http://localhost:8081/jobs 2>/dev/null | \
            python3 -c "import sys,json; jobs=json.load(sys.stdin).get('jobs',[]); \
                        print(any(j.get('status')=='RUNNING' for j in jobs))" \
            2>/dev/null || echo "False")
        if [[ "$KAPPA_RUNNING" != "True" ]]; then
            record "Kappa replay — Flink job" FAIL "job not RUNNING (check 5 may have timed out)"
        else
            # Sum lag across all four CDC consumer groups
            if [[ -n "${KAFKA_POD:-}" ]]; then
                TOTAL_LAG=0
                LAG_DETAIL=""
                for _cg in "flink-orders-cdc" "flink-items-cdc" "flink-products-cdc" "flink-stores-cdc"; do
                    _lag=$(kubectl exec "$KAFKA_POD" -n "${NAMESPACE}" -- \
                        bash -c "/opt/kafka/bin/kafka-consumer-groups.sh \
                            --bootstrap-server localhost:9092 \
                            --group '${_cg}' --describe 2>/dev/null \
                            | awk 'NR>1 && \$6~/^[0-9]+\$/ {sum+=\$6} END{print sum+0}'" \
                        2>/dev/null | tr -d '[:space:]' || echo "0")
                    _lag="${_lag:-0}"
                    TOTAL_LAG=$(( TOTAL_LAG + _lag ))
                    LAG_DETAIL="${LAG_DETAIL} ${_cg##flink-}=${_lag}"
                done
                if [[ "$TOTAL_LAG" -lt 1000 ]]; then
                    record "Kappa replay — CDC lag" PASS \
                        "total_lag=${TOTAL_LAG} — Flink caught up |${LAG_DETAIL}"
                elif [[ "$TOTAL_LAG" -lt 50000 ]]; then
                    record "Kappa replay — CDC lag" WARN \
                        "total_lag=${TOTAL_LAG} — still catching up (re-run check in a few minutes)"
                else
                    record "Kappa replay — CDC lag" FAIL \
                        "total_lag=${TOTAL_LAG} — replay may have stalled"
                fi
            else
                record "Kappa replay — CDC lag" WARN "Kafka pod not found — cannot check lag"
            fi
        fi
    fi

else
    # ── Lambda check: Spark CronJob registered + last run succeeded ───────────
    CRONJOB_NAME="spark-backfill-nightly"
    CJ=$(kubectl get cronjob "${CRONJOB_NAME}" -n "${NAMESPACE}" \
        --no-headers -o custom-columns=":metadata.name" 2>/dev/null || echo "")
    if [[ -z "$CJ" ]]; then
        record "Spark CronJob registered" FAIL \
            "cronjob '${CRONJOB_NAME}' not found — run step-12 with --lambda"
    else
        ACTIVE=$(kubectl get cronjob "${CRONJOB_NAME}" -n "${NAMESPACE}" \
            -o jsonpath='{.status.active}' 2>/dev/null || echo "")
        LAST_JOB=$(kubectl get jobs -n "${NAMESPACE}" \
            --sort-by='.metadata.creationTimestamp' \
            -o jsonpath='{range .items[*]}{.metadata.name}{" "}{range .status.conditions[*]}{.type}={.status} {end}{"\n"}{end}' \
            2>/dev/null | grep -E "spark-backfill" | tail -1 || echo "")

        if echo "$LAST_JOB" | grep -q "Complete=True"; then
            record "Spark CronJob" PASS \
                "registered | last run: succeeded | next: 02:00 UTC"
        elif echo "$LAST_JOB" | grep -q "Failed=True"; then
            record "Spark CronJob" FAIL \
                "last job run FAILED — check: kubectl logs -n ${NAMESPACE} -l app=spark-backfill"
        elif [[ -n "$ACTIVE" ]]; then
            record "Spark CronJob" WARN "job currently running (active) — allow up to 10 min"
        else
            record "Spark CronJob" WARN "registered but no completed run found yet"
        fi
    fi
fi

# ── CHECK 12: Iceberg silver + gold have rows ─────────────────
echo -e "${B}[12/12]${NC} Checking Iceberg table row counts via Trino..."
TRINO_POD2=$(get_pod "app=trino")
if [[ -z "$TRINO_POD2" ]]; then
    record "Iceberg row counts" WARN "Trino pod not found — cannot verify"
else
    TRINO_READY=$(kubectl get pod "${TRINO_POD2}" -n "${NAMESPACE}" \
        -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || echo "False")
    if [[ "$TRINO_READY" != "True" ]]; then
        record "Iceberg row counts" WARN "Trino pod not Ready yet — retry after startup"
    else
        SILVER_ROWS=$(kubectl exec "${TRINO_POD2}" -n "${NAMESPACE}" -- \
            trino --server http://localhost:8080 \
                  --execute "SELECT COUNT(*) FROM iceberg.silver.sales_enriched" \
                  --output-format TSV 2>/dev/null | tail -1 | tr -d '[:space:]' || echo "0")
        GOLD_ROWS=$(kubectl exec "${TRINO_POD2}" -n "${NAMESPACE}" -- \
            trino --server http://localhost:8080 \
                  --execute "SELECT COUNT(*) FROM iceberg.gold.daily_store_metrics" \
                  --output-format TSV 2>/dev/null | tail -1 | tr -d '[:space:]' || echo "0")

        SILVER_ROWS="${SILVER_ROWS:-0}"
        GOLD_ROWS="${GOLD_ROWS:-0}"

        # Label the source differently per architecture
        if [[ "$BACKFILL_MODE" == "kappa" ]]; then
            SILVER_SOURCE="Flink replay"
        else
            SILVER_SOURCE="Spark + Flink"
        fi

        if [[ "${SILVER_ROWS}" =~ ^[0-9]+$ && "${SILVER_ROWS}" -gt 0 ]] && \
           [[ "${GOLD_ROWS}"   =~ ^[0-9]+$ && "${GOLD_ROWS}"   -gt 0 ]]; then
            record "Iceberg silver.sales_enriched" PASS \
                "${SILVER_ROWS} rows (${SILVER_SOURCE})"
            record "Iceberg gold.daily_store_metrics" PASS "${GOLD_ROWS} rows"
        elif [[ "${SILVER_ROWS}" =~ ^[0-9]+$ && "${SILVER_ROWS}" -gt 0 ]]; then
            record "Iceberg silver.sales_enriched" PASS "${SILVER_ROWS} rows (${SILVER_SOURCE})"
            record "Iceberg gold.daily_store_metrics" WARN \
                "${GOLD_ROWS} rows — backfill may still be running or awaiting midnight window"
        else
            record "Iceberg silver + gold tables" WARN \
                "0 rows — step-12 backfill may not have completed yet"
        fi
    fi
fi

# ── Print results ─────────────────────────────────────────────
print_results

# Exit 1 only if core pipeline checks failed.
# Trino/Superset/generator are optional dashboard components —
# their absence is reported but does not fail the validation.
if [[ $FAIL -gt 0 ]]; then
    echo -e "  ${R}Pipeline validation FAILED — ${FAIL} critical check(s) failed.${NC}"
    echo -e "  Fix the failures above, then re-run: ./startup.sh --from 13"
    exit 1
else
    echo -e "  ${G}Core pipeline validation PASSED.${NC}"
    [[ $WARN_COUNT -gt 0 ]] && echo -e "  ${Y}${WARN_COUNT} warning(s) — see above for details.${NC}"
    exit 0
fi