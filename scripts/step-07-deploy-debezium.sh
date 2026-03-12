#!/usr/bin/env bash
# step-07-deploy-debezium.sh
# Registers the Debezium Postgres CDC connector via the Kafka Connect REST API.
#
# WHY REST API (not a CRD):
#   Debezium connectors are managed as runtime configurations via the
#   Kafka Connect REST API — not as Kubernetes resources. Kafka Connect
#   stores connector configs in its internal topics (_connect-configs).
#   This is idempotent: PUT /connectors/<name>/config upserts the connector.
#
# CONNECTOR CONFIGURATION:
#   - plugin.name=pgoutput    — native Postgres logical replication (no decoderbufs)
#   - publication.name        — Debezium reads from the publication created in init.sql
#   - slot.name               — persistent replication slot (WAL retained until consumed)
#   - table.include.list      — only capture the 5 retail tables
#   - transforms              — flatten nested Debezium envelope for simpler Flink parsing
#   - heartbeat.interval.ms   — keeps replication slot active during quiet periods
#                               (prevents WAL accumulation when no changes occur)

set -euo pipefail

NAMESPACE="retail-analytics"
CONNECT_URL="http://localhost:8084"   # NodePort 30083 → 8084 on host

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

connector_exists() {
    local name="$1"
    curl -sf --max-time 5 "${CONNECT_URL}/connectors/${name}" &>/dev/null
}

connector_running() {
    local name="$1"
    local state
    state=$(curl -sf --max-time 5 \
        "${CONNECT_URL}/connectors/${name}/status" 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); \
          print(d.get('connector',{}).get('state','UNKNOWN'))" 2>/dev/null)
    [[ "$state" == "RUNNING" ]]
}

any_task_failed() {
    local name="$1"
    curl -sf --max-time 5 \
        "${CONNECT_URL}/connectors/${name}/status" 2>/dev/null \
        | python3 -c "
import sys, json
d = json.load(sys.stdin)
failed = [t for t in d.get('tasks', []) if t.get('state') == 'FAILED']
print('yes' if failed else 'no')
" 2>/dev/null
}

# ── Wait for Connect REST API to be reachable from host ─────────
log_info "Waiting for Kafka Connect REST API at ${CONNECT_URL}..."
for i in $(seq 1 24); do
    curl -sf --max-time 5 "${CONNECT_URL}/connectors" &>/dev/null && break
    log_info "  Connect not reachable yet (attempt ${i}/24) — waiting 5s..."
    sleep 5
done
curl -sf --max-time 5 "${CONNECT_URL}/connectors" &>/dev/null \
    || { log_err "Kafka Connect REST API not reachable at ${CONNECT_URL}"; exit 1; }
log_ok "Kafka Connect REST API reachable."

# ── Check if connector already running ───────────────────────
if connector_running "retail-postgres-cdc"; then
    FAILED=$(any_task_failed "retail-postgres-cdc")
    if [[ "$FAILED" == "no" ]]; then
        log_warn "Connector 'retail-postgres-cdc' already RUNNING with all tasks healthy — skipping."
        exit 0
    fi
    log_info "Connector is RUNNING but has FAILED tasks — forcing config update and task restart..."
fi

# ── Register / update the Debezium Postgres connector ────────
log_info "Registering Debezium Postgres CDC connector..."

POSTGRES_HOST="postgres.retail-analytics"
POSTGRES_PORT="5432"
POSTGRES_DB="retail_db"

# Use Python to build and POST the connector JSON.
# Regex capture groups ($1) and backslash-dot cannot be safely expressed
# in bash heredocs or inline -d strings without corruption.
RESPONSE=$(python3 -c "
import json, urllib.request, urllib.error
config = {
    'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
    'database.hostname': 'postgres.retail-analytics',
    'database.port': '5432',
    'database.user': 'debezium_user',
    'database.password': 'debezium_pass',
    'database.dbname': 'retail_db',
    'database.server.name': 'retail',
    'plugin.name': 'pgoutput',
    'publication.name': 'debezium_pub',
    'slot.name': 'debezium_retail_slot',
    'table.include.list': 'public.orders,public.order_items,public.products,public.stores,public.customers',
    'topic.prefix': 'retail.postgres',
    'key.converter': 'org.apache.kafka.connect.json.JsonConverter',
    'key.converter.schemas.enable': 'false',
    'value.converter': 'org.apache.kafka.connect.json.JsonConverter',
    'value.converter.schemas.enable': 'false',
    'heartbeat.interval.ms': '0',   # 0 = disabled; generator keeps Postgres busy so no need
    'snapshot.mode': 'initial',
    'slot.drop.on.stop': 'false',
    'publication.autocreate.mode': 'disabled',
    'decimal.handling.mode': 'double',
    'time.precision.mode': 'connect',
    'tombstones.on.delete': 'true',
    'max.batch.size': '1024',
    'max.queue.size': '8192',
    'poll.interval.ms': '500',
    'transforms': 'dropSchema,addSuffix',
    'transforms.dropSchema.type': 'org.apache.kafka.connect.transforms.RegexRouter',
    'transforms.dropSchema.regex': r'retail\.postgres\.public\.(.+)',
    'transforms.dropSchema.replacement': 'retail.postgres.\$1',
    'transforms.addSuffix.type': 'org.apache.kafka.connect.transforms.RegexRouter',
    'transforms.addSuffix.regex': r'(retail\.postgres\..+)',
    'transforms.addSuffix.replacement': '\$1.cdc',
}
payload = json.dumps(config).encode()
req = urllib.request.Request(
    'http://localhost:8084/connectors/retail-postgres-cdc/config',
    data=payload, method='PUT',
    headers={'Content-Type': 'application/json'},
)
try:
    with urllib.request.urlopen(req, timeout=30) as r: print(r.read().decode())
except urllib.error.HTTPError as e: print(e.read().decode())
except Exception as e: print(json.dumps({'message': str(e)}))
")


if [[ -z "$RESPONSE" ]]; then
    log_err "Failed to register connector — empty response (network/timeout)."
    CONNECT_POD=$(kubectl get pod -l app=kafka-connect -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    kubectl logs "${CONNECT_POD}" -n "${NAMESPACE}" --tail=30 2>/dev/null || true
    exit 1
fi

# Check if response is an error object (Connect returns {"error_code":..., "message":...} on failure)
ERROR_MSG=$(echo "$RESPONSE" | python3 -c \
    "import sys,json; d=json.load(sys.stdin); print(d.get('message',''))" 2>/dev/null || echo "")
if [[ -n "$ERROR_MSG" ]]; then
    log_err "Connector registration rejected by Connect:"
    echo "$RESPONSE" | python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin),indent=2))" 2>/dev/null || echo "$RESPONSE"
    CONNECT_POD=$(kubectl get pod -l app=kafka-connect -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    log_info "Last 30 lines of Connect logs:"
    kubectl logs "${CONNECT_POD}" -n "${NAMESPACE}" --tail=30 2>/dev/null || true
    exit 1
fi
log_ok "Connector config submitted."

# ── Wait for connector to reach RUNNING state ─────────────────
log_info "Waiting for connector to start (initial snapshot may take 30–60s)..."
for i in $(seq 1 24); do
    if connector_running "retail-postgres-cdc"; then
        log_ok "Connector 'retail-postgres-cdc' is RUNNING."
        break
    fi
    STATE=$(curl -sf --max-time 5 \
        "${CONNECT_URL}/connectors/retail-postgres-cdc/status" 2>/dev/null \
        | python3 -c "import sys,json; d=json.load(sys.stdin); \
          print(d.get('connector',{}).get('state','UNKNOWN'))" 2>/dev/null || echo "UNKNOWN")
    log_info "  State: ${STATE} (attempt ${i}/24) — waiting 5s..."
    sleep 5
done

connector_running "retail-postgres-cdc" \
    || { log_err "Connector did not reach RUNNING state."; exit 1; }

# ── Restart any failed tasks ──────────────────────────────────
# Connect doesn't auto-restart tasks on config PUT — must explicitly restart.
sleep 3
FAILED_TASKS=$(curl -sf --max-time 5 \
    "${CONNECT_URL}/connectors/retail-postgres-cdc/status" 2>/dev/null \
    | python3 -c "
import sys, json
d = json.load(sys.stdin)
print(' '.join(str(t['id']) for t in d.get('tasks',[]) if t.get('state')=='FAILED'))
" 2>/dev/null || echo "")
if [[ -n "$FAILED_TASKS" ]]; then
    log_info "Restarting failed task(s): ${FAILED_TASKS}"
    for tid in $FAILED_TASKS; do
        curl -sf --max-time 10 -X POST             "${CONNECT_URL}/connectors/retail-postgres-cdc/tasks/${tid}/restart" &>/dev/null || true
    done
    sleep 5
fi

# ── Print task status ─────────────────────────────────────────
log_info "Connector task status:"
curl -sf --max-time 5 \
    "${CONNECT_URL}/connectors/retail-postgres-cdc/status" 2>/dev/null \
    | python3 -c "
import sys, json
d = json.load(sys.stdin)
for task in d.get('tasks', []):
    print(f\"  Task {task['id']}: {task['state']}\")
" 2>/dev/null || true

log_ok "Debezium CDC connector deployed."
log_info "  Connector: retail-postgres-cdc"
log_info "  Tables:    orders, order_items, products, stores, customers"
log_info "  Topics:    retail.postgres.<table>.cdc"
log_info "  Snapshot:  initial (captures all existing rows first)"