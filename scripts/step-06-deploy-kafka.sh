#!/usr/bin/env bash
# step-06-deploy-kafka.sh
# Deploys Kafka (KRaft), Schema Registry, Kafka UI, and Kafka Connect.
# Same pattern as fraud-detection step-06 with additional Connect component.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="retail-analytics"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

kafka_ready() {
    kubectl get kafka retail-kafka -n "${NAMESPACE}" \
        -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null \
        | grep -q "True"
}

connect_ready() {
    local avail
    avail=$(kubectl get deployment kafka-connect -n "${NAMESPACE}" \
        -o jsonpath='{.status.availableReplicas}' 2>/dev/null)
    [[ "${avail:-0}" -ge 1 ]]
}

schema_registry_ready() {
    local sr_pod
    sr_pod=$(kubectl get pod -l app=schema-registry -n "${NAMESPACE}" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    [[ -z "$sr_pod" ]] && return 1
    kubectl exec "${sr_pod}" -n "${NAMESPACE}" -- \
        curl -sf --max-time 5 http://localhost:8081/subjects &>/dev/null
}

step_fully_done() {
    kafka_ready || return 1
    local topics
    topics=$(kubectl get kafkatopics -n "${NAMESPACE}" --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ "${topics:-0}" -ge 8 ]] || return 1
    schema_registry_ready || return 1
    connect_ready || return 1
}

if step_fully_done; then
    log_warn "Kafka + Schema Registry + Connect all ready — skipping."
    exit 0
fi

log_info "Deploying KafkaNodePool + Kafka CRDs (KRaft mode)..."
kubectl apply -f "${ROOT_DIR}/k8s/03-kafka/kafka-cluster.yaml"

log_info "Waiting for Kafka cluster Ready (KRaft init, ~3–5 minutes)..."
kubectl wait kafka/retail-kafka --for=condition=Ready \
    -n "${NAMESPACE}" --timeout=360s
log_ok "Kafka cluster Ready."

log_info "Waiting for entity operator..."
kubectl wait --for=condition=available deployment/retail-kafka-entity-operator \
    -n "${NAMESPACE}" --timeout=180s 2>/dev/null \
    && log_ok "Entity operator ready." \
    || log_warn "Entity operator slow — continuing."

log_info "Deploying topics + Schema Registry + Kafka UI + Kafka Connect..."
kubectl apply -f "${ROOT_DIR}/k8s/03-kafka/kafka-topics.yaml"
kubectl apply -f "${ROOT_DIR}/k8s/03-kafka/kafka-connect.yaml"

log_info "Waiting for Schema Registry..."
kubectl wait --for=condition=available deployment/schema-registry \
    -n "${NAMESPACE}" --timeout=120s

SR_POD=$(kubectl get pod -l app=schema-registry -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
for i in $(seq 1 18); do
    kubectl exec "${SR_POD}" -n "${NAMESPACE}" -- \
        curl -sf --max-time 5 http://localhost:8081/subjects &>/dev/null \
        && { log_ok "Schema Registry /subjects ready."; break; }
    log_info "  Retrying Schema Registry... (${i}/18)"
    sleep 5
done

log_info "Waiting for Kafka Connect (downloads Debezium connectors on first start)..."
kubectl wait --for=condition=available deployment/kafka-connect \
    -n "${NAMESPACE}" --timeout=180s
log_ok "Kafka Connect ready."

BROKER_COUNT=$(kubectl get pod -l strimzi.io/name=retail-kafka-kafka \
    -n "${NAMESPACE}" --no-headers 2>/dev/null | wc -l | tr -d ' ')
TOPIC_COUNT=$(kubectl get kafkatopics -n "${NAMESPACE}" --no-headers 2>/dev/null | wc -l | tr -d ' ')
log_ok "Kafka: ${BROKER_COUNT} brokers, ${TOPIC_COUNT} topics."
log_info "  Kafka UI → http://localhost:8080"
log_info "  Connect REST → http://localhost:8084"