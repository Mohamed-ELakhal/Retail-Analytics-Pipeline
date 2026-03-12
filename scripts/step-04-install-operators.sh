#!/usr/bin/env bash
# step-04-install-operators.sh
# Installs Strimzi, Flink Kubernetes Operator, and MinIO Operator.
# Same logic as fraud-detection-pipeline step-04 — operators are cluster-scoped
# and can be shared between projects running in different namespaces.
set -euo pipefail

NAMESPACE="retail-analytics"
STRIMZI_VERSION="0.41.0"
FLINK_OPERATOR_VERSION="1.8.0"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

# ── 1. Strimzi ──────────────────────────────────────────────────
strimzi_ready() {
    kubectl get deployment strimzi-cluster-operator -n "${NAMESPACE}" \
        -o jsonpath='{.status.readyReplicas}' 2>/dev/null | grep -q "^1$"
}

if strimzi_ready; then
    log_warn "Strimzi already running — skipping."
else
    # Clean stale RBAC
    kubectl get clusterrolebinding -o name 2>/dev/null | grep strimzi \
        | xargs kubectl delete --ignore-not-found=true 2>/dev/null || true
    kubectl get clusterrole -o name 2>/dev/null | grep strimzi \
        | xargs kubectl delete --ignore-not-found=true 2>/dev/null || true

    # Remove stale deployment to avoid field manager conflicts
    kubectl delete deployment strimzi-cluster-operator -n "${NAMESPACE}" \
        --ignore-not-found=true 2>/dev/null || true

    MANIFEST="/tmp/strimzi-${STRIMZI_VERSION}.yaml"
    curl -fsSL --max-time 60 -o "${MANIFEST}" \
        "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml"

    sed "s/namespace: myproject/namespace: ${NAMESPACE}/g" "${MANIFEST}" \
        | kubectl apply -f - -n "${NAMESPACE}"

    # Lease RBAC (not in default manifest)
    kubectl apply -f - <<YAML
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: strimzi-lease-operator
  namespace: ${NAMESPACE}
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get","list","watch","create","update","patch","delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: strimzi-lease-operator
  namespace: ${NAMESPACE}
subjects:
  - kind: ServiceAccount
    name: strimzi-cluster-operator
    namespace: ${NAMESPACE}
roleRef:
  kind: Role
  name: strimzi-lease-operator
  apiGroup: rbac.authorization.k8s.io
YAML

    # Enable KRaft gate (KafkaNodePools is stable in 0.41 — not listed as gate)
    kubectl set env deployment/strimzi-cluster-operator -n "${NAMESPACE}" \
        STRIMZI_FEATURE_GATES="+UseKRaft"

    kubectl rollout status deployment/strimzi-cluster-operator \
        -n "${NAMESPACE}" --timeout=180s

    # Raise memory to 512Mi — 384Mi default causes GC probe failures
    kubectl patch deployment strimzi-cluster-operator -n "${NAMESPACE}" \
        --type=json \
        -p='[{"op":"replace","path":"/spec/template/spec/containers/0/resources/limits/memory","value":"512Mi"},
             {"op":"replace","path":"/spec/template/spec/containers/0/resources/requests/memory","value":"512Mi"}]' \
        && log_ok "Strimzi memory patched to 512Mi." || log_warn "Memory patch skipped."

    sleep 45
    log_ok "Strimzi operator ready."
fi

# ── 2. Flink Operator ───────────────────────────────────────────
flink_op_ready() {
    kubectl get deployment flink-kubernetes-operator -n "${NAMESPACE}" \
        -o jsonpath='{.status.readyReplicas}' 2>/dev/null | grep -q "^1$"
}

if flink_op_ready; then
    log_warn "Flink operator already running — skipping."
else
    ALIAS="flink-op-repo-${FLINK_OPERATOR_VERSION}"
    helm repo add "${ALIAS}" \
        "https://archive.apache.org/dist/flink/flink-kubernetes-operator-${FLINK_OPERATOR_VERSION}/" \
        --force-update
    helm repo update "${ALIAS}"

    helm upgrade --install flink-kubernetes-operator \
        "${ALIAS}/flink-kubernetes-operator" \
        --namespace "${NAMESPACE}" \
        --set webhook.create=false \
        --set "operatorPod.resources.requests.memory=512Mi" \
        --set "operatorPod.resources.limits.memory=512Mi" \
        --set "operatorPod.resources.requests.cpu=250m" \
        --set "operatorPod.resources.limits.cpu=1" \
        --wait --timeout 5m

    kubectl wait --for=condition=ready pod \
        -l app.kubernetes.io/name=flink-kubernetes-operator \
        -n "${NAMESPACE}" --timeout=120s
    log_ok "Flink operator ready."
fi

# ── 3. MinIO Operator ───────────────────────────────────────────
minio_op_ready() {
    kubectl get deployment minio-operator -n minio-operator \
        -o jsonpath='{.status.readyReplicas}' 2>/dev/null | grep -q "^1$"
}

if minio_op_ready; then
    log_warn "MinIO operator already running — skipping."
else
    helm repo add minio-operator https://operator.min.io/ --force-update 2>/dev/null
    helm upgrade --install minio-operator minio-operator/operator \
        --namespace minio-operator --create-namespace --wait --timeout 5m
    kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=operator \
        -n minio-operator --timeout=120s
    log_ok "MinIO operator ready."
fi

log_ok "All operators installed."
