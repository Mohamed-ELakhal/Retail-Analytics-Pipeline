#!/usr/bin/env bash
# step-08-build-images.sh
# Builds flink-jobs, generator, and spark-backfill images and loads into kind cluster.
# Same load strategy as fraud-detection step-07:
#   - Sequential loads to worker nodes only (not control-plane)
#   - timeout 300s per node to detect stalls
#   - Check ALL worker nodes (not just first)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CLUSTER_NAME="fraud-detection"

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[SKIP]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

IMAGES=(
    "retail-analytics/flink-jobs:latest:${ROOT_DIR}/flink-jobs"
    "retail-analytics/generator:latest:${ROOT_DIR}/data-generator"
    "retail-analytics/spark-backfill:latest:${ROOT_DIR}/spark-jobs"
)

image_loaded_on_all_workers() {
    local image="$1"
    local workers
    workers=$(kind get nodes --name "${CLUSTER_NAME}" 2>/dev/null | grep worker)
    [[ -z "$workers" ]] && return 1
    while IFS= read -r node; do
        docker exec "${node}" ctr -n k8s.io images ls 2>/dev/null \
            | grep -q "${image}" || return 1
    done <<< "$workers"
    return 0
}

WORKERS=$(kind get nodes --name "${CLUSTER_NAME}" 2>/dev/null \
    | grep worker | tr '\n' ',' | sed 's/,$//')
[[ -z "$WORKERS" ]] && { log_err "No worker nodes found."; exit 1; }
IFS=',' read -ra NODE_ARR <<< "$WORKERS"

for entry in "${IMAGES[@]}"; do
    image="${entry%%:*}"                         # e.g. retail-analytics/flink-jobs:latest
    # image has two colons: name:tag:path — split carefully
    rest="${entry#*:}"                           # flink-jobs:latest:${ROOT_DIR}/flink-jobs
    tag="${rest%%:*}"                            # latest
    context="${rest#*:}"                         # ${ROOT_DIR}/flink-jobs
    full_image="${image}:${tag}"

    if image_loaded_on_all_workers "${image}"; then
        log_warn "${full_image} already loaded in all workers — skipping."
        continue
    fi

    log_info "Building ${full_image}..."
    [[ "${image}" == *"flink-jobs"* ]] && \
        log_info "  (First flink-jobs build ~10–15 min — downloads Flink connector JARs)"
    docker rmi "${full_image}" 2>/dev/null || true
    docker build --no-cache \
        -t "${full_image}" \
        "${context}" \
        --progress=plain 2>&1 | tail -15
    log_ok "${full_image} built."

    log_info "Loading ${full_image} into workers: ${WORKERS}"
    for node in "${NODE_ARR[@]}"; do
        log_info "  → ${full_image} → ${node}..."
        timeout 300 kind load docker-image "${full_image}" \
            --name "${CLUSTER_NAME}" --nodes "${node}" \
            || { log_err "Load of ${full_image} into ${node} timed out."; exit 1; }
        log_ok "  Loaded into ${node}."
    done
done

log_info "Verifying image presence on all workers..."
for node in "${NODE_ARR[@]}"; do
    count=$(docker exec "${node}" ctr -n k8s.io images ls 2>/dev/null \
        | grep "retail-analytics" | wc -l | tr -d ' ')
    log_ok "  ${node}: ${count} retail-analytics image(s)"
done