#!/usr/bin/env bash
# step-02-preflight-checks.sh
# Same checks as fraud-detection-pipeline + additional Postgres/CDC ports.
set -euo pipefail

R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'; NC='\033[0m'
log_info() { echo -e "${B}[INFO]${NC}  $*"; }
log_ok()   { echo -e "${G}[OK]${NC}    $*"; }
log_warn() { echo -e "${Y}[WARN]${NC}  $*"; }
log_err()  { echo -e "${R}[ERR]${NC}   $*"; }

PASS=0; WARN=0; FAIL=0
check() {
    case "$2" in
        ok)   log_ok   "$1 — $3"; PASS=$((PASS+1)) ;;
        warn) log_warn "$1 — $3"; WARN=$((WARN+1)) ;;
        fail) log_err  "$1 — $3"; FAIL=$((FAIL+1)) ;;
    esac
}

docker info &>/dev/null 2>&1 && check "Docker daemon" ok "running" || check "Docker daemon" fail "NOT running"

# RAM check
ram_gb=0
[[ "$(uname -s)" == "Darwin" ]] \
    && ram_gb=$(sysctl -n hw.memsize 2>/dev/null | awk '{printf "%d", $1/1073741824}') \
    || ram_gb=$(awk '/MemAvailable/ {printf "%d", $2/1048576}' /proc/meminfo 2>/dev/null)
[[ ${ram_gb:-0} -ge 12 ]] && check "RAM" ok "${ram_gb} GB" \
|| [[ ${ram_gb:-0} -ge 10 ]] && check "RAM" warn "${ram_gb} GB (12 GB recommended — retail pipeline has more components)" \
|| check "RAM" fail "${ram_gb} GB (< 10 GB — Postgres+Kafka+Flink+ClickHouse+Superset requires ≥12 GB)"

# Disk check
disk_gb=$(df -k "$HOME" 2>/dev/null | awk 'NR==2 {printf "%d", $4/1048576}')
[[ ${disk_gb:-0} -ge 30 ]] && check "Free disk" ok "${disk_gb} GB" \
|| [[ ${disk_gb:-0} -ge 20 ]] && check "Free disk" warn "${disk_gb} GB (30 GB recommended)" \
|| check "Free disk" fail "${disk_gb} GB (< 20 GB)"

# Required ports
PORTS=(8080 8081 8082 8083 8084 8088 8123 9000 9001 9090 3000 5432)
NAMES=("Kafka UI" "Schema Registry" "Flink UI" "Trino" "Kafka Connect" "Superset" "ClickHouse HTTP" "MinIO S3" "MinIO Console" "Prometheus" "Grafana" "Postgres")
for i in "${!PORTS[@]}"; do
    p="${PORTS[$i]}"
    if lsof -i ":${p}" &>/dev/null 2>&1; then
        check "Port ${p} (${NAMES[$i]})" warn "in use — may conflict"
    else
        check "Port ${p} (${NAMES[$i]})" ok "free"
    fi
done

# Internet
curl -sf --max-time 8 https://registry-1.docker.io/v2/ &>/dev/null \
    && check "Docker Hub" ok "reachable" || check "Docker Hub" warn "unreachable"

echo ""
log_info "Results: ${PASS} passed, ${WARN} warnings, ${FAIL} failed."
[[ $FAIL -gt 0 ]] && { log_err "Pre-flight FAILED."; exit 1; }
[[ $WARN -gt 0 ]] && log_warn "Warnings present — proceeding." || log_ok "All checks passed."
