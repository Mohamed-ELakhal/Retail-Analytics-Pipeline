#!/usr/bin/env bash
# startup.sh — Retail Analytics Pipeline — One-command orchestrator
#
# Runs all 13 deployment steps in order. Each step is idempotent —
# re-running startup.sh after a partial failure resumes from where it left off.
#
# Usage:
#   ./startup.sh                     # full deployment
#   ./startup.sh --from 5            # resume from step 5 (alias: --from-step)
#   ./startup.sh --steps 7,8         # run only specified steps
#   ./startup.sh --yes               # non-interactive / CI mode
#   ./startup.sh --retries 5         # more retry attempts per step (default: 3)
#   ./startup.sh --help

set +e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ── ANSI colours ──────────────────────────────────────────────
R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; B='\033[0;34m'
C='\033[0;36m'; W='\033[1;37m'; DIM='\033[2m'; NC='\033[0m'

log_step()  { echo -e "\n${C}══════════════════════════════════════════════════${NC}"; \
              echo -e "${W}  STEP $1: $2${NC}"; \
              echo -e "${C}══════════════════════════════════════════════════${NC}\n"; }
log_ok()    { echo -e "${G}[OK]${NC}    $*"; }
log_err()   { echo -e "${R}[ERR]${NC}   $*"; }
log_info()  { echo -e "${B}[INFO]${NC}  $*"; }
log_warn()  { echo -e "${Y}[WARN]${NC}  $*"; }

# ── Defaults ──────────────────────────────────────────────────
START_STEP=1
ONLY_STEPS=""
AUTO_YES=false
MAX_RETRIES=3
RETRY_DELAY=15
BACKFILL_MODE=""          # "lambda" | "kappa" — set via flag or interactive prompt

# ── Argument parsing ──────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --from-step|--from|-f) START_STEP="$2"; shift 2 ;;
    --steps)               ONLY_STEPS="$2"; shift 2 ;;
    --yes|-y)              AUTO_YES=true;   shift ;;
    --retries)             MAX_RETRIES="$2"; shift 2 ;;
    --lambda)              BACKFILL_MODE="lambda"; shift ;;
    --kappa)               BACKFILL_MODE="kappa";  shift ;;
    --help|-h)
      echo ""
      echo -e "${W}Retail Analytics Pipeline — startup.sh${NC}"
      echo ""
      echo -e "${W}USAGE${NC}"
      echo "  ./startup.sh [OPTIONS]"
      echo ""
      echo -e "${W}OPTIONS${NC}"
      echo "  --from <N>        Resume from step N (alias: --from-step)"
      echo "  --steps <N,M,...> Run only the listed step numbers"
      echo "  --yes             Non-interactive mode — no confirmation prompts"
      echo "  --retries N       Max automatic retries per step (default: ${MAX_RETRIES})"
      echo "  --lambda          Use Lambda architecture for step 12 (Spark batch backfill)"
      echo "  --kappa           Use Kappa architecture for step 12 (Flink topic replay)"
      echo "  --help            Show this message"
      echo ""
      echo -e "${W}BACKFILL ARCHITECTURE (Step 12)${NC}"
      echo "  Lambda  Spark reads from Postgres JDBC and writes to Iceberg via MERGE INTO."
      echo "          Safe, explicit, no Kafka age dependency. Default in --yes mode."
      echo ""
      echo "  Kappa   Resets Flink consumer group offsets to earliest and replays all"
      echo "          CDC events through the same Flink pipeline. Requires events to still"
      echo "          be in Kafka (7-day retention on CDC topics). True single-code-path."
      echo ""
      echo "  If neither flag is given, startup.sh will prompt you interactively."
      echo ""
      echo -e "${W}STEPS${NC}"
      echo "   1  Install prerequisites"
      echo "   2  Pre-flight checks"
      echo "   3  Create kind cluster"
      echo "   4  Install operators"
      echo "   5  Deploy MinIO + Postgres"
      echo "   6  Deploy Kafka + Connect"
      echo "   7  Configure Debezium CDC"
      echo "   8  Build images"
      echo "   9  Deploy Flink"
      echo "  10  Deploy ClickHouse + Superset"
      echo "  11  Deploy monitoring"
      echo "  12  Backfill (Lambda: Spark CronJob  |  Kappa: Flink replay)"
      echo "  13  End-to-end validation"
      echo ""
      echo -e "${W}FAILURE RECOVERY${NC}"
      echo "  When a step fails after ${MAX_RETRIES} automatic retries, an"
      echo "  interactive menu offers:"
      echo "    1) Retry this step (fresh attempt pool)"
      echo "    2) Skip and continue  (may break later steps)"
      echo "    3) Abort and clean up everything deployed so far"
      echo "    4) Abort and keep state (for manual debugging)"
      echo ""
      echo "  In --yes mode, an unrecoverable failure causes immediate abort."
      echo ""
      echo -e "${W}EXAMPLES${NC}"
      echo "  ./startup.sh                    # Full deploy — prompts for Lambda/Kappa"
      echo "  ./startup.sh --lambda           # Full deploy, Lambda backfill"
      echo "  ./startup.sh --kappa            # Full deploy, Kappa replay"
      echo "  ./startup.sh --from 12 --kappa  # Re-run backfill as Kappa only"
      echo "  ./startup.sh --yes --from 3     # Automated deploy (defaults to Lambda)"
      echo ""
      exit 0 ;;
    *) log_err "Unknown arg: $1"; echo "Run with --help for usage."; exit 1 ;;
  esac
done

# ── Step gating ───────────────────────────────────────────────
should_run() {
  local step="$1"
  [[ $step -ge $START_STEP ]] || return 1
  if [[ -n "$ONLY_STEPS" ]]; then
    echo "$ONLY_STEPS" | tr ',' '\n' | grep -q "^${step}$" || return 1
  fi
  return 0
}

# ── Core: run one step with retry + interactive failure handler ─
#
# Reference: fraud-detection startup.sh run_step() pattern.
# Key differences from the old retail version:
#   - Checks exit code of bash script (old version never checked rc)
#   - Retries up to MAX_RETRIES times with RETRY_DELAY sleep between
#   - After all retries exhausted: interactive menu (or abort in --yes mode)
#   - Interactive menu: Retry / Skip / Cleanup+Abort / KeepState+Abort
run_step() {
  local num="$1" name="$2" script="$3"
  local script_path="${SCRIPT_DIR}/scripts/${script}"

  should_run "$num" || { log_info "Skipping step ${num} (${name})"; return 0; }

  if [[ ! -f "$script_path" ]]; then
    log_err "Script not found: ${script_path}"
    return 1
  fi
  chmod +x "$script_path"

  log_step "$num" "$name"

  local attempt=1
  while [[ $attempt -le $MAX_RETRIES ]]; do
    if [[ $attempt -gt 1 ]]; then
      log_warn "Retry ${attempt}/${MAX_RETRIES} — waiting ${RETRY_DELAY}s..."
      sleep "$RETRY_DELAY"
    fi

    bash "$script_path"
    local rc=$?

    if [[ $rc -eq 0 ]]; then
      log_ok "Step ${num} complete: ${name}"
      return 0
    fi

    log_err "Step ${num} exited with code ${rc} (attempt ${attempt}/${MAX_RETRIES})"
    attempt=$((attempt + 1))
  done

  # ── All automatic retries exhausted ──────────────────────────
  if $AUTO_YES; then
    log_err "Step ${num} failed after ${MAX_RETRIES} attempts. Aborting (--yes mode)."
    exit 1
  fi

  # Interactive recovery menu — loops until user makes a valid choice
  while true; do
    echo ""
    echo -e "${R}╔══ Step ${num} FAILED — ${name} ══╗${NC}"
    echo -e "  Failed after ${MAX_RETRIES} automatic retry attempt(s)."
    echo ""
    echo -e "  ${W}1)${NC} Retry this step (fresh attempt pool)"
    echo -e "  ${W}2)${NC} Skip and continue ${R}(not recommended — may break later steps)${NC}"
    echo -e "  ${W}3)${NC} Abort and clean up everything deployed so far"
    echo -e "  ${W}4)${NC} Abort and keep current state (for manual debugging)"
    echo ""
    read -rp "  Choice [1-4]: " choice
    echo ""

    case "$choice" in
      1)
        # Fresh retry pool
        attempt=1
        while [[ $attempt -le $MAX_RETRIES ]]; do
          log_warn "Retry ${attempt}/${MAX_RETRIES}..."
          bash "$script_path"
          local rc=$?
          if [[ $rc -eq 0 ]]; then
            log_ok "Step ${num} complete: ${name}"
            return 0
          fi
          log_err "Step ${num} failed again (attempt ${attempt}/${MAX_RETRIES})"
          attempt=$((attempt + 1))
          [[ $attempt -le $MAX_RETRIES ]] && sleep "$RETRY_DELAY"
        done
        # Still failing — loop back to menu
        log_err "Step ${num} still failing after additional retries."
        ;;
      2)
        log_warn "Skipping step ${num}. Downstream steps may fail."
        read -rp "  Confirm skip? (yes/no): " confirm
        if [[ "$confirm" =~ ^[Yy][Ee][Ss]$ ]]; then
          log_warn "Step ${num} skipped by user choice."
          return 0
        fi
        ;;
      3)
        log_info "Triggering cleanup of resources deployed so far..."
        local cleanup_script="${SCRIPT_DIR}/cleanup.sh"
        if [[ -f "$cleanup_script" ]]; then
          bash "$cleanup_script" --yes
        else
          log_warn "cleanup.sh not found. Clean up manually:"
          log_warn "  kind delete cluster --name fraud-detection"
        fi
        exit 1
        ;;
      4)
        log_warn "Aborting without cleanup. State preserved for debugging."
        log_info "Resume later with: ./startup.sh --from ${num}"
        exit 1
        ;;
      *)
        log_err "Invalid choice. Enter 1, 2, 3, or 4."
        ;;
    esac
  done
}

# ── Architecture choice for step 12 ──────────────────────────
#
# Called once, just before step 12 executes.
# Sets BACKFILL_MODE ("lambda" | "kappa") and writes it to
# /tmp/retail-backfill-mode so step-13 can read it independently.
#
# Priority:
#   1. CLI flag (--lambda / --kappa) — already set in BACKFILL_MODE
#   2. --yes mode with no flag → defaults to "lambda" (no Kafka age dependency)
#   3. Interactive prompt
choose_backfill_mode() {
    # 1. CLI flag already provided — just persist and return
    if [[ -n "$BACKFILL_MODE" ]]; then
        echo "$BACKFILL_MODE" > /tmp/retail-backfill-mode
        log_info "Backfill mode: ${BACKFILL_MODE} (set via CLI flag)"
        return 0
    fi

    # 2. Non-interactive mode — safe default
    if $AUTO_YES; then
        BACKFILL_MODE="lambda"
        echo "$BACKFILL_MODE" > /tmp/retail-backfill-mode
        log_warn "Non-interactive mode (--yes): defaulting to Lambda (Spark backfill)."
        log_warn "Use --kappa explicitly to override."
        return 0
    fi

    # 3. Interactive prompt
    echo ""
    echo -e "${W}╔══════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${W}║  Step 12 — Choose Backfill Architecture                     ║${NC}"
    echo -e "${W}╚══════════════════════════════════════════════════════════════╝${NC}"
    echo ""
    echo -e "  How should historical data be loaded into Iceberg?"
    echo ""
    echo -e "  ${W}1) Lambda${NC} — Spark batch job reads directly from Postgres"
    echo -e "     ${DIM}Spark JDBC → MERGE INTO silver + gold${NC}"
    echo -e "     ${DIM}Safe, explicit, no Kafka age dependency. Recommended for production.${NC}"
    echo ""
    echo -e "  ${W}2) Kappa${NC} — Reset Flink Kafka offsets to earliest and replay all CDC events"
    echo -e "     ${DIM}Resets consumer groups → Flink replays from offset 0 on all CDC topics${NC}"
    echo -e "     ${DIM}Requires events to still be in Kafka (7-day retention window).${NC}"
    echo -e "     ${DIM}Single code path — same Flink job handles both replay and live stream.${NC}"
    echo ""

    while true; do
        read -rp "  Choice [1 = Lambda / 2 = Kappa]: " _arch_choice
        case "$_arch_choice" in
            1|[Ll]ambda) BACKFILL_MODE="lambda"; break ;;
            2|[Kk]appa)  BACKFILL_MODE="kappa";  break ;;
            *) log_err "Enter 1 (Lambda) or 2 (Kappa)." ;;
        esac
    done

    echo "$BACKFILL_MODE" > /tmp/retail-backfill-mode
    echo ""
    if [[ "$BACKFILL_MODE" == "kappa" ]]; then
        log_ok "Architecture: Kappa — Flink will replay from Kafka offset 0"
    else
        log_ok "Architecture: Lambda — Spark will backfill from Postgres"
    fi
    echo ""
}


echo ""
echo -e "${W}╔══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${W}║        Retail Analytics Pipeline — Startup                  ║${NC}"
echo -e "${W}║  Postgres → CDC → Kafka → Flink → Iceberg + ClickHouse      ║${NC}"
echo -e "${W}╚══════════════════════════════════════════════════════════════╝${NC}"
echo ""
log_info "Retries per step:  ${MAX_RETRIES} (change with --retries N)"
log_info "Retry delay:       ${RETRY_DELAY}s"
$AUTO_YES && log_warn "Non-interactive mode (--yes): failures abort immediately."
echo ""

START_TIME=$(date +%s)

# ── Steps ─────────────────────────────────────────────────────
run_step  1 "Install prerequisites"        "step-01-install-prerequisites.sh"
run_step  2 "Pre-flight checks"            "step-02-preflight-checks.sh"
run_step  3 "Create kind cluster"          "step-03-create-cluster.sh"
run_step  4 "Install operators"            "step-04-install-operators.sh"
run_step  5 "Deploy MinIO + Postgres"      "step-05-deploy-storage.sh"
run_step  6 "Deploy Kafka + Connect"       "step-06-deploy-kafka.sh"
run_step  7 "Configure Debezium CDC"       "step-07-deploy-debezium.sh"
run_step  8 "Build images"                "step-08-build-images.sh"
run_step  9 "Deploy Flink"                "step-09-deploy-flink.sh"
run_step 10 "Deploy ClickHouse + Superset" "step-10-deploy-olap.sh"
run_step 11 "Deploy monitoring"            "step-11-deploy-monitoring.sh"

# ── Architecture choice — prompt here so the user decides before step 12 ──
# Only runs if step 12 is in scope (respects --from / --steps / --only).
if should_run 12; then
    choose_backfill_mode
fi

# ── Step 12: route to Lambda or Kappa implementation ──────────
if [[ "${BACKFILL_MODE:-lambda}" == "kappa" ]]; then
    run_step 12 "Flink Kappa replay (offset reset → reprocess)" "step-12-flink-replay.sh"
else
    run_step 12 "Deploy Spark backfill CronJob (Lambda)"        "step-12-deploy-spark.sh"
fi
run_step 13 "End-to-end validation"         "step-13-e2e-validate.sh"

# ── Summary ───────────────────────────────────────────────────
END_TIME=$(date +%s)
ELAPSED=$((END_TIME - START_TIME))

echo ""
echo -e "${W}╔══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${W}║  Retail Analytics Pipeline — Ready! (13 steps)              ║${NC}"
echo -e "${W}╚══════════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "  Deploy time: ${ELAPSED}s"
_mode_label="${BACKFILL_MODE:-lambda}"
[[ "$_mode_label" == "kappa" ]] \
    && echo -e "  Backfill:    ${C}Kappa${NC} (Flink replay from Kafka offset 0)" \
    || echo -e "  Backfill:    ${C}Lambda${NC} (Spark CronJob — next run: 02:00 UTC)"
echo ""
echo -e "  ${C}Service URLs:${NC}"
echo -e "  Kafka UI          → http://localhost:8080"
echo -e "  Schema Registry   → http://localhost:8081"
echo -e "  Flink Web UI      → http://localhost:8082"
echo -e "  MinIO Console     → http://localhost:9001  (admin / password123)"
echo -e "  ClickHouse HTTP   → http://localhost:8123"
echo -e "  Superset          → http://localhost:8088  (admin / admin)"
echo -e "  Trino             → http://localhost:8083"
echo -e "  Prometheus        → http://localhost:9090"
echo -e "  Grafana           → http://localhost:3000  (admin / admin)"
echo -e "  Postgres          → localhost:5432  (retail_user / retail_pass)"
echo ""
echo -e "  ${C}Quick SQL (Trino):${NC}"
echo -e "  SELECT * FROM iceberg.silver.sales_enriched LIMIT 20;"
echo -e "  SELECT dt, store_name, total_revenue FROM iceberg.gold.daily_store_metrics"
echo -e "    ORDER BY dt DESC, total_revenue DESC LIMIT 20;"
echo ""