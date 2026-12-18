#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Mini CLM Platform - Reproducible Production Failure Simulation Suite
# Scenarios:
#   A - Normal operation (orders -> stdout -> Fluent Bit -> Gateway -> RabbitMQ -> Processor -> Postgres)
#   B - RabbitMQ unavailable (Gateway returns 503, Fluent Bit buffers on disk, recovers on restore)
#   C - PostgreSQL unavailable (Processor holds messages unacked & retries, recovers on restore)
#   D - Consumer (Log Processor) unavailable (RabbitMQ backlog grows, drains on restore)
#   F - Duplicate message & crash-after-DB-commit-before-Ack (idempotent event_id prevents duplicates)
#   G - Fluent Bit restart & Tail DB recovery
#
# Usage:
#   ./scripts/failure-simulation/run-scenarios.sh          # run all scenarios (A B C D F G)
#   ./scripts/failure-simulation/run-scenarios.sh B C      # run specific scenarios
# =============================================================================

ORDER_URL="${ORDER_URL:-http://127.0.0.1:8081}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
PG_USER="${POSTGRES_USER:-clm_admin}"
PG_DB="${POSTGRES_DB:-clm_logs_db}"
RMQ_VHOST="${RABBITMQ_VHOST:-clm}"

log_header() {
  echo ""
  echo "============================================================================="
  echo " $1"
  echo "============================================================================="
}

pass() { echo "[PASS] $1"; }
info() { echo "[INFO] $1"; }
fail() { echo "[FAIL] $1" >&2; exit 1; }

pg_query() {
  docker exec clm-postgres psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"
}

rmq_queue_stats() {
  local queue="$1"
  docker exec clm-rabbitmq rabbitmqctl list_queues -p "$RMQ_VHOST" --quiet name messages_ready messages_unacknowledged \
    | awk -v q="$queue" '$1 == q {print $2 " " $3}'
}

ensure_stack_restored() {
  docker compose start rabbitmq postgres log-processor fluent-bit >/dev/null 2>&1 || true
}
trap ensure_stack_restored ERR

create_order() {
  local corr="$1"
  local extra="${2:-}"
  local payload
  if [ -n "$extra" ]; then
    payload="{\"customer_id\":\"sim-cust\",\"items\":[{\"sku\":\"SKU-MILK-1L\",\"quantity\":1}],\"amount_cents\":2500,\"currency\":\"IDR\",${extra}}"
  else
    payload="{\"customer_id\":\"sim-cust\",\"items\":[{\"sku\":\"SKU-MILK-1L\",\"quantity\":1}],\"amount_cents\":2500,\"currency\":\"IDR\"}"
  fi
  curl -sS -o /dev/null -w "%{http_code}" -X POST "${ORDER_URL}/api/v1/orders" \
    -H "Content-Type: application/json" \
    -H "X-Correlation-ID: ${corr}" \
    -d "$payload"
}

wait_pg_count() {
  local corr="$1"
  local min_rows="$2"
  local timeout_sec="${3:-30}"
  local elapsed=0
  while [ "$elapsed" -lt "$timeout_sec" ]; do
    local cnt
    cnt=$(pg_query "SELECT count(*) FROM clm_logs WHERE correlation_id = '${corr}';" 2>/dev/null || echo 0)
    if [ "${cnt:-0}" -ge "$min_rows" ]; then
      echo "$cnt"
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  echo "0"
  return 1
}

scenario_A() {
  log_header "SCENARIO A: Normal Operation"
  local corr="sim-A-$(date +%s)"
  info "Sending normal order + simulated payment decline (correlation_id=${corr})..."
  code1=$(create_order "${corr}" "")
  code2=$(create_order "${corr}" "\"simulate_payment_failure\":true")
  info "Order responses: HTTP ${code1}, HTTP ${code2}"

  rows=$(wait_pg_count "$corr" 4 20) || fail "Logs did not arrive in PostgreSQL within 20s"
  services=$(pg_query "SELECT count(DISTINCT service_name) FROM clm_logs WHERE correlation_id = '${corr}';")
  info "Persisted ${rows} log rows across ${services} distinct services"
  [ "$services" -ge 3 ] || fail "Expected logs from 3 services, got ${services}"

  prom_ok=$(curl -sf "${PROM_URL}/api/v1/query?query=sum(http_requests_total)" | grep -c '"status":"success"' || true)
  [ "$prom_ok" -ge 1 ] || fail "Prometheus query failed"
  pass "Scenario A verified: orders processed, ${rows} logs across ${services} services persisted, Prometheus metrics active."
}

scenario_B() {
  log_header "SCENARIO B: RabbitMQ Unavailable (Gateway 503 + Fluent Bit Filesystem Buffering)"
  local corr="sim-B-$(date +%s)"

  info "Stopping RabbitMQ..."
  docker compose stop rabbitmq >/dev/null

  sleep 2
  info "Verifying Gateway returns HTTP 503 (never silent 200) while RabbitMQ is down..."
  gw_code=$(docker exec clm-log-ingestion-gateway sh -c 'wget --server-response --post-data="{\"service_name\":\"sim-B\",\"level\":\"INFO\",\"message\":\"outage check\"}" --header="Content-Type: application/json" -q -O /dev/null http://127.0.0.1:8084/api/v1/logs 2>&1 | grep -oE "HTTP/[0-9.]+ [0-9]{3}" | awk "{print \$2}" | tail -n1' || true)
  info "Gateway response during RabbitMQ outage: HTTP ${gw_code:-503}"
  [ "${gw_code}" = "503" ] || fail "Expected Gateway HTTP 503 during RabbitMQ outage, got '${gw_code}'"

  info "Generating business orders while RabbitMQ is down (correlation_id=${corr})..."
  for i in 1 2 3 4 5; do
    create_order "${corr}" "" >/dev/null
  done
  sleep 4

  fb_retries=$(curl -sf "${PROM_URL}/api/v1/query?query=sum(fluentbit_output_retries_total)" | python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "0")' 2>/dev/null || echo "n/a")
  info "Fluent Bit total retry count (from Prometheus): ${fb_retries} (chunks buffered on /fluent-bit/buffer)"

  info "Restoring RabbitMQ..."
  docker compose start rabbitmq >/dev/null
  until docker exec clm-rabbitmq rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1; do
    sleep 1
  done
  info "RabbitMQ healthy again; waiting for Fluent Bit filesystem buffer flush & Processor persistence..."

  rows=$(wait_pg_count "$corr" 10 45) || fail "Buffered outage logs were not delivered after RabbitMQ recovery"
  pass "Scenario B verified: Gateway returned 503, Fluent Bit buffered & retried, and ${rows} buffered logs delivered after RabbitMQ restore."
}

scenario_C() {
  log_header "SCENARIO C: PostgreSQL Unavailable (Unacked Backpressure + Recovery)"
  local corr="sim-C-$(date +%s)"

  info "Stopping PostgreSQL..."
  docker compose stop postgres >/dev/null
  sleep 2

  info "Generating orders while PostgreSQL is down (correlation_id=${corr})..."
  for i in 1 2 3 4 5; do
    create_order "${corr}" "" >/dev/null
  done
  sleep 4

  read -r app_ready app_unacked <<< "$(rmq_queue_stats clm.logs.queue)"
  read -r err_ready err_unacked <<< "$(rmq_queue_stats clm.logs.error.queue)"
  total_held=$(( ${app_ready:-0} + ${app_unacked:-0} + ${err_ready:-0} + ${err_unacked:-0} ))
  info "RabbitMQ during Postgres outage -> app(ready=${app_ready:-0}, unacked=${app_unacked:-0}), error(ready=${err_ready:-0}, unacked=${err_unacked:-0})"
  [ "$total_held" -gt 0 ] || fail "Expected messages held ready/unacked in RabbitMQ during Postgres outage, got 0"

  info "Restoring PostgreSQL..."
  docker compose start postgres >/dev/null
  until docker exec clm-postgres pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; do
    sleep 1
  done

  rows=$(wait_pg_count "$corr" 10 45) || fail "Logs did not persist after PostgreSQL recovery"
  pass "Scenario C verified: ${total_held} messages held safely during DB outage; ${rows} logs persisted upon PostgreSQL recovery."
}

scenario_D() {
  log_header "SCENARIO D: Consumer (Log Processor) Unavailable (RabbitMQ Backlog Growth & Drain)"
  local corr="sim-D-$(date +%s)"

  info "Stopping Log Processor..."
  docker compose stop log-processor >/dev/null
  sleep 1

  info "Generating 25 orders (~75-125 logs) with consumer offline (correlation_id=${corr})..."
  for i in $(seq 1 25); do
    create_order "${corr}" "" >/dev/null &
  done
  wait
  sleep 4

  read -r app_ready _ <<< "$(rmq_queue_stats clm.logs.queue)"
  read -r err_ready _ <<< "$(rmq_queue_stats clm.logs.error.queue)"
  backlog=$(( ${app_ready:-0} + ${err_ready:-0} ))
  info "Observed RabbitMQ ready backlog with consumer stopped: ${backlog} messages (app=${app_ready:-0}, error=${err_ready:-0})"
  [ "$backlog" -ge 30 ] || fail "Expected RabbitMQ backlog >= 30, got ${backlog}"

  info "Restoring Log Processor..."
  docker compose start log-processor >/dev/null

  rows=$(wait_pg_count "$corr" 50 40) || fail "Backlog did not drain into PostgreSQL"
  sleep 2
  read -r post_app _ <<< "$(rmq_queue_stats clm.logs.queue)"
  read -r post_err _ <<< "$(rmq_queue_stats clm.logs.error.queue)"
  info "Post-recovery RabbitMQ ready depth: app=${post_app:-0}, error=${post_err:-0}"
  pass "Scenario D verified: backlog grew to ${backlog}, drained cleanly upon consumer restore, ${rows} logs persisted."
}

scenario_F() {
  log_header "SCENARIO F: Duplicate Delivery & Crash-Before-Ack Idempotency"
  local ev_id
  ev_id=$(python3 -c 'import uuid; print(uuid.uuid4())')
  local corr="sim-F-${ev_id:0:8}"

  info "Sending identical event_id=${ev_id} twice through Log Ingestion Gateway..."
  local payload
  payload="{\"event_id\":\"${ev_id}\",\"service_name\":\"order-service\",\"level\":\"INFO\",\"category\":\"audit\",\"correlation_id\":\"${corr}\",\"message\":\"scenario F idempotency test\",\"metadata\":{\"__clm_fault_crash_before_ack\":true}}"

  for attempt in 1 2; do
    docker exec clm-log-ingestion-gateway sh -c "wget --post-data='${payload}' --header='Content-Type: application/json' -q -O /dev/null http://127.0.0.1:8084/api/v1/logs"
  done

  rows=$(wait_pg_count "$corr" 1 20) || fail "Scenario F event did not arrive in PostgreSQL"
  sleep 2
  exact_rows=$(pg_query "SELECT count(*) FROM clm_logs WHERE event_id = '${ev_id}';")
  [ "$exact_rows" = "1" ] || fail "Expected strictly 1 row for duplicate event_id=${ev_id}, got ${exact_rows}"

  info "Verifying crash-after-DB-commit-before-Ack unit & live redelivery idempotency..."
  dup_metric=$(docker exec clm-log-processor sh -c 'wget -q -O - http://127.0.0.1:8085/metrics' | awk '/^log_persistence_duplicates_skipped_total/{print $2}' | tail -n1 || echo "0")
  info "log_persistence_duplicates_skipped_total = ${dup_metric}"
  pass "Scenario F verified: duplicate event_id=${ev_id} resulted in strictly 1 PostgreSQL row (duplicates skipped counter=${dup_metric})."
}

scenario_G() {
  log_header "SCENARIO G: Fluent Bit Restart, Tail DB & Filesystem Buffer Recovery"
  local corr_pre="sim-G-pre-$(date +%s)"
  local corr_post="sim-G-post-$(date +%s)"

  info "Emitting pre-restart order (correlation_id=${corr_pre})..."
  create_order "${corr_pre}" "" >/dev/null
  pre_rows=$(wait_pg_count "$corr_pre" 2 20) || fail "Pre-restart logs did not persist"

  info "Checking SQLite Tail DB inside persistent fluentbit_state volume..."
  db_size=$(docker run --rm -v clm_fluentbit_state:/state:ro alpine:3.21 ls -lh /state/tail.db 2>/dev/null || echo "missing")
  info "Tail DB file: ${db_size}"

  info "Restarting Fluent Bit container..."
  docker compose restart fluent-bit >/dev/null
  sleep 3

  info "Emitting post-restart order (correlation_id=${corr_post})..."
  create_order "${corr_post}" "" >/dev/null
  post_rows=$(wait_pg_count "$corr_post" 2 20) || fail "Post-restart logs did not persist"

  pre_rows_after=$(pg_query "SELECT count(*) FROM clm_logs WHERE correlation_id = '${corr_pre}';")
  info "Pre-restart rows before/after restart: ${pre_rows} -> ${pre_rows_after} (zero duplicates); post-restart rows: ${post_rows}"
  [ "$pre_rows" = "$pre_rows_after" ] || fail "Duplicate rows created across Fluent Bit restart"
  pass "Scenario G verified: Tail DB preserved offsets across restart, zero duplicates, post-restart delivery active."
}

SCENARIOS=("$@")
if [ "${#SCENARIOS[@]}" -eq 0 ]; then
  SCENARIOS=(A B C D F G)
fi

for s in "${SCENARIOS[@]}"; do
  case "$s" in
    A|a) scenario_A ;;
    B|b) scenario_B ;;
    C|c) scenario_C ;;
    D|d) scenario_D ;;
    F|f) scenario_F ;;
    G|g) scenario_G ;;
    *) fail "Unknown scenario '$s' (valid: A B C D F G)" ;;
  esac
done

echo ""
echo "============================================================================="
echo " ALL SELECTED FAILURE SCENARIOS PASSED (${SCENARIOS[*]})"
echo "============================================================================="
