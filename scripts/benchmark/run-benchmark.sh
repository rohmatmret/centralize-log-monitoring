#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Mini CLM Platform - Scenario E (Double-Date Traffic Simulation) Benchmark
# Runs 100, 500, and 1,000 req/s against order-service while measuring:
#   - API latency (avg, p50, p95, p99) & error rate
#   - Log ingestion throughput (Gateway confirmed -> RabbitMQ)
#   - Peak & post-drain RabbitMQ queue depth
#   - Log processing & PostgreSQL insertion throughput
#   - Container CPU & memory utilization (`docker stats`)
# =============================================================================

DURATION="${DURATION:-15s}"
RATES=("$@")
if [ "${#RATES[@]}" -eq 0 ]; then
  RATES=(100 500 1000)
fi

PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
PG_USER="${POSTGRES_USER:-clm_admin}"
PG_DB="${POSTGRES_DB:-clm_logs_db}"
RMQ_VHOST="${RABBITMQ_VHOST:-clm}"

prom_scalar() {
  local expr="$1"
  curl -sf --get --data-urlencode "query=${expr}" "${PROM_URL}/api/v1/query" \
    | python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "0")'
}

pg_count() {
  local tag="$1"
  docker exec clm-postgres psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT count(*) FROM clm_logs WHERE correlation_id LIKE '${tag}-%';"
}

rmq_depth() {
  docker exec clm-rabbitmq rabbitmqctl list_queues -p "$RMQ_VHOST" --quiet name messages_ready messages_unacknowledged \
    | awk '$1 == "clm.logs.queue" || $1 == "clm.logs.error.queue" {sum += $2 + $3} END {print sum+0}'
}

echo "Building Go load generator..."
mkdir -p bin
go build -o bin/clm-load-test ./scripts/load-test

for rate in "${RATES[@]}"; do
  tag="bench-${rate}rps-$(date +%s)"
  echo ""
  echo "============================================================================="
  echo " BENCHMARK: ${rate} req/s for ${DURATION} (tag=${tag})"
  echo "============================================================================="

  pre_pub=$(prom_scalar 'sum(rabbitmq_publish_success_total)')
  pre_persisted=$(prom_scalar 'sum(log_persistence_success_total)')
  start_epoch=$(date +%s)

  # Background sampler for peak RabbitMQ queue depth during the load run
  peak_file="/tmp/clm_peak_${rate}.txt"
  echo "0" > "$peak_file"
  (
    while true; do
      d=$(rmq_depth 2>/dev/null || echo 0)
      cur=$(cat "$peak_file" 2>/dev/null || echo 0)
      if [ "${d:-0}" -gt "${cur:-0}" ]; then
        echo "$d" > "$peak_file"
      fi
      sleep 1
    done
  ) &
  sampler_pid=$!

  ./bin/clm-load-test -rate="$rate" -duration="$DURATION" -tag="$tag"

  echo "--- Snapshot Container CPU & Memory (end of load burst) ---"
  docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" \
    clm-order-service clm-payment-service clm-inventory-service clm-fluent-bit clm-log-ingestion-gateway clm-rabbitmq clm-log-processor clm-postgres

  # Wait up to 30s for RabbitMQ queues to drain completely
  drain_wait=0
  while [ "$drain_wait" -lt 30 ]; do
    depth=$(rmq_depth 2>/dev/null || echo 0)
    cur=$(cat "$peak_file" 2>/dev/null || echo 0)
    if [ "${depth:-0}" -gt "${cur:-0}" ]; then
      echo "$depth" > "$peak_file"
    fi
    if [ "${depth:-0}" -eq 0 ] && [ "$drain_wait" -ge 3 ]; then
      break
    fi
    sleep 1
    drain_wait=$((drain_wait + 1))
  done

  kill "$sampler_pid" 2>/dev/null || true
  wait "$sampler_pid" 2>/dev/null || true

  # Allow one Prometheus scrape (5s) so final counters settle
  sleep 6
  end_epoch=$(date +%s)
  total_sec=$((end_epoch - start_epoch - 6))
  if [ "$total_sec" -le 0 ]; then total_sec=1; fi

  post_pub=$(prom_scalar 'sum(rabbitmq_publish_success_total)')
  post_persisted=$(prom_scalar 'sum(log_persistence_success_total)')
  pg_rows=$(pg_count "$tag")
  peak_depth=$(cat "$peak_file")
  final_depth=$(rmq_depth 2>/dev/null || echo 0)
  rm -f "$peak_file"

  python3 - "$pre_pub" "$post_pub" "$pre_persisted" "$post_persisted" "$pg_rows" "$total_sec" "$peak_depth" "$final_depth" "$drain_wait" <<'PY'
import sys
pre_pub, post_pub, pre_pers, post_pers = map(float, sys.argv[1:5])
pg_rows, total_sec, peak_depth, final_depth, drain_wait = map(int, sys.argv[5:10])
d_pub = max(0.0, post_pub - pre_pub)
d_pers = max(0.0, post_pers - pre_pers)
print("--- Pipeline & Persistence Measurements ---")
print(f"  Gateway Published Delta : {int(d_pub)} msgs (~{d_pub/total_sec:.1f} msg/s over active+drain {total_sec}s)")
print(f"  Processor Persisted     : {int(d_pers)} rows (~{d_pers/total_sec:.1f} rows/s)")
print(f"  PostgreSQL Tag Rows     : {pg_rows} rows verified in clm_logs")
print(f"  RabbitMQ Queue Depth    : peak={peak_depth}, post_drain={final_depth} (drained in {drain_wait}s)")
PY
done
