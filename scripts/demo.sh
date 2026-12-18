#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Mini CLM Platform - 10-15 Minute Technical Interview Demo Script
# Demonstrates 3 Senior Engineering Competencies:
#   1. Platform Engineering     (Decoupled logs + metrics + OTel/Tempo pipeline)
#   2. Reliability Engineering  (Broker/consumer outages, retries, backpressure)
#   3. Observability Engineering(Metrics Exemplars <-> Postgres Logs <-> Tempo Traces)
# =============================================================================

# Load .env automatically if present
if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

ORDER_URL="${ORDER_URL:-http://127.0.0.1:8081}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
GRAFANA_URL="${GRAFANA_URL:-http://127.0.0.1:3000}"
GRAFANA_USER="${GRAFANA_ADMIN_USER:-clm_viewer}"
GRAFANA_PASS="${GRAFANA_ADMIN_PASSWORD:-change_me_grafana_2026}"
PG_USER="${POSTGRES_USER:-clm_admin}"
PG_DB="${POSTGRES_DB:-clm_logs_db}"

step() {
  echo ""
  echo "============================================================================="
  echo " $1"
  echo "============================================================================="
}

wait_http() {
  local name="$1"
  local url="$2"
  local timeout="${3:-60}"
  local elapsed=0
  until curl -sf "$url" >/dev/null 2>&1; do
    if [ "$elapsed" -ge "$timeout" ]; then
      echo "[ERROR] Timed out waiting for ${name} at ${url}" >&2
      exit 1
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

# Ensure the Docker Compose stack is running and ready before executing demo steps
if ! curl -sf "${PROM_URL}/-/ready" >/dev/null 2>&1 || ! curl -sf "${ORDER_URL}/ready" >/dev/null 2>&1; then
  step "0/7 Starting Mini CLM Platform Stack (containers were stopped)"
  docker compose up -d
  echo "Waiting for order-service, prometheus, and grafana readiness..."
  wait_http "order-service" "${ORDER_URL}/ready" 60
  wait_http "prometheus" "${PROM_URL}/-/ready" 60
  wait_http "grafana" "${GRAFANA_URL}/api/health" 60
  sleep 6
fi

step "1/7 Platform Engineering: Stack Health, Network Isolation & 11 Prometheus Targets"
docker compose ps
echo ""
echo "Prometheus targets:"
TARGETS_JSON=$(curl -sf "${PROM_URL}/api/v1/targets")
python3 -c 'import json,sys; [print("  %-25s %s" % (t["labels"]["job"], t["health"])) for t in json.loads(sys.argv[1])["data"]["activeTargets"]]' "$TARGETS_JSON"

step "2/7 Business Simulation: Confirmed Order + Payment Failure Saga Compensation"
CORR_OK="demo-ok-$(date +%s)"
CORR_FAIL="demo-fail-$(date +%s)"

echo "-> Creating normal order (X-Correlation-ID: ${CORR_OK})..."
curl -sS -X POST "${ORDER_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "X-Correlation-ID: ${CORR_OK}" \
  -d '{"customer_id":"demo-cust-1","items":[{"sku":"SKU-MILK-1L","quantity":2}],"amount_cents":5400,"currency":"IDR"}'
echo ""

echo "-> Creating payment-declined order to trigger Inventory Release compensation (X-Correlation-ID: ${CORR_FAIL})..."
RESP_FAIL=$(curl -sS -X POST "${ORDER_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "X-Correlation-ID: ${CORR_FAIL}" \
  -d '{"customer_id":"demo-cust-2","items":[{"sku":"SKU-RICE-5KG","quantity":1}],"amount_cents":7500,"currency":"IDR","simulate_payment_failure":true}')
echo "$RESP_FAIL"
TRACE_ID=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["trace_id"])' "$RESP_FAIL")
echo "-> Captured unified OpenTelemetry trace_id: ${TRACE_ID}"

sleep 6

step "3/7 Observability Engineering (Logs): Centralized PostgreSQL Search by trace_id"
docker exec clm-postgres psql -U "$PG_USER" -d "$PG_DB" -c "
SELECT to_char(timestamp, 'HH24:MI:SS.MS') AS ts,
       service_name,
       level,
       category,
       left(span_id, 16) AS span_id,
       left(container_id, 12) AS cid,
       message
FROM clm_logs
WHERE trace_id = '${TRACE_ID}'
ORDER BY timestamp ASC;"

step "4/7 Observability Engineering (Traces & Exemplars): Tempo Waterfall + Prometheus Exemplars"
echo "-> Spans stored in Grafana Tempo for trace_id=${TRACE_ID}:"
TRACE_JSON=$(curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" \
  "${GRAFANA_URL}/api/datasources/proxy/uid/tempo/api/traces/${TRACE_ID}")
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); spans=[(next((a["value"].get("stringValue","") for a in b["resource"]["attributes"] if a["key"]=="service.name"),"?"), s["name"], s.get("status",{}).get("code","OK")) for b in d.get("batches",[]) for ss in b.get("scopeSpans",[]) for s in ss.get("spans",[])]; [print("  %-20s %-32s status=%s" % x) for x in spans]' "$TRACE_JSON"

echo ""
echo "-> Prometheus Exemplars linking HTTP latency buckets -> Tempo trace_id:"
EXEMPLAR_JSON=$(curl -sf --get --data-urlencode 'query=http_request_duration_seconds_bucket{service="order-service"}' \
  "${PROM_URL}/api/v1/query_exemplars")
python3 -c 'import json,sys; r=json.loads(sys.argv[1]).get("data",[]); ex=[e for s in r for e in s.get("exemplars",[])]; [print("  latency=%ss  trace_id=%s" % (e["value"], e["labels"].get("trace_id"))) for e in ex[:5]]' "$EXEMPLAR_JSON"

step "5/7 Reliability Engineering: Live Failure Drills (Scenario B RabbitMQ Down + Scenario D Consumer Down)"
./scripts/failure-simulation/run-scenarios.sh B D

step "6/7 Double-Date Traffic Burst (250 req/s for 10s)"
go run ./scripts/load-test -rate=250 -duration=10s -tag="demo-burst-$(date +%s)"

step "7/7 UI Endpoints for Interactive Root-Cause Investigation"
echo "  Order API         : http://127.0.0.1:8081/ready"
echo "  Prometheus        : http://127.0.0.1:9090/targets  |  http://127.0.0.1:9090/alerts"
echo "  Grafana           : http://127.0.0.1:3000  (Dashboards -> Mini CLM Platform)"
echo "  3-Pillar RCA View : http://127.0.0.1:3000/d/clm-observability-rca"
echo "  Tempo Trace Direct: http://127.0.0.1:3000/explore?schemaVersion=1&panes=%7B%22t%22%3A%7B%22datasource%22%3A%22tempo%22%2C%22queries%22%3A%5B%7B%22refId%22%3A%22A%22%2C%22queryType%22%3A%22traceql%22%2C%22query%22%3A%22${TRACE_ID}%22%7D%5D%7D%7D"
echo ""
echo "Demo complete!"
