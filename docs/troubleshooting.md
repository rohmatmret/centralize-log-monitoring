# Troubleshooting Guide — Mini CLM Platform

Quick diagnostic checklist organized by pipeline stage from application stdout to PostgreSQL, Tempo, and Grafana.

## 0. Fast Incident Triage Decision Tree

```mermaid
flowchart TD
    start["Symptom Reported"]
    q1{"Are all containers UP\n(docker compose ps)?"}
    fixUp["Run: make up\nInspect exited container logs"]
    q2{"Order API /ready\nreturning 200?"}
    chkBiz["Check order/payment/inventory logs\nVerify clm-app-net connectivity"]
    q3{"Logs appearing in\nPostgreSQL clm_logs?"}
    q4{"RabbitMQ ready/unacked\nbacklog > 0?"}
    chkIngest["Check Fluent Bit logs & retries\nCheck Gateway /ready (503 = RMQ down)"]
    chkCons["Check Log Processor /ready\nIf unacked high -> check PostgreSQL\nIf consumers=0 -> start log-processor"]
    q5{"Traces visible in Tempo\n& Exemplars in Prometheus?"}
    chkTempo["Check clm-tempo logs & up{job='tempo'}\nVerify OTEL_TRACING_ENABLED=true\nVerify --enable-feature=exemplar-storage"]
    doneOK["All 3 Pillars Healthy!\nUse Grafana Dashboard 6 for RCA"]

    start --> q1
    q1 -->|"No"| fixUp
    q1 -->|"Yes"| q2
    q2 -->|"No"| chkBiz
    q2 -->|"Yes"| q3
    q3 -->|"No"| q4
    q4 -->|"No (Queues empty)"| chkIngest
    q4 -->|"Yes (Backlog growing)"| chkCons
    q3 -->|"Yes"| q5
    q5 -->|"No"| chkTempo
    q5 -->|"Yes"| doneOK
```

---

## 1. Quick Health Sweep

```bash
# Check container statuses and healthchecks
docker compose ps

# Check Prometheus scrape target health (all 10 should be "up")
curl -sf http://127.0.0.1:9090/api/v1/targets \
  | python3 -c 'import json,sys; [print("%-25s %s %s" % (t["labels"]["job"], t["health"], t["lastError"])) for t in json.load(sys.stdin)["data"]["activeTargets"]]'

# Check order-service readiness (probes inventory-service & payment-service)
curl -sf http://127.0.0.1:8081/ready
```

---

## 2. Business Microservices (`order-service`, `payment-service`, `inventory-service`)

- **Symptom: `POST /api/v1/orders` returns `502 Bad Gateway` or `/ready` returns `503`**
  ```bash
  docker compose logs --tail=50 order-service payment-service inventory-service
  ```
  Verify `inventory-service` and `payment-service` are healthy on `clm-app-net`.
- **Symptom: Frequent `402` / `409` / `504` responses during demos**
  Check simulated fault environment variables in `.env`: `PAYMENT_FAILURE_RATE` (default `0.05`), `PAYMENT_TIMEOUT_RATE` (default `0.02`), `INVENTORY_CONFLICT_RATE` (default `0.03`). Set them to `0` if you want 100% deterministic `201 Created` runs.
- **Symptom: `GET /api/v1/orders/{id}` returns `404` for an older order**
  `order-service` intentionally keeps a bounded FIFO in-memory store (`ORDER_MAX_IN_MEMORY=50000`) to avoid OOM under load; older orders are evicted once capacity is exceeded.

---

## 3. Fluent Bit (`clm-fluent-bit`)

- **Symptom: Microservices log to stdout, but nothing reaches Gateway**
  1. Inspect Fluent Bit logs for `inotify_fs_add` or Lua/HTTP errors:
     ```bash
     docker compose logs --tail=50 fluent-bit
     ```
  2. Verify the container carries Docker label `com.clm.collect=true` and `json-file` driver `labels` option:
     ```bash
     docker inspect clm-order-service --format '{{json .HostConfig.LogConfig}}'
     ```
  3. Verify Fluent Bit metrics via Prometheus:
     ```bash
     curl -sf "http://127.0.0.1:9090/api/v1/query?query=fluentbit_input_records_total"
     curl -sf "http://127.0.0.1:9090/api/v1/query?query=fluentbit_output_retries_total"
     ```
  4. Verify SQLite Tail DB and filesystem buffer volumes:
     ```bash
     docker run --rm -v clm_fluentbit_state:/state:ro -v clm_fluentbit_buffer:/buf:ro alpine:3.21 ls -lh /state /buf
     ```
- **Note**: `cr.fluentbit.io/fluent/fluent-bit:3.2` is distroless (no `/bin/sh`). Inspect it via `docker logs`, Prometheus metrics, or read-only volume mounts rather than `docker exec sh`.

---

## 4. Go Log Ingestion Gateway (`clm-log-ingestion-gateway`)

- **Symptom: Fluent Bit retrying / Gateway returning `503`**
  ```bash
  docker compose logs --tail=50 log-ingestion-gateway
  docker exec clm-log-ingestion-gateway wget -q -O - http://127.0.0.1:8084/ready
  ```
  - `503` with `BROKER_UNAVAILABLE`: RabbitMQ is down, restarting, or credentials in `.env` (`RABBITMQ_GATEWAY_PASSWORD`) mismatch.
  - `503` with `BACKPRESSURE_LIMIT`: More than `GATEWAY_MAX_IN_FLIGHT` (64) concurrent batches in flight; increase `GATEWAY_MAX_IN_FLIGHT` or check RabbitMQ publish confirm latency.
  - `400` / `413`: Malformed JSON or payload > `GATEWAY_MAX_BODY_BYTES` (5 MiB).

---

## 5. RabbitMQ (`clm-rabbitmq` & `clm-rabbitmq-init`)

- **Inspect queues, ready/unacked counts, and consumers**:
  ```bash
  docker exec clm-rabbitmq rabbitmqctl list_queues -p clm name durable messages_ready messages_unacknowledged consumers
  ```
- **Inspect least-privilege permissions & bindings**:
  ```bash
  docker exec clm-rabbitmq rabbitmqctl list_permissions -p clm
  docker exec clm-rabbitmq rabbitmqctl list_bindings -p clm
  ```
- **Symptom: `ACCESS_REFUSED` or `NOT_FOUND - no exchange 'clm.logs.exchange'`**
  Re-run topology bootstrap:
  ```bash
  docker compose up rabbitmq-init
  docker compose logs rabbitmq-init
  ```
- **Need to inspect RabbitMQ Management UI locally?**
  Start with localhost-only debug override (`make up-debug`) and open `http://127.0.0.1:15672` using `RABBITMQ_ADMIN_USER` / `RABBITMQ_ADMIN_PASSWORD` from `.env`.

---

## 6. Go Log Processor (`clm-log-processor`)

- **Symptom: RabbitMQ queue depth growing while Processor is running**
  1. Check processor logs & readiness:
     ```bash
     docker compose logs --tail=50 log-processor
     docker exec clm-log-processor wget -q -O - http://127.0.0.1:8085/ready
     ```
  2. If `messages_unacknowledged` is high and `messages_ready` is growing, PostgreSQL may be down or slow — Processor intentionally holds batches unacked while retrying DB connectivity with backoff.
  3. Inspect `clm.logs.dlq` if `DeadLetterQueueNonEmpty` fires:
     ```bash
     docker exec clm-rabbitmq rabbitmqctl list_queues -p clm name messages_ready | grep dlq
     ```

---

## 7. PostgreSQL (`clm-postgres`)

- **Verify row counts, lag, and storage usage**:
  ```bash
  docker exec clm-postgres psql -U clm_admin -d clm_logs_db -c "
    SELECT service_name, level, count(*) FROM clm_logs GROUP BY 1,2 ORDER BY 1,2;"
  docker exec clm-postgres psql -U clm_admin -d clm_logs_db -c "
    SELECT count(*) AS rows, pg_size_pretty(pg_total_relation_size('clm_logs')) AS total_size FROM clm_logs;"
  ```
- **Symptom: Permission denied for `clm_processor` or `clm_exporter`**
  Roles are created on fresh database initialization via `deployments/postgres/02-roles.sh`. If passwords in `.env` changed after volume creation, either update roles via `ALTER ROLE` or run `make clean && make up` for a clean local rebuild.

---

## 8. Prometheus, cAdvisor & Grafana

- **Reload Prometheus config/alerts without restart**:
  ```bash
  curl -sf -X POST http://127.0.0.1:9090/-/reload
  ```
- **Docker Desktop cAdvisor container label note**:
  On Docker Desktop with the containerd image store (`overlayfs`), cAdvisor exports container CPU/memory metrics via raw cgroup v2 `id="/docker/<container-id>"` rather than legacy `overlay2` `name="..."`. Both `alerts.yml` and Dashboard 4 filter on `id=~"/docker/.+"` so metrics render accurately on both macOS Docker Desktop and Linux Docker Engine.
- **Grafana login issues**:
  Check `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` in `.env`. Remember Grafana only resets admin password on a fresh `grafana_data` volume.

---

## 9. OpenTelemetry & Grafana Tempo (`clm-tempo`)

- **Symptom: No traces appearing in Grafana Tempo**
  1. Check Tempo logs & Prometheus scrape health (`up{job="tempo"}`):
     ```bash
     docker compose logs --tail=50 tempo
     ```
  2. Verify services have `OTEL_TRACING_ENABLED=true` and `OTEL_EXPORTER_OTLP_ENDPOINT=tempo:4318`.
  3. Query a trace directly via Grafana proxy using a `trace_id` returned by `POST /api/v1/orders`:
     ```bash
     curl -sf -u "clm_viewer:change_me_grafana_2026" "http://127.0.0.1:3000/api/datasources/proxy/uid/tempo/api/traces/<trace_id>"
     ```
- **Symptom: Prometheus Exemplars missing on latency panels**
  Verify Prometheus was started with `--enable-feature=exemplar-storage` and query:
  ```bash
  curl -sf --get --data-urlencode 'query=http_request_duration_seconds_bucket{service="order-service"}' http://127.0.0.1:9090/api/v1/query_exemplars
  ```
- **Symptom: Grafana Dashboard 6 PostgreSQL log search fails**
  Check Grafana datasource health (`curl -sf -u "clm_viewer:change_me_grafana_2026" http://127.0.0.1:3000/api/datasources/uid/postgres-logs/health`) and verify `grafana` is attached to `clm-pipeline-net`.
