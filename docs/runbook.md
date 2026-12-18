# Operational Runbook — Mini CLM Platform

> **Threshold Notice**: All Prometheus alert thresholds in `deployments/prometheus/alerts.yml` are **prototype demonstration defaults** calibrated for local failure drills. In production, replace static short-window thresholds with SLO error-budget burn-rate alerts.

## Alert-to-Component & Safety-Net Map

```mermaid
flowchart LR
    subgraph appAlerts["Application Layer"]
        a1["HighHTTPErrorRate\n(5xx > 5% / 1m)"]
        a2["HighAPILatency\n(p95 > 0.5s / 1m)"]
    end

    subgraph pipeAlerts["Centralized Logging Pipeline"]
        a3["FluentBitOutputFailures\n(retries/drops)"]
        a4["LogIngestionFailures\n(Gateway 5xx / confirm err)"]
        a5["RabbitMQUnavailable\n(up == 0 / 30s)"]
        a6["RabbitMQQueueBacklog\n(ready > 500 / 1m)"]
        a7["DeadLetterQueueNonEmpty\n(dlq > 0 / 30s)"]
        a8["LogProcessingFailures\n(DB / parse err)"]
        a9["PostgreSQLUnavailable\n(pg_up == 0 / 30s)"]
    end

    subgraph obsAlerts["Tracing & Infrastructure"]
        a10["TempoUnavailable\n(up == 0 / 30s)"]
        a11["HighContainerCPUUsage\n(> 80% quota / 1m)"]
        a12["HighContainerMemoryUsage\n(> 80% limit / 1m)"]
    end

    net1["Safety Net: Saga Inventory Release\n+ Bounded In-Memory Store"]
    net2["Safety Net: Fluent Bit FS Buffer (256M)\n+ Gateway HTTP 503 Backpressure"]
    net3["Safety Net: RabbitMQ Durable Queues\n+ Processor Hold-Unacked + DLQ"]
    net4["Safety Net: OTel Non-Blocking Drop\n+ Docker Resource Limits"]

    appAlerts --> net1
    a3 --> net2
    a4 --> net2
    a5 --> net2
    a6 --> net3
    a7 --> net3
    a8 --> net3
    a9 --> net3
    obsAlerts --> net4
```

---

## 1. Application Alerts

### `HighHTTPErrorRate` (Critical)
- **Trigger**: 5xx error ratio > 5% over 2m (`for: 1m`).
- **Triage**:
  1. Open Grafana **1. Application Overview** and **5. Business Transaction Monitoring** to identify the failing service and `error_type`.
  2. Query centralized `ERROR` logs in PostgreSQL:
     ```bash
     docker exec clm-postgres psql -U clm_admin -d clm_logs_db -c "
       SELECT timestamp, service_name, correlation_id, order_id, message, metadata
       FROM clm_logs WHERE level = 'ERROR' AND timestamp > NOW() - INTERVAL '10 minutes'
       ORDER BY timestamp DESC LIMIT 20;"
     ```
  3. Check downstream readiness (`curl http://127.0.0.1:8081/ready`).
- **Mitigation**: Verify whether `payment-service` timeouts or `inventory-service` conflicts spiked; restart unhealthy service or revert bad config/deployment.

### `HighAPILatency` (Warning)
- **Trigger**: p95 HTTP latency > 0.5s over 2m (`for: 1m`).
- **Triage**: Compare `order-service` vs `payment-service` vs `inventory-service` p95 latency in Grafana Dashboard 5 (`business_operation_duration_seconds`). Check container CPU throttling in Dashboard 4.

---

## 2. Logging Pipeline & Messaging Alerts

### `RabbitMQUnavailable` (Critical)
- **Trigger**: `up{job="rabbitmq"} == 0` for 30s.
- **Expected Behavior**: Gateway returns HTTP `503` (never silently discards); Fluent Bit buffers chunks on `/fluent-bit/buffer` up to `256M`. Business microservices remain 100% unaffected.
- **Action**:
  1. Check container status/logs: `docker compose ps rabbitmq && docker compose logs --tail=50 rabbitmq`.
  2. Check disk/memory alarms (`vm_memory_high_watermark`, `disk_free_limit`).
  3. Restart broker (`docker compose start rabbitmq`) and monitor Grafana **2. Centralized Logging Pipeline** until Fluent Bit retries drop to 0 and buffered logs drain into PostgreSQL.

### `LogIngestionFailures` (Critical)
- **Trigger**: Gateway 5xx or `rabbitmq_publish_errors_total` rate > 0 for 30s.
- **Action**:
  1. Check Gateway readiness: `docker exec clm-log-ingestion-gateway wget -q -O - http://127.0.0.1:8084/ready`.
  2. Check Gateway logs for `publish_confirm_failed` or `unroutable message` (indicates missing exchange/binding) or `BACKPRESSURE_LIMIT` (increase `GATEWAY_MAX_IN_FLIGHT`).
  3. If RabbitMQ is up but topology is missing, re-run `docker compose up rabbitmq-init`.

### `RabbitMQQueueBacklog` (Warning)
- **Trigger**: `rabbitmq_queue_messages_ready{queue=~"clm\\.logs\\..*"} > 500` for 1m.
- **Action**:
  1. Check which queue is backed up (`clm.logs.queue` vs `clm.logs.error.queue`) and consumer count:
     ```bash
     docker exec clm-rabbitmq rabbitmqctl list_queues -p clm name messages_ready messages_unacknowledged consumers
     ```
  2. If `consumers == 0`: restart `log-processor` (`docker compose start log-processor`).
  3. If `messages_unacknowledged` is high: check PostgreSQL health (`PostgreSQLUnavailable` runbook).
  4. If traffic surged legitimately (e.g., Double-Date peak): increase `PROCESSOR_APP_WORKERS`, `PROCESSOR_BATCH_SIZE`, or scale `log-processor` replicas.

### `PostgreSQLUnavailable` (Critical)
- **Trigger**: `pg_up == 0` or `up{job="postgres-exporter"} == 0` for 30s.
- **Expected Behavior**: `log-processor` holds deliveries unacknowledged (bounded by `prefetch=200`) and retries with exponential backoff; RabbitMQ queues absorb incoming logs safely.
- **Action**:
  1. Inspect PostgreSQL container & logs: `docker compose logs --tail=50 postgres`.
  2. Check disk space and connection limits (`pg_stat_activity_count` vs `max_connections`).
  3. Restore `postgres` (`docker compose start postgres`) and confirm `log-processor` drains unacked + ready queues back to `0`.

### `LogProcessingFailures` (Critical)
- **Trigger**: `log_persistence_errors_total` or `rabbitmq_processing_errors_total` rate > 0 for 30s.
- **Action**: Inspect `docker compose logs --tail=50 log-processor` to distinguish `db_error` (DB connectivity/lock) from `malformed` (upstream schema regression routing to DLQ).

### `FluentBitOutputFailures` (Warning)
- **Trigger**: Fluent Bit retries > 0.5/s, failed retries > 0, or dropped records > 0 for 30s.
- **Action**: Check `docker compose logs --tail=50 fluent-bit`, verify Gateway health (`log-ingestion-gateway:8084`), and check `/fluent-bit/buffer` usage against `storage.total_limit_size 256M`.

### `DeadLetterQueueNonEmpty` (Warning)
- **Trigger**: `rabbitmq_queue_messages_ready{queue="clm.logs.dlq"} > 0` for 30s.
- **DLQ Inspection & Replay Procedure**:
  1. Enable localhost-only debug UI (`make up-debug`) or inspect via RabbitMQ HTTP API:
     ```bash
     curl -sf -u "${RABBITMQ_ADMIN_USER}:${RABBITMQ_ADMIN_PASSWORD}" \
       -H "Content-Type: application/json" \
       -d '{"count":5,"ackmode":"ack_requeue_true","encoding":"auto"}' \
       http://127.0.0.1:15672/api/queues/clm/clm.logs.dlq/get
     ```
  2. Inspect headers (`x-failure-reason`, `x-retry-count`, `x-original-queue`, `x-original-routing-key`) and payload.
  3. If messages are genuinely malformed JSON (poison pills), archive and purge after fixing the upstream emitter.
  4. If messages failed due to a resolved transient bug, fix the consumer and shovel/republish them back to `clm.logs.exchange` using `x-original-routing-key` (idempotent `event_id` prevents duplicates).

### `TempoUnavailable` (Warning)
- **Trigger**: `up{job="tempo"} == 0` for 30s.
- **Expected Behavior**: Business services continue serving checkouts without latency degradation because OpenTelemetry `BatchSpanProcessor` uses a bounded non-blocking queue (`MaxQueueSize=2048`) that drops excess spans cleanly when Tempo is down.
- **Action**: Inspect `docker compose logs --tail=50 tempo`, verify `/var/tempo` volume health and `deployments/tempo/tempo.yaml`, then restart Tempo (`docker compose restart tempo`).

---

## 3. Infrastructure & Maintenance Operations

### `HighContainerCPUUsage` / `HighContainerMemoryUsage` (Warning)
- **Trigger**: Container CPU > 80% of quota or working set memory > 80% of limit for 1m.
- **Action**: Inspect Grafana **4. Infrastructure Resource Utilization** and `docker stats --no-stream`. For Go services, check `go_goroutines` and `ORDER_MAX_IN_MEMORY`; for Fluent Bit, check buffer backpressure; for RabbitMQ/PostgreSQL, verify queue backlog and retention cleanup.

### Manual Log Retention Cleanup
`log-processor` runs `purge_expired_logs()` automatically every `PROCESSOR_RETENTION_INTERVAL` (default `1h`). To trigger manually in bounded 10,000-row chunks:
```bash
docker exec clm-postgres psql -U clm_admin -d clm_logs_db -c "SELECT purge_expired_logs(INTERVAL '7 days', 10000);"
```
