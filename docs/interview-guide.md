# Senior Platform Engineer Technical Interview Guide

This guide prepares you to present the Mini CLM Platform across **three distinct Senior Engineering competencies** and run a high-impact **10–15 minute live demonstration** for a 24/7 e-commerce and logistics interview (e.g., AlloFresh).

---

## Part 0: Framing the Three Interview Competencies

```mermaid
flowchart TB
    c1["1. Platform Engineering\nReliable Telemetry Pipeline"]
    c2["2. Reliability Engineering\nZero-Loss, Retry, Backpressure & Recovery"]
    c3["3. Observability Engineering\nMetrics <-> Logs <-> Traces RCA"]

    p1["Network Isolation\nclm-app-net vs clm-pipeline-net"]
    p2["Decoupled Collection\nstdout + Fluent Bit (no docker.sock)\n+ OTel Async OTLP"]
    p3["Least-Privilege & Limits\nScoped AMQP/PG Roles\nDocker CPU/RAM Caps"]

    r1["At-Least-Once Transport\nPublisher Confirms + Manual Ack\n+ Idempotent event_id"]
    r2["Multi-Layer Backpressure\nFS Buffer (256M) + Gateway Sem (64)\n+ RabbitMQ Prefetch (200)"]
    r3["Failure Drills & Load Proof\nScenarios A-G Verified\n1,000 RPS = 64,950/64,950 Logs (0% Drop)"]

    o1["Prometheus Metrics\nRED + Pipeline + cAdvisor\nOpenMetrics Exemplars (trace_id)"]
    o2["Grafana Tempo Traces\n7-Span Saga Waterfall\nService Graph & Span Metrics"]
    o3["PostgreSQL clm_logs\nIndexed trace_id / order_id / JSONB\nClickable Links back to Tempo"]

    c1 --> p1
    c1 --> p2
    c1 --> p3
    c2 --> r1
    c2 --> r2
    c2 --> r3
    c3 --> o1
    c3 --> o2
    c3 --> o3
```

| Competency | What to Emphasize | Concrete Proof in This Repo |
| :--- | :--- | :--- |
| **1. Platform Engineering** *(Reliable Telemetry Pipeline)* | Decoupled architecture (apps only write stdout + OTLP async spans), network isolation (`clm-app-net` vs `clm-pipeline-net`), least-privilege RabbitMQ/PostgreSQL credentials, read-only Fluent Bit without `docker.sock`, bounded memory/CPU limits, and auto-provisioned Prometheus/Tempo/Grafana stack. | `docker-compose.yml`, `deployments/fluent-bit/`, `deployments/rabbitmq/init-topology.sh`, `internal/tracing/tracing.go` |
| **2. Reliability Engineering** *(Zero-Loss Handling, Retries, Backpressure, Recovery)* | At-least-once delivery combining RabbitMQ publisher confirms (`Gateway -> Broker`) + manual consumer acks after DB commit (`Processor -> Postgres`), idempotent `ON CONFLICT (event_id) DO NOTHING`, Fluent Bit filesystem buffering on `503`, unacked DB-outage backpressure, bounded TTL retries -> DLQ, and non-blocking OTel span dropping when Tempo is down. | `scripts/failure-simulation/run-scenarios.sh` (Scenarios A–G), `services/log-ingestion-gateway/`, `services/log-processor/`, measured 1,000 req/s zero-drop benchmark (`64,950 / 64,950` logs persisted) |
| **3. Observability Engineering** *(Correlating Metrics + Logs + Traces for Root Cause)* | Every request shares one W3C `trace_id` across **Prometheus Exemplars** (`http_request_duration_seconds`), **PostgreSQL Centralized Logs** (`clm_logs` searchable by SQL/JSONB in Grafana), and **Grafana Tempo Distributed Traces** (7-span order saga waterfall + Service Graph + RED span metrics). | `internal/middleware/http.go`, `deployments/tempo/tempo.yaml`, Grafana Dashboard **6. Observability Correlation** (`06-observability-correlation.json`), `TestIntegrationTempoTraceLogsAndExemplarCorrelation` |

---

## Part 1: Core Architectural Q&A

### 1. Why write logs to `stdout` instead of integrating directly with OpenSearch / PostgreSQL / RabbitMQ?
- **Failure isolation**: If the logging backend or broker is slow or down, an application writing directly over the network risks blocking request goroutines, exhausting connection pools, or leaking memory in in-process buffers. Writing to `stdout` keeps business services decoupled and fast.
- **Operational standardization**: Every container follows the Twelve-Factor App contract regardless of language (Go, Java, Node, Python). Changing the logging backend (PostgreSQL -> OpenSearch / ClickHouse / S3) requires zero application code changes or redeployments.
- **Security**: In our prototype, business services sit on `clm-app-net` with zero network path or credentials to RabbitMQ or PostgreSQL.

### 2. Why Fluent Bit instead of application-level log shipping?
- Fluent Bit runs out-of-process in C with a tiny memory footprint (~30–60 MiB even at 1,000 req/s / ~4,300 logs/s).
- It provides battle-tested primitives that every app team would otherwise re-invent inconsistently: inode-aware file tailing (`Tail DB`), rotation draining (`Rotate_Wait`), filesystem-backed backpressure buffering, HTTP batching, retries, and built-in Prometheus metrics.
- We enrich container metadata (`container_id`, `com.clm.service`, `com.clm.env`) from Docker's read-only log directory and `attrs` labels without hardcoding service names or mounting privileged `/var/run/docker.sock`.

### 3. Why RabbitMQ in the logging pipeline?
- **Shock absorption (Double-Date bursts)**: During 11.11 / 12.12 flash sales, order and log volume spikes 10x instantaneously. RabbitMQ buffers bursts (e.g., 565-message peak at 1,000 req/s draining in 3s) so PostgreSQL sees smooth micro-batched writes instead of connection storms.
- **Stream isolation**: Routing `logs.error` into `clm.logs.error.queue` with dedicated consumer workers ensures an `INFO` log surge never delays alerting/persistence of `ERROR` events.
- **Durable recovery**: If the consumer or PostgreSQL goes down for maintenance or crashes, RabbitMQ persists messages on disk until recovery.
- **Operational simplicity**: For this MVP scale, RabbitMQ is far lighter to operate than ZooKeeper/KRaft Kafka clusters while still demonstrating publisher confirms, manual acks, prefetch, TTL retries, and DLQs.

### 4. What happens when RabbitMQ is unavailable? (Scenario B)
1. Gateway's `ConfirmPublisher` fails to receive broker confirms and immediately returns **HTTP 503 Service Unavailable** (`Retry-After: 1`) — never a silent `200 OK`.
2. Fluent Bit sees HTTP `503`, keeps the chunk in persistent filesystem storage (`/fluent-bit/buffer`, capped at `256M`), and retries with exponential backoff (`Retry_Limit False`).
3. Meanwhile, `order-service`, `payment-service`, and `inventory-service` keep serving checkouts with zero degradation.
4. Once RabbitMQ returns, Gateway's reconnect loop restores its confirm channel pool and Fluent Bit flushes all buffered outage logs into RabbitMQ -> Processor -> PostgreSQL.

### 5. What happens when consumers (`log-processor`) fail? (Scenario D)
- RabbitMQ stops receiving consumer acknowledgements; any unacked deliveries from a crashed consumer are immediately requeued by the broker.
- New logs keep accumulating durably in `clm.logs.queue` and `clm.logs.error.queue`, triggering `RabbitMQQueueBacklog` in Prometheus (`>500` ready messages for 1m).
- When `log-processor` returns (or scales up), bounded worker pools (`prefetch=200`, `batch=100`) drain the backlog cleanly into PostgreSQL.

### 6. What is at-least-once delivery, and why not claim exactly-once?
- **At-least-once** means every accepted log event is guaranteed to be delivered **one or more times**, never silently dropped once acknowledged upstream:
  - *Publisher confirms* guarantee RabbitMQ durably accepted the message before Gateway returns HTTP `200` to Fluent Bit.
  - *Manual consumer acks* guarantee PostgreSQL committed the transaction before RabbitMQ deletes the message.
- A crash right after `tx.Commit()` and before `d.Ack()` (or right after RabbitMQ confirm and before HTTP `200` reaches Fluent Bit) causes redelivery. True end-to-end "exactly-once transport" across independent network systems is practically impossible without expensive distributed transactions; instead, production platforms combine **at-least-once delivery + idempotent writes**.

### 7. How does idempotency prevent duplicate database records? (Scenario F)
- Every log record carries a globally unique UUIDv7 `event_id` generated by `internal/logger` at emission time (and the Gateway derives a deterministic UUIDv5 if an external caller omitted `event_id`).
- PostgreSQL enforces `CONSTRAINT uq_clm_logs_event_id UNIQUE (event_id)`.
- `log-processor` executes `INSERT INTO clm_logs (...) VALUES (...) ON CONFLICT (event_id) DO NOTHING`. Re-delivered events are skipped cleanly, incrementing `log_persistence_duplicates_skipped_total`, and PostgreSQL retains strictly one row.

### 8. How does Fluent Bit filesystem buffering work?
- With `storage.type filesystem` and `storage.path /fluent-bit/buffer`, incoming tail chunks are mirrored to disk.
- `storage.max_chunks_up 128` caps how many chunks stay resident in RAM; any additional chunks during an outage remain strictly on disk (`down` state) until the output drains.
- `storage.backlog.mem_limit 16M` bounds RAM during post-restart replay, and `storage.total_limit_size 256M` prevents the buffer from exhausting host disk space.

### 9. How can logs STILL be lost? (Honest failure boundaries)
Being transparent about residual loss windows signals real production experience:
1. **Container crash before stdout flush** or host kernel panic before OS page cache flushes Docker's log file to disk.
2. **Docker log rotation while Fluent Bit is down**: Docker's `json-file` driver retains `max-size: 10m × max-file: 3` (30 MB/container). If Fluent Bit is offline long enough for Docker to rotate and unlink old files, unread lines in unlinked files are lost.
3. **Filesystem buffer exhaustion**: If RabbitMQ stays down longer than Fluent Bit's `256M` disk buffer cap, Fluent Bit applies backpressure and eventually drops chunks or pauses tailing.
4. **Single-node broker/DB disk loss**: This prototype runs single-node RabbitMQ and PostgreSQL without replication; host disk loss loses unbacked data.

### 10. How do you monitor the observability pipeline itself?
"Watch the watcher" across every stage:
- **Fluent Bit**: `fluentbit_input_records_total`, `fluentbit_output_proc_records_total`, `fluentbit_output_retries_total`, `fluentbit_output_dropped_records_total`.
- **Gateway**: `log_ingestion_requests_total`, `rabbitmq_publish_success_total`, `rabbitmq_publish_errors_total`, `log_ingestion_request_duration_seconds`.
- **RabbitMQ**: `rabbitmq_queue_messages_ready`, `rabbitmq_queue_messages_unacked`, `rabbitmq_queue_consumer_utilisation`, `up{job="rabbitmq"}`.
- **Processor**: `rabbitmq_messages_consumed_total`, `log_persistence_success_total`, `log_persistence_errors_total`, `log_batch_size`, `log_persistence_duplicates_skipped_total`.
- **PostgreSQL & Containers**: `pg_up`, `pg_stat_activity_count`, cAdvisor CPU/memory working set vs limits.
- **No feedback loops**: Pipeline services do NOT ship their own logs through themselves (`com.clm.collect` is omitted); they rely on Prometheus metrics and local container logs.

### 11. How would you scale this architecture to Kubernetes?
- **Fluent Bit**: Deploy as a **DaemonSet** mounting `/var/log/containers` (`:ro`) with the `kubernetes` filter (enriching `namespace`, `pod_name`, `container_name`, `labels`) and `hostPath`/local-SSD PVC for Tail DB + filesystem buffer.
- **Microservices & Gateway**: Stateless Deployments with **HPA** (CPU + custom Prometheus metrics like `http_requests_in_flight` / RPS), PodDisruptionBudgets, NetworkPolicies replicating `clm-app-net` vs `clm-pipeline-net` isolation, and mTLS (Istio/Linkerd or cert-manager).
- **RabbitMQ**: RabbitMQ Cluster Operator running a 3-node cluster across 3 AZs using **Quorum Queues** (Raft-replicated) instead of classic queues.
- **Log Processor**: Deployment scaled via **KEDA** driven directly by RabbitMQ queue depth (`clm.logs.queue` / `clm.logs.error.queue`).
- **Storage**: Managed PostgreSQL with daily time-range partitioning (`pg_partman` + instant `DROP TABLE` retention) or purpose-built log store (ClickHouse / OpenSearch / Loki + S3 cold tier) when log volume exceeds tens of GB/day.

### 12. When would Kafka become a better choice than RabbitMQ?
Switch from RabbitMQ to Kafka when:
- **Throughput exceeds ~50k–100k+ logs/sec** sustained across dozens of services where sequential append-only partitioned log storage outperforms AMQP per-message ack tracking.
- **Multiple independent downstream consumers** need the exact same log stream simultaneously (e.g., Real-time SIEM security analytics + Billing audit lakehouse + ClickHouse/OpenSearch indexing + Fraud ML) via independent consumer groups without duplicating queues.
- **Long replayability** is required (retaining 3–7 days of raw logs in the broker to reprocess historical events after fixing a parser bug or onboarding a new consumer).

### 13. How do you correlate Metrics, Logs, and Traces to find root cause quickly?

```mermaid
flowchart LR
    s1["1. Detect via Metrics\nPrometheus Alert or p99 Spike\n(Dashboard 1 & 6)"]
    s2["2. Click Exemplar\nLatency Outlier Dot carries\nexact OTel trace_id"]
    s3["3. Inspect Tempo Waterfall\n7 Spans show payment.authorize 3.5s\nERROR + inventory.release Saga"]
    s4["4. Query PostgreSQL Logs\nFilter clm_logs by trace_id / JSONB\nAll 8 Logs across 3 Services"]
    s5["5. Confirm Root Cause\nVerify container_id, amount_cents,\n& Inventory Compensation Audit"]

    s1 -->|"Prometheus -> Tempo"| s2 --> s3 -->|"Tempo -> PostgreSQL Logs"| s4 --> s5
```

Walk the interviewer through the exact 30-second incident workflow implemented here:
1. **Detect via Metrics (Prometheus / Dashboard 1 & 6)**: Alert `HighAPILatency` or `HighHTTPErrorRate` fires, or you spot a p99 spike (`3.5s`) on `order-service`.
2. **Jump to Traces via Exemplars (Prometheus -> Tempo)**: Click a latency outlier dot (Exemplar) carrying `trace_id` directly on the Grafana chart. Tempo opens the 7-span distributed waterfall showing `inventory.reserve` took `2ms`, `payment.authorize` timed out at `3,502ms` (`STATUS_CODE_ERROR`), and `order-service` triggered `saga.inventory_compensation_triggered` -> `inventory.release` (`2ms`).
3. **Inspect Context via Centralized Logs (Tempo -> PostgreSQL `clm_logs`)**: Filter Dashboard 6 (PostgreSQL Logs datasource) by `trace_id` (or `order_id` / JSONB metadata) to see all 8 structured log lines across `order-service`, `inventory-service`, and `payment-service` with `container_id`, `span_id`, `amount_cents`, and exact failure reason — and click any log row's `trace_id` to jump right back to Tempo.
4. **Reliability safeguard**: Because tracing uses a bounded non-blocking `BatchSpanProcessor`, even if Tempo crashes during an incident, checkout latency stays unaffected and structured logs + Prometheus metrics remain 100% available.

---

## Part 2: 10–15 Minute Live Technical Interview Demo Flow

Run `./scripts/demo.sh` (`make demo`) or walk through manually:

| Time | Step | Competency & What to Show |
| :--- | :--- | :--- |
| **0:00–2:30** | **Architecture & Security Posture** | **[Platform Engineering]** Show `docker compose ps` & `docker-compose.yml` networks (`clm-app-net` vs `clm-pipeline-net` — business apps cannot reach RabbitMQ/PostgreSQL; Fluent Bit reads logs `:ro` without `docker.sock`; least-privilege DB/AMQP roles). |
| **2:30–6:00** | **Live 3-Pillar Root-Cause Investigation** | **[Observability Engineering]** Send a payment-declined order (`POST /api/v1/orders` with `simulate_payment_failure: true`). Open Grafana Dashboard **6. Observability Correlation** (`127.0.0.1:3000/d/clm-observability-rca`): click a latency **Exemplar** -> inspect the 7-span **Tempo** waterfall (showing `payment-service` error + `inventory.release` saga compensation) -> filter **PostgreSQL `clm_logs`** by `trace_id` (or JSONB search) showing all 8 correlated logs across 3 services, and click `trace_id` back to Tempo. |
| **6:00–10:30** | **Live Failure Resilience (Scenarios B & D)** | **[Reliability Engineering]** Run `./scripts/failure-simulation/run-scenarios.sh B D`: stop RabbitMQ -> show Gateway HTTP `503` + Fluent Bit disk buffering -> restore RabbitMQ -> zero lost logs; stop Log Processor -> show RabbitMQ backlog spike -> restore -> drain to `0`. |
| **10:30–13:30** | **Double-Date Traffic Surge** | **[Platform + Reliability]** Run `make load-test RATE=500 DURATION=10s` while watching Grafana Dashboards 2, 3, and 6 (including Tempo Service Graph & span metrics) respond live. |
| **13:30–15:00** | **Trade-Offs & Production Evolution** | Discuss measured 1,000 req/s results (`64,950 / 64,950` logs persisted, 0% drop, 17–53 MiB Go RAM), honest prototype limits, Kubernetes DaemonSet/KEDA scaling, and when Kafka or OpenSearch/ClickHouse replaces RabbitMQ/PostgreSQL. |
