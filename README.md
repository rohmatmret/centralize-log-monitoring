# Mini CLM Platform — Centralized Logging & Monitoring

A lightweight, production-inspired **Centralized Logging, Monitoring & Distributed Tracing (CLM)** platform built in Go, Fluent Bit, RabbitMQ, PostgreSQL, Prometheus, OpenTelemetry, Grafana Tempo, Grafana, and Docker Compose. Designed to demonstrate three distinct Senior Engineering competencies in 24/7 e-commerce and logistics interviews (e.g., AlloFresh):

1. **Platform Engineering**: Designing a decoupled, bounded-resource, least-privilege telemetry pipeline across logs, metrics, and traces.
2. **Reliability Engineering**: Preventing message loss with publisher confirms, manual consumer acks, bounded retries, DLQs, filesystem buffering, backpressure, idempotency, and graceful recovery.
3. **Observability Engineering**: Correlating **Metrics (Prometheus + Exemplars)** ↔ **Centralized Logs (PostgreSQL `clm_logs` + JSONB search)** ↔ **Distributed Traces (OpenTelemetry + Grafana Tempo + Service Graph)** to pinpoint root cause in seconds.

---

## 1. What is CLM & Why Centralized Logging Matters

**Centralized Logging & Monitoring (CLM)** unifies two pillars of operational visibility:
- **Centralized Logging**: Automatically collecting, normalizing, buffering, and indexing structured event logs from every microservice into a single searchable store (`clm_logs` in PostgreSQL) correlated by `correlation_id`, `trace_id`, and `order_id`.
- **Monitoring & Alerting**: Continuously scraping low-cardinality golden-signal, business, pipeline, and container metrics in Prometheus with alert rules and Grafana dashboards.

In a 24/7 e-commerce order pipeline, a single checkout spans Order, Inventory, and Payment services. Without centralized logging:
- Container restarts wipe ephemeral stdout logs before engineers can inspect them.
- Correlating a payment timeout and its inventory saga release across containers requires manual `docker logs` grepping.
- Traffic spikes or downstream failures go unnoticed until customers report checkout errors.

---

## 2. Architecture

### System Topology & Network Isolation

```mermaid
flowchart TB
    client["Client / Go Load Generator"]

    subgraph appNet["clm-app-net (Business Microservices — Isolated from Broker & DB)"]
        direction LR
        order["Order Service (:8081)\nSaga Orchestrator + Bounded Store"]
        inv["Inventory Service (:8083)\nStock Reserve / Release"]
        pay["Payment Service (:8082)\nLatency, Decline & Timeout Sim"]
        order -->|"HTTP + traceparent\n+ X-Correlation-ID"| inv
        order -->|"HTTP + traceparent\n+ X-Correlation-ID"| pay
    end

    dockerLog["Docker json-file Log Driver\n/var/lib/docker/containers/*/*-json.log\n(10m x 3 rotation + com.clm.* labels)"]

    subgraph pipeNet["clm-pipeline-net (Centralized Logging Pipeline)"]
        direction LR
        fb["Fluent Bit (:2020)\nTail DB + Lua + Grep\n+ FS Buffer (256M)"]
        gw["Go Log Ingestion Gateway (:8084)\nNormalize + Semaphore (64)\n+ Publisher Confirms"]
        rmq["RabbitMQ (:5672 / :15692)\nclm.logs.queue, error.queue,\nretry.queue (10s TTL), dlq"]
        proc["Go Log Processor (:8085)\n4 Workers + Micro-Batch\n+ Manual Ack AFTER TX"]
        pg[("PostgreSQL 16 (:5432)\nclm_logs + JSONB\nON CONFLICT (event_id)")]

        fb -->|"HTTP POST /api/v1/logs\n(200 only after confirm;\n503 triggers disk retry)"| gw
        gw -->|"AMQP 0-9-1 Persistent\nMandatory + Confirms"| rmq
        rmq -->|"Deliver (prefetch=200)\nManual Ack"| proc
        proc -->|"pgxpool Single TX\nIdempotent Batch"| pg
    end

    subgraph monNet["clm-monitoring-net (Observability & 3-Pillar Correlation)"]
        direction TB
        tempo["Grafana Tempo (:4318 / :3200)\nOTLP Trace Store +\nService Graph & Span Metrics"]
        prom["Prometheus (:9090)\n11 Targets + 12 Alerts\n+ Exemplar Storage"]
        exp["Exporters\npostgres-exporter (:9187)\ncAdvisor (:8080)"]
        graf["Grafana (:3000)\n3 Datasources + 6 Dashboards\nMetrics <-> Logs <-> Traces"]

        tempo -->|"Remote Write\n(Span Metrics & Service Graph)"| prom
        prom -->|"Scrape (5s)"| exp
        prom -->|"Scrape (5s)"| tempo
        graf -->|"PromQL + Exemplars"| prom
        graf -->|"TraceQL + Service Map"| tempo
    end

    client -->|"127.0.0.1:8081"| order
    order -.->|"JSON stdout"| dockerLog
    inv -.->|"JSON stdout"| dockerLog
    pay -.->|"JSON stdout"| dockerLog
    dockerLog -->|"Read-Only Tail (:ro)\nNo docker.sock"| fb

    order -.->|"OTLP HTTP Spans"| tempo
    inv -.->|"OTLP HTTP Spans"| tempo
    pay -.->|"OTLP HTTP Spans"| tempo
    gw -.->|"OTLP HTTP (20%)"| tempo
    proc -.->|"OTLP HTTP (20%)"| tempo

    exp -->|"Read-Only Metrics"| pg
    graf -->|"Read-Only SQL/JSONB Logs\n(clm_exporter)"| pg
    prom -.->|"Scrape /metrics (5s)"| order
    prom -.->|"Scrape /metrics (5s)"| inv
    prom -.->|"Scrape /metrics (5s)"| pay
    prom -.->|"Scrape /metrics (5s)"| fb
    prom -.->|"Scrape /metrics (5s)"| gw
    prom -.->|"Scrape /metrics (5s)"| rmq
    prom -.->|"Scrape /metrics (5s)"| proc
```

Detailed system diagrams (RabbitMQ topology, PostgreSQL ERD, Order Saga sequence, Retry/DLQ decision tree) and contracts: [docs/architecture.md](docs/architecture.md), [docs/data-flow.md](docs/data-flow.md), and [docs/reliability.md](docs/reliability.md).

---

## 3. Component Responsibilities

| Component | Responsibility | Network / Host Exposure |
| :--- | :--- | :--- |
| **Order Service** (`services/order-service`) | Accepts orders (`POST /api/v1/orders`, `GET /api/v1/orders/{id}`), propagates `X-Correlation-ID` & W3C `traceparent`, orchestrates Inventory reserve -> Payment authorize -> saga Inventory release compensation on failure, emits structured JSON + `AUDIT` logs to stdout. | `clm-app-net` / `127.0.0.1:8081` |
| **Payment Service** (`services/payment-service`) | Simulates payment authorization (`POST /api/v1/payments`) with configurable latency (`15–60ms`), decline rate (`5%`), and gateway timeout simulation (`2%`, `3.5s`). | `clm-app-net` / internal only |
| **Inventory Service** (`services/inventory-service`) | Validates stock, reserves/releases inventory idempotently by `order_id`, and simulates optimistic-lock conflicts (`3%` or `SKU-CONFLICT`). | `clm-app-net` / internal only |
| **Fluent Bit** (`deployments/fluent-bit`) | Independently tails Docker `json-file` logs read-only (no `docker.sock`), extracts `container_id` and Docker label `attrs` via Lua, filters `com.clm.collect=true`, parses inner JSON, buffers chunks to disk, and forwards batches via HTTP with retries. | `clm-pipeline-net` / internal only |
| **Log Ingestion Gateway** (`services/log-ingestion-gateway`) | HTTP-to-AMQP integration layer. Enforces body size (`5 MiB`) and concurrency (`64`) bounds, normalizes schema, preserves timestamps, generates deterministic UUIDv5 `event_id` if absent, publishes persistently with mandatory routing + pipelined publisher confirms. Returns HTTP `503` if RabbitMQ fails (never silent `200`). | `clm-pipeline-net` / internal only |
| **RabbitMQ** (`deployments/rabbitmq`) | Durable message buffer decoupling log ingestion from database writes. Isolates `logs.error` into `clm.logs.error.queue`, supports TTL-based delayed retries (`clm.logs.retry.queue`), and dead-letters poison/exhausted messages to `clm.logs.dlq`. Exposes built-in `rabbitmq_prometheus`. | `clm-pipeline-net` / internal only |
| **Log Processor** (`services/log-processor`) | Consumes `clm.logs.queue` and `clm.logs.error.queue` via bounded worker pools with QoS prefetch, validates messages (malformed -> immediate DLQ), micro-batches transactional `INSERT ... ON CONFLICT (event_id) DO NOTHING`, acknowledges AMQP **only after commit**, holds batches unacked during DB outages, and runs bounded-chunk log retention cleanup. | `clm-pipeline-net` / internal only |
| **PostgreSQL** (`deployments/postgres`) | Searchable centralized log store (`clm_logs`) with unique `event_id`, JSONB `metadata`, composite/partial B-tree indexes, least-privilege roles (`clm_processor`, `clm_exporter`), and `purge_expired_logs()`. | `clm-pipeline-net` / internal only |
| **Prometheus + Exporters** (`deployments/prometheus`) | Scrapes all 5 Go services, Fluent Bit, RabbitMQ, Tempo, `postgres-exporter`, and `cadvisor` every `5s`; stores `trace_id` Exemplars; receives Tempo `service-graphs` & `span-metrics` via remote-write; evaluates 12 alerting rules. | `clm-monitoring-net` / `127.0.0.1:9090` |
| **Grafana Tempo** (`deployments/tempo`) | Receives OTLP HTTP/gRPC traces from all 5 OpenTelemetry-instrumented Go services (`internal/tracing`), stores trace blocks locally, and generates Service Graph & RED span metrics pushed to Prometheus. | `clm-monitoring-net` + app/pipeline / internal only |
| **Grafana** (`deployments/grafana`) | Auto-provisioned visualization layer with 3 datasources (`Prometheus`, `Tempo`, read-only `PostgreSQL Logs`) and 6 dashboards including **6. Observability Correlation (Metrics + Logs + Traces)**. | `clm-monitoring-net` + `clm-pipeline-net` / `127.0.0.1:3000` |

---

## 4. How Logs Travel from Go stdout to PostgreSQL

```mermaid
flowchart LR
    a["Go Microservices\nJSON stdout\n(UUIDv7 event_id)"]
    b["Docker json-file\nWrap + com.clm.* attrs\n(10m x 3 rotation)"]
    c["Fluent Bit\nTail DB + Lua + Grep\n+ FS Buffer (256M)"]
    d["Ingestion Gateway\nValidate + Normalize\n+ Publisher Confirms"]
    e["RabbitMQ\nclm.logs.queue\nclm.logs.error.queue"]
    f["Log Processor\nMicro-Batch (100/500ms)\n+ Manual Ack"]
    g[("PostgreSQL\nclm_logs + JSONB\nIdempotent Upsert")]
    dlq["clm.logs.dlq\n(Malformed / >5 Retries)"]

    a --> b --> c -->|"HTTP 200 / 503"| d -->|"AMQP Confirm"| e --> f -->|"TX Commit"| g
    f -.->|"Nack(requeue=false)\nor Retry Exhausted"| dlq
```

1. Business services write single-line JSON events to `stdout` via `internal/logger` (with UUIDv7 `event_id`, UTC `timestamp`, `trace_id`, `span_id`, `correlation_id`, `order_id`, and `metadata`). They have **zero** RabbitMQ or PostgreSQL dependencies and are network-isolated on `clm-app-net`.
2. Docker's `json-file` driver wraps stdout lines with container labels (`com.clm.collect`, `com.clm.service`, `com.clm.env`) and enforces disk rotation (`max-size: 10m`, `max-file: 3`).
3. Fluent Bit tails `/var/lib/docker/containers/*/*-json.log` with a persistent SQLite Tail DB (`/fluent-bit/state/tail.db`), enriches `container_id` and container labels via `enrich.lua`, drops non-business containers via `grep`, parses the inner JSON, writes chunks to persistent filesystem storage (`/fluent-bit/buffer`), and POSTs JSON batches to `log-ingestion-gateway:8084/api/v1/logs`.
4. The Go Log Ingestion Gateway validates and normalizes records, publishes persistently to `clm.logs.exchange`, awaits RabbitMQ **publisher confirms**, and only then returns HTTP `200 OK` (or `503` if broker acceptance fails).
5. The Go Log Processor consumes batches from `clm.logs.queue` and `clm.logs.error.queue`, commits them inside a single PostgreSQL transaction with `ON CONFLICT (event_id) DO NOTHING`, and sends manual AMQP `Ack`s **after commit**.

---

## 5. Why Fluent Bit, RabbitMQ, Prometheus & Tempo?

```mermaid
flowchart LR
    m["Prometheus Metrics\n(RED + Pipeline + Exemplars)"]
    t["Grafana Tempo Traces\n(7-Span Saga + Service Graph)"]
    l["PostgreSQL Centralized Logs\n(clm_logs + JSONB Search)"]
    g["Grafana Dashboard 6\nUnified Root-Cause Analysis"]

    m <-->|"Exemplar trace_id <-> tracesToMetrics"| t
    l -->|"Clickable trace_id Link"| t
    m --> g
    t --> g
    l --> g
```

- **Why Fluent Bit**: Lightweight C-based log collector (~30–60 MiB RAM under 1,000 req/s load), decoupled from app code, persistent SQLite Tail DB for crash/restart offset tracking, and filesystem chunk buffering so app containers never block on downstream logging outages. See [docs/architecture.md](docs/architecture.md#6-fluent-bit-configuration-reference) for every option explained.
- **Why RabbitMQ**: Absorbs Double-Date log bursts (e.g., 4,300+ logs/s spikes) without overwhelming PostgreSQL, isolates `ERROR` logs from `INFO` floods via `clm.logs.error.queue`, provides durable storage during consumer/DB outages, and gives explicit broker-level retry/DLQ semantics. Delivery guarantee is **at-least-once** (publisher confirms ensure broker persistence; manual consumer acks ensure DB persistence), deduplicated via `event_id`.
- **Why Prometheus**: Pull-based, low-overhead time-series metrics for both business services and the observability pipeline itself ("monitoring the monitoring"), enforcing low-cardinality labels (no `order_id`, `trace_id`, or raw URLs) while carrying `trace_id` safely via OpenMetrics **Exemplars**.
- **Why OpenTelemetry & Grafana Tempo**: Adds end-to-end distributed tracing (`order-service` → `inventory-service` / `payment-service` + saga compensation) using a bounded non-blocking `BatchSpanProcessor`, unifying the exact same W3C `trace_id` across Prometheus Exemplars, Tempo trace waterfalls, and PostgreSQL `clm_logs`.

---

## 6. Quick Start & Commands

### Prerequisites
- Docker Desktop (or Docker Engine + Docker Compose v2)
- Go 1.26+ (for running unit/integration tests and the load generator locally)

### Start the Full Stack
```bash
make init-env   # creates .env from .env.example (never commit .env)
make up         # builds all 5 Go services and starts the full stack (13 running services + init)
make ps         # verify container health
```

Default localhost-only UIs:
- **Order Service API**: `http://127.0.0.1:8081` (`POST /api/v1/orders`, `GET /api/v1/orders/{id}`, `/health`, `/ready`, `/metrics`)
- **Prometheus**: `http://127.0.0.1:9090` (Targets: `/targets`, Alerts: `/alerts`)
- **Grafana**: `http://127.0.0.1:3000` (credentials from `.env`: default `clm_viewer` / `change_me_grafana_2026`, folder: **Mini CLM Platform**, 3-Pillar RCA: `/d/clm-observability-rca`)

Optional localhost-only operator/debug ports (RabbitMQ UI `127.0.0.1:15672`, Postgres `127.0.0.1:5432`, Gateway `8084`, Processor `8085`, Tempo `3200`/`4318`):
```bash
make up-debug
```

### Run the Test Suite (Single Command)
```bash
make test             # runs all Go unit tests (-race) + Docker Compose integration tests
make test-unit        # unit tests only (no Docker needed)
make test-integration # live Docker Compose integration tests only
```

### Run Failure Simulations, Load Benchmarks, & Interview Demo
```bash
make simulate-failures                              # Scenarios A, B, C, D, F, G
./scripts/failure-simulation/run-scenarios.sh B C   # run specific scenarios
make load-test RATE=500 DURATION=15s                # configurable Go load generator
./scripts/benchmark/run-benchmark.sh 100 500 1000   # full Scenario E benchmark report
./scripts/demo.sh                                   # 10–15 minute guided interview demo
```

---

## 7. Measured Benchmark & Reliability Results

Benchmarked locally on macOS ARM64 (Docker Desktop) with Docker Compose CPU/memory limits enforced (`PAYMENT_MIN_LATENCY_MS=15..60`, `PAYMENT_FAILURE_RATE=0.05`, `PAYMENT_TIMEOUT_RATE=0.02` at `3.5s`, `INVENTORY_CONFLICT_RATE=0.03`):

| Target Rate | Orders Sent (`15s` burst) | Achieved Rate (incl. `3.5s` tail) | API p50 / p95 / p99 | 5xx + Net Errors | Logs Confirmed & Persisted | Peak RabbitMQ Depth | Drain Time |
| :--- | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| **100 req/s** | 1,499 | 82.8 req/s | 38.6 / 60.7 / 3501.9 ms | 2.00% (`0` net) | **6,460 / 6,460** (100%) | 46 | 3s |
| **500 req/s** | 7,500 | 406.1 req/s | 38.8 / 60.6 / 3501.8 ms | 2.15% (`0` net) | **32,528 / 32,528** (100%) | 151 | 3s |
| **1,000 req/s** | 14,990 | 811.1 req/s | 39.1 / 60.8 / 3502.0 ms | 1.94% (`0` net) | **64,950 / 64,950** (100%) | 565 | 3s |

- **Storage efficiency**: 104,167 log rows occupied **78 MB** total (`47 MB` heap + `31 MB` across 7 indexes; ~785 bytes/row).
- **Memory footprint at 1,000 req/s**: `order-service` 53.3 MiB, `inventory-service` 29.9 MiB, `payment-service` 23.9 MiB, `log-ingestion-gateway` 23.0 MiB, `log-processor` 17.2 MiB, `fluent-bit` 60.5 MiB, `rabbitmq` 241.3 MiB, `postgres` 114.5 MiB.
- **Failure Scenarios**: All 6 outage/recovery scenarios (`A`, `B`, `C`, `D`, `F`, `G`) passed automated live verification. Full breakdown: [docs/reliability.md](docs/reliability.md).

---

## 8. Engineering Honesty: Implemented vs. Prototype Limitations

| Category | Status & Details |
| :--- | :--- |
| **Implemented & Tested** | 3 Go business microservices with saga compensation & OpenTelemetry W3C trace propagation; stdout -> Fluent Bit (Tail DB + Lua metadata + filesystem buffer) -> Go Ingestion Gateway (backpressure + pipelined confirms + mandatory) -> RabbitMQ (durable queues, error isolation, TTL retry, DLQ, least-privilege users) -> Go Processor (micro-batching, idempotent `ON CONFLICT`, manual ack after commit, outage hold-unacked recovery, retention purger) -> PostgreSQL; OpenTelemetry SDK (`internal/tracing`) + Grafana Tempo (`metrics_generator` Service Graph & span metrics) + Prometheus Exemplars (`trace_id`); 11 Prometheus targets + 12 alert rules + 3 Grafana datasources (`Prometheus`, `Tempo`, read-only `PostgreSQL Logs`) + 6 dashboards; unit tests (`-race`), live Docker Compose integration tests, failure simulations (`A–G`), and measured benchmarks (`100/500/1000 req/s`). |
| **Known Prototype Limitations** | Single-node RabbitMQ and PostgreSQL (no HA clustering/quorum queues); bounded in-memory order/inventory state (resets on container restart); Alertmanager routing (Slack/PagerDuty) not wired; alert thresholds are demo defaults rather than production burn-rate SLOs; Fluent Bit cannot recover lines from rotated container log files deleted by Docker before being read; Docker Desktop containerd image store exposes cAdvisor container metrics via cgroup `id` rather than legacy `overlay2` container `name`. |
| **Future Production Hardening** | TLS/mTLS for HTTP, AMQP (`amqps`), and PostgreSQL (`sslmode=verify-full`); Kubernetes DaemonSet Fluent Bit + HPA for Gateway/Processor; RabbitMQ 3-node Quorum Queues (or Kafka for multi-consumer high-retention replay); PostgreSQL daily `PARTITION BY RANGE (timestamp)` (or ClickHouse/OpenSearch for full-text search at TB/day scale); Alertmanager + PagerDuty/Slack; secret management (Vault/External Secrets). |

---

## 9. Documentation Index

- [docs/architecture.md](docs/architecture.md) — Architecture, service contracts, Fluent Bit config reference, security boundaries.
- [docs/data-flow.md](docs/data-flow.md) — End-to-end log & metrics lifecycle and schema normalization rules.
- [docs/reliability.md](docs/reliability.md) — Publisher confirms vs consumer acks, at-least-once semantics, failure test evidence, benchmark & cost report.
- [docs/troubleshooting.md](docs/troubleshooting.md) — Component-by-component diagnostic commands and common issues.
- [docs/runbook.md](docs/runbook.md) — Alert-by-alert incident response playbooks, DLQ replay, and retention operations.
- [docs/interview-guide.md](docs/interview-guide.md) — Senior Platform Engineer Q&A covering all 12 core architectural questions + 10–15 min demo script.
