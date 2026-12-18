1. Proposed System Architecture

  High-Level Topology & Network Isolation

  To structurally enforce that business services never talk directly to the logging broker or database, the Docker Compose stack is split into
  three isolated bridge networks:

  • clm-app-net: order-service, payment-service, inventory-service
  • clm-pipeline-net: fluent-bit, log-ingestion-gateway, rabbitmq, log-processor, postgres
  • clm-monitoring-net: prometheus, grafana, postgres-exporter, cadvisor (with prometheus attached to app/pipeline networks solely for /metrics
  scraping)

                          ┌──────────────────────────────────────────────────────────┐
                          │                  clm-app-net (Business)                  │
                          │                                                          │
    Client / LoadGen ─────┼──▶ [ order-service :8081 ] ──HTTP──▶ [ inventory-service :8083 ]
     (127.0.0.1:8081)     │		 │                                           │
                          │		 └──HTTP──▶ [ payment-service :8082 ]        │
                          └──────────────┬──────────────┬──────────────┬─────────────┘
                          		 │		│              │
                            Structured JSON to stdout (NEVER direct to RabbitMQ/DB)
                                         ▼		▼              ▼
                          ┌──────────────────────────────────────────────────────────┐
                          │   Docker Engine (json-file driver + container labels)    │
                          │   /var/lib/docker/containers/<cid>/<cid>-json.log        │
                          └─────────────────────────────┬────────────────────────────┘
                          				│ Tail input + SQLite Tail DB
                                                        ▼
    ┌──────────────────────────────────────────────────────────────────────────────────────────┐
    │                              clm-pipeline-net (Logging)                                  │
    │                                                                                          │
    │  [ fluent-bit ]  (JSON parser, container metadata enrichment, filesystem buffering)      │
    │        │  HTTP POST /api/v1/logs (JSON batch, retry + backoff)                           │
    │        ▼                                                                                 │
    │  [ log-ingestion-gateway :8084 ]  (validate, normalize, event_id, bounded concurrency,   │
    │        │                           publisher confirms + mandatory routing)               │
    │        │  AMQP 0-9-1 (persistent messages, durable exchange)                             │
    │        ▼                                                                                 │
    │  [ rabbitmq :5672 ]                                                                      │
    │    Exchange: clm.logs.exchange (topic, durable)                                          │
    │      ├── logs.application, logs.audit ──▶ clm.logs.queue ───────┐                        │
    │      ├── logs.error                   ──▶ clm.logs.error.queue ─┼─▶ (DLX) clm.logs.dlq   │
    │      └── retry exchange (TTL backoff) ◀─────────────────────────┘                        │
    │        │  AMQP 0-9-1 (manual ack, prefetch limit, bounded workers)                       │
    │        ▼                                                                                 │
    │  [ log-processor :8085 ]  (validate, micro-batch, tx commit -> ack, idempotent upsert)   │
    │        │  pgxpool (connection pool)                                                      │
    │        ▼                                                                                 │
    │  [ postgres :5432 ]  (clm_logs + JSONB metadata + indexes + retention cleanup)           │
    └──────────────────────────────────────────────────────────────────────────────────────────┘

    ┌──────────────────────────────────────────────────────────────────────────────────────────┐
    │                           clm-monitoring-net (Observability)                             │
    │                                                                                          │
    │  [ prometheus :9090 ] ◀── scrapes: 5 Go services (/metrics), fluent-bit (:2020),         │
    │        │                  rabbitmq_prometheus (:15692), postgres-exporter (:9187),       │
    │        │  		cadvisor (:8080)                                               │
    │        ▼                                                                                 │
    │  [ grafana :3000 ]  (5 provisioned dashboards; bound to 127.0.0.1 only)                  │
    └──────────────────────────────────────────────────────────────────────────────────────────┘

  Exposure & Least-Privilege Security Posture

  • Host-bound (localhost 127.0.0.1 only): order-service (8081), prometheus (9090), grafana (3000).
  • Internal-only by default (no host port exposure): payment-service, inventory-service, log-ingestion-gateway, log-processor, fluent-bit,
  rabbitmq (5672/15672), postgres (5432), postgres-exporter, cadvisor. An optional docker-compose.debug.yml (bound to 127.0.0.1) will be provided
  for local integration tests or inspecting RabbitMQ UI / psql during demos.
  • No Docker socket mount in Fluent Bit: Instead of mounting /var/run/docker.sock (which grants host root-equivalent access), containers use
  Docker's json-file driver with labels: "com.clm.collect,com.clm.service,com.clm.env" so Docker natively injects container metadata into attrs,
  and Fluent Bit mounts /var/lib/docker/containers read-only and extracts container_id from the file path.
  • Role separation:
      • RabbitMQ disables guest and defines separate accounts: clm_gateway (publish-only to clm.logs.exchange), clm_processor (consume from log
      queues, publish to retry/DLX exchanges), clm_admin (topology/monitoring).
      • PostgreSQL defines clm_processor (INSERT, SELECT, DELETE on clm_logs only) and clm_exporter (pg_monitor + SELECT only).
  • Feedback-loop prevention: Only business microservices carry com.clm.collect=true for Fluent Bit collection. Pipeline components (fluent-bit,
  log-ingestion-gateway, log-processor) log structured JSON to stdout for runtime debugging and expose Prometheus metrics—preventing self-
  amplifying log storms when RabbitMQ or PostgreSQL is degraded.
  ──────
  2. Component Responsibilities & Service Contracts

  Business Microservices (Go 1.25 stdlib net/http + log/slog)

  All three services share internal/logger (JSON stdout with configurable DEBUG sampling—never dropping INFO/WARN/ERROR/AUDIT), internal/middleware
  (correlation ID + W3C traceparent propagation, request size limits, HTTP metrics, panic recovery), and graceful shutdown.

   Service           │ Port │ Endpoints                             │ Core Responsibilities
  ───────────────────┼──────┼───────────────────────────────────────┼──────────────────────────────────────────────────────────────────────────────
   Order Service     │ 8081 │ POST /api/v1/ordersGET                │ Generates UUID order_id; orchestrates Inventory reserve -> Payment authorize
		     │      │ /api/v1/orders/{id}GET /health,       │ -> saga compensation (releases inventory on payment failure/timeout); emits
		     │      │ /ready, /metrics                      │ AUDIT log on order state transitions; stores orders in a thread-safe bounded
		     │      │                                       │ in-memory store (eviction cap to prevent OOM under load).
   Payment Service   │ 8082 │ POST /api/v1/paymentsGET /health,     │ Simulates authorization with configurable latency (min/max ms), failure rate
                     │      │ /ready, /metrics                      │ (PAYMENT_FAILURE_RATE), and gateway timeout rate/delay
		     │      │                                       │ (PAYMENT_TIMEOUT_RATE), plus optional deterministic simulation flags/headers
                     │      │                                       │ for reproducible tests.
   Inventory Service │ 8083 │ POST /api/v1/inventory/reservePOST    │ Manages seeded SKU stock with mutex protection, idempotent reservation keyed
		     │      │ /api/v1/inventory/releaseGET /health, │ by order_id, stock validation, release on compensation, and configurable
                     │      │ /ready, /metrics                      │ conflict simulation (INVENTORY_CONFLICT_RATE or dedicated conflict SKU).

  API Contract Sketch:

  • POST /api/v1/orders
      • Request: {"customer_id":"cust-101","items":[{"sku":"SKU-MILK-1L","quantity":2}],"amount_cents":5400,"currency":"IDR"}
      • Response (201 Created on confirmed, 409 Conflict on inventory failure, 402/502/504 on payment decline/timeout): {"order_id":"...",
      "status":"CONFIRMED","payment_id":"...","correlation_id":"...","trace_id":"...","created_at":"..."}
  • POST /api/v1/inventory/reserve & /release
      • Request: {"order_id":"...","items":[{"sku":"SKU-MILK-1L","quantity":2}]}
  • POST /api/v1/payments
      • Request: {"order_id":"...","customer_id":"...","amount_cents":5400,"currency":"IDR"}
  • Propagated Headers: X-Correlation-ID (generated if absent) and W3C traceparent (00-<trace_id>-<span_id>-01, new child span per service hop).
  ──────
  Centralized Logging Pipeline

   Component             │ Port                   │ Responsibilities & Key Safeguards
  ───────────────────────┼────────────────────────┼────────────────────────────────────────────────────────────────────────────────────────────────
   Fluent Bit            │ 2020 (metrics)         │ tail input on /var/lib/docker/containers/*/*-json.log with persistent SQLite Tail DB (/fluent-
                         │                        │ bit/state/tail.db), docker + json parsers, Lua enrichment (extracts container_id from
                         │                        │ Path_Key, hoists Docker attrs labels without hardcoding service names), grep filter for
			 │                        │ com.clm.collect=true, filesystem storage buffering (storage.type filesystem,
			 │                        │ storage.max_chunks_up, storage.total_limit_size), http output to gateway with Retry_Limit
			 │                        │ False (or bounded high retry with backoff) and Prometheus metrics at
                         │                        │ /api/v1/metrics/prometheus.
   Log Ingestion Gateway │ 8084 (internal)        │ POST /api/v1/logs (accepts Fluent Bit JSON array or single record; MaxBytesReader body limit
			 │                        │ e.g. 5 MiB). Bounded in-flight semaphore (returns 503/429 under overload—never unbounded RAM).
			 │                        │ Validates & normalizes schema, preserves original timestamp, uses source event_id or computes
			 │                        │ deterministic UUIDv5 if missing (so Fluent Bit retries stay idempotent). Publishes to RabbitMQ
			 │                        │ with persistent delivery mode, publisher confirms, mandatory flag (captures unroutable
			 │                        │ returns), bounded publish retries, and auto-reconnecting AMQP client. Returns 200 OK only
			 │                        │ after broker confirms every record in the batch; returns 503 Service Unavailable if broker is
			 │                        │ unreachable/NACKs so Fluent Bit buffers and retries.
   RabbitMQ		 │ 5672 / 15692 (metrics) │ Durable topic exchange clm.logs.exchange. Routing keys: logs.application, logs.audit ->
			 │                        │ clm.logs.queue; logs.error -> clm.logs.error.queue (isolates error stream so an INFO surge
			 │                        │ cannot starve ERROR persistence). Both queues are durable with x-dead-letter-exchange:
			 │                        │ clm.logs.dlx -> clm.logs.dlq. Delayed retry topology via clm.logs.retry.exchange ->
			 │                        │ clm.logs.retry.queue (per-queue TTL -> dead-letters back to clm.logs.exchange with original
			 │                        │ routing key and incremented x-retry-count). Built-in rabbitmq_prometheus plugin enabled.
   Log Processor         │ 8085 (internal)        │ Independent Go consumer with dedicated bounded worker pools for clm.logs.queue and
			 │                        │ clm.logs.error.queue, configured Qos prefetch, manual acks, and AMQP auto-recovery.
			 │                        │ Accumulates micro-batches (flush by max batch size, e.g. 100, or max flush interval, e.g.
			 │                        │ 500ms). Persists batches in a single PostgreSQL transaction using INSERT ... ON CONFLICT
			 │                        │ (event_id) DO NOTHING, then acks AMQP messages only after tx.Commit() succeeds. Delivery
			 │                        │ guarantee: at-least-once end-to-end, deduplicated via event_id. Failure handling:• Malformed
			 │                        │ JSON / schema error: immediate Nack(requeue=false) -> clm.logs.dlq (no retry loop).•
			 │                        │ PostgreSQL outage (DB unreachable): keeps messages safely unacked (backpressure via prefetch)
			 │                        │ and retries with exponential backoff until DB recovers (prevents false DLQ flooding during
			 │                        │ transient DB downtime).• Transient per-record error (DB up): isolates bad record, republishes
			 │                        │ to clm.logs.retry.queue with x-retry-count up to MAX_RETRY_ATTEMPTS (default 5), then routes
			 │                        │ to clm.logs.dlq.Includes a background bounded-chunk retention purger (LOG_RETENTION_DAYS).
   PostgreSQL            │ 5432 (internal)        │ Stores normalized logs in clm_logs with JSONB metadata and targeted indexes; accessed via
			 │                        │ pgxpool with bounded MaxConns/MinConns.
  ──────
  3. End-to-End Data Flow

  1. Request arrives at order-service (POST /api/v1/orders). Middleware assigns/propagates correlation_id and trace_id/span_id.
  2. Microservices execute business logic and emit single-line JSON log records to stdout via internal/logger (each record includes a unique
  event_id, UTC timestamp, level, category, trace_id, correlation_id, order_id, and structured metadata).
  3. Docker json-file driver wraps stdout in {"log": "<json>\n", "stream": "stdout", "time": "...", "attrs": {"com.clm.collect": "true", "com.clm.
  service": "order-service", "com.clm.env": "dev"}} with log rotation (max-size: 10m, max-file: 3).
  4. Fluent Bit tails the rotated log files (tracking byte offsets in SQLite Tail DB), parses the outer Docker JSON and inner application JSON,
  attaches container_id and container labels, filters com.clm.collect=true, buffers chunks to disk, and POSTs JSON batches to log-ingestion-gateway.
  5. Gateway enforces size/concurrency bounds, normalizes each event, selects routing key (logs.error for ERROR, logs.audit for audit category,
  else logs.application), publishes persistently to clm.logs.exchange, awaits RabbitMQ publisher confirms, and returns HTTP 200 (or 503 on broker
  failure, triggering Fluent Bit retry).
  6. RabbitMQ routes to durable clm.logs.queue or clm.logs.error.queue and delivers up to prefetch unacked messages to log-processor.
  7. Processor validates records, batches them, executes an idempotent transactional batch insert into PostgreSQL clm_logs, and issues manual AMQP
  Ack only after commit succeeds.
  8. Prometheus & Grafana continuously scrape all 5 Go services, Fluent Bit, RabbitMQ, PostgreSQL exporter, and cAdvisor; alerting rules fire on
  API errors/latency, ingestion/processing failures, queue backlog, broker/DB unavailability, and container resource saturation.
  ──────
  4. Event Schema & Database Design

  Canonical Log Event JSON Schema

    {
      "event_id": "01947c5d-8f1a-7b2e-9c3d-4e5f6a7b8c9d",
      "timestamp": "2026-12-18T03:15:22.418291Z",
      "service_name": "order-service",
      "environment": "local",
      "level": "INFO",
      "category": "audit",
      "message": "order confirmed",
      "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
      "span_id": "00f067aa0ba902b7",
      "correlation_id": "corr-9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
      "order_id": "ord-7c9e6679-7425-40de-944b-e07fc1f90ae7",
      "container_id": "a1b2c3d4e5f6...",
      "metadata": {
        "http_method": "POST",
        "http_route": "/api/v1/orders",
        "status_code": 201,
        "latency_ms": 42.7,
        "payment_id": "pay-1234",
        "amount_cents": 5400,
        "stream": "stdout"
      }
    }

  • Routing rule in Gateway:
      • level == "ERROR" -> logs.error
      • category == "audit" -> logs.audit
      • otherwise -> logs.application
  • Timestamps: Original app timestamp is preserved end-to-end; created_at in PostgreSQL records persistence time so end-to-end pipeline lag
  (created_at - timestamp) is directly queryable.

  PostgreSQL Table (clm_logs)

    CREATE TABLE IF NOT EXISTS clm_logs (
        id             BIGSERIAL PRIMARY KEY,
        event_id       UUID NOT NULL,
        timestamp      TIMESTAMPTZ NOT NULL,
        service_name   VARCHAR(64) NOT NULL,
        environment    VARCHAR(32) NOT NULL DEFAULT 'local',
        level          VARCHAR(16) NOT NULL,
        category       VARCHAR(32) NOT NULL DEFAULT 'application',
        message        TEXT NOT NULL,
        trace_id       VARCHAR(64),
        span_id        VARCHAR(32),
        correlation_id VARCHAR(64),
        order_id       VARCHAR(64),
        container_id   VARCHAR(64),
        metadata       JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT uq_clm_logs_event_id UNIQUE (event_id)
    );

  Indexes (balanced for write throughput vs incident query patterns):

  • uq_clm_logs_event_id — unique B-tree on event_id (enforces idempotent ON CONFLICT (event_id) DO NOTHING)
  • idx_clm_logs_timestamp — (timestamp DESC)
  • idx_clm_logs_service_ts — (service_name, timestamp DESC)
  • idx_clm_logs_level_ts — (level, timestamp DESC)
  • idx_clm_logs_trace_id — partial B-tree on (trace_id) WHERE trace_id IS NOT NULL
  • idx_clm_logs_correlation_id — partial B-tree on (correlation_id) WHERE correlation_id IS NOT NULL
  • idx_clm_logs_order_id — partial B-tree on (order_id) WHERE order_id IS NOT NULL
  • (Note: A blanket GIN index on metadata is intentionally omitted by default to minimize write amplification and WAL overhead during 500–1,000
  req/s bursts; this trade-off is documented for production tuning.)
  ──────
  5. Observability, Alerting & Cardinality Discipline

  • Strict low-cardinality labels: Only bounded values (service, method, route template like /api/v1/orders/{id}, status_class/status_code,
  operation, outcome, queue, routing_key, error_type). Never order_id, trace_id, correlation_id, event_id, or raw URLs.
  • Metrics coverage: All required application, gateway, processor, RabbitMQ (rabbitmq_prometheus), PostgreSQL (postgres_exporter), Fluent Bit
  (/api/v1/metrics/prometheus), and container (cadvisor) metrics.
  • Prometheus alert rules (deployments/prometheus/alerts.yml): All 10 required rules with explicitly documented prototype demo thresholds (not
  universal production SLOs).
  • Grafana dashboards (deployments/grafana/dashboards/): Auto-provisioned JSON dashboards for (1) Application Overview, (2) Centralized Logging
  Pipeline, (3) RabbitMQ Health, (4) Infrastructure Resource Utilization, and (5) Business Transaction Monitoring.
  ──────
  6. Known Prototype Boundaries (Tracked Upfront)

  To maintain honest engineering rigor, documentation will explicitly separate what is implemented/tested from known prototype limitations:

  • Single-node RabbitMQ and PostgreSQL (no quorum queues/HA clustering or multi-AZ failover).
  • In-memory bounded state in Order and Inventory services (business DB persistence is out of scope; PostgreSQL is dedicated to centralized logs).
  • Local Docker Desktop / macOS VM note: Fluent Bit tails /var/lib/docker/containers inside the Linux container VM; we will verify exact path
  access and cAdvisor behavior on your macOS ARM64 host in Phase 1/3 and document any runtime-specific notes.
  • Tail DB limitation: if Docker rotates and deletes log files faster than Fluent Bit drains them while down, deleted lines cannot be recovered
  from disk.
  ──────
  7. Incremental Implementation Roadmap (7 Phases)

  Each phase ends with automated tests, docker compose health verification, log inspection, and acceptance-criteria sign-off before moving on:

  1. Phase 1 — Architecture & Foundation
      • Initialize Go monorepo (clm-platform/ inside /Users/danialfahmi/learning/clm), go.mod, .env.example, .gitignore, Makefile.
      • Implement shared internal packages: internal/config, internal/models, internal/logger (JSON stdout + DEBUG sampling), internal/middleware
      (correlation/trace propagation, body limits, metrics), internal/telemetry.
      • Stand up core infrastructure in docker-compose.yml (RabbitMQ with least-privilege definitions + Prometheus plugin, PostgreSQL with init.sql
      schema/roles/retention function) and verify health.
  2. Phase 2 — Business Microservices
      • Implement order-service, payment-service, and inventory-service with full REST APIs, saga compensation, configurable latency/faults,
      structured JSON logging, and trace/correlation propagation.
      • Write unit & HTTP API tests; verify end-to-end order lifecycle in Docker Compose.
  3. Phase 3 — Centralized Logging Pipeline
      • Implement internal/messaging (auto-reconnecting AMQP client, confirms, mandatory handling, topology declaration).
      • Implement log-ingestion-gateway (backpressure, validation, normalization, deterministic event_id fallback, publisher confirms).
      • Configure Fluent Bit (fluent-bit.conf, parsers.conf, Lua metadata extractor, SQLite Tail DB, filesystem buffering).
      • Implement log-processor (micro-batching, pgxpool, idempotent upsert, manual ack after commit, retention cleanup).
      • Verify stdout -> Fluent Bit -> Gateway -> RabbitMQ -> Processor -> PostgreSQL end-to-end.
  4. Phase 4 — Monitoring, Alerting & Dashboards
      • Wire all Prometheus metrics across all 5 Go services, Fluent Bit, RabbitMQ, postgres_exporter, and cadvisor.
      • Configure prometheus.yml, alerts.yml (10 rules), and auto-provisioned Grafana with all 5 dashboards.
      • Verify scrape targets (UP), metric queries, and dashboard panels.
  5. Phase 5 — Reliability, Failure Recovery & Automated Test Suite
      • Finalize retry queue (clm.logs.retry.queue), DLQ (clm.logs.dlq), poison-message routing, DB-outage backpressure, and fault-injection hook
      for duplicate delivery testing.
      • Implement reproducible failure simulation scripts (scripts/failure-simulation/) covering Scenarios A, B, C, D, F, G.
      • Implement comprehensive unit + Docker Compose integration test suite (make test / make test-integration).
  6. Phase 6 — Load Generator, Benchmarking & Resource Optimization
      • Build the configurable Go load generator (scripts/load-test/) supporting 100 / 500 / 1,000 req/s (Double-Date simulation).
      • Tune Docker resource limits, batch sizes, prefetch, and pool sizes; run actual benchmarks on this machine and record real measured
      throughput, latency, queue depth, DB insert rate, and CPU/RAM usage.
  7. Phase 7 — Documentation, Runbooks & Interview Readiness
      • Write README.md, docs/architecture.md, docs/data-flow.md, docs/reliability.md, docs/troubleshooting.md, docs/runbook.md, docs/interview-
      guide.md, and a 10–15 minute demo script.

  ──────
  Ready for Your Review

  Before I begin Phase 1, please confirm:

  1. Does this architecture, schema, and 7-phase plan look good to proceed?
  2. Should the repository root live directly at /Users/danialfahmi/learning/clm/ (recommended, avoiding double nesting) or inside a subdirectory
  /Users/danialfahmi/learning/clm/clm-platform/?
  3. Which local Docker runtime are you running on macOS (e.g., Docker Desktop, OrbStack, or Colima), and would you like Grafana + the 5
  provisioned dashboards included in Phase 4?
────────────────────────────────────────────────────────────
> 1. yes
  2. in clm directory
  3. Docker Desktop, yes grafana should include phase 4