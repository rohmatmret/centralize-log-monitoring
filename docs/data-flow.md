# Data Flow Specification — Mini CLM Platform

Dokumen ini menggambarkan alur data end-to-end pada tiga jalur utama: **(1) Transaksi Bisnis & Kompensasi Saga**, **(2) Centralized Logging Pipeline**, dan **(3) Korelasi 3 Pilar Observabilitas (Metrics ↔ Traces ↔ Logs)**.

---

## 1. End-to-End Log Record Lifecycle

```mermaid
flowchart LR
    s1["1. Go Microservices\nEmit 1-line JSON to stdout\nUUIDv7 event_id + trace_id + span_id\n(DEBUG sampled; ERROR/AUDIT always kept)"]
    s2["2. Docker json-file Driver\nWrap JSON envelope + attrs labels\ncom.clm.collect / service / env\nRotation: 10m x 3"]
    s3["3. Fluent Bit\nTail DB (inode+offset)\nLua enrich -> Grep opt-in\nJSON parse -> FS Buffer (256M)"]
    s4["4. Go Ingestion Gateway\nSemaphore (64) + MaxBody (5MiB)\nNormalize + UUIDv5 fallback\nRoute: error | audit | application"]
    s5["5. RabbitMQ\nPublisher Confirms + Mandatory\nDurable clm.logs.queue &\nclm.logs.error.queue"]
    s6["6. Go Log Processor\n2 App + 2 Error Workers (prefetch=200)\nValidate -> Micro-Batch (100 / 500ms)\nManual Ack AFTER TX Commit"]
    s7[("7. PostgreSQL clm_logs\nON CONFLICT (event_id) DO NOTHING\nIndexed timestamp, service, level,\ntrace_id, correlation_id, order_id, JSONB")]

    s1 --> s2 --> s3 -->|"HTTP POST /api/v1/logs\n(200 only after broker confirm)"| s4 -->|"AMQP Persistent"| s5 -->|"AMQP Deliver"| s6 -->|"pgxpool Batch TX"| s7
```

**Penjelasan Transformasi Data per Tahap**:
1. **Go Microservices (`internal/logger`)**: Mengeluarkan event JSON kanonik dengan `event_id` (UUIDv7) dan `timestamp` UTC RFC3339Nano. `DEBUG` di-sample secara lock-free (`LOG_DEBUG_SAMPLE_RATE=0.2`), sedangkan `INFO`, `WARN`, `ERROR`, dan `AUDIT` tidak pernah di-drop.
2. **Docker Runtime**: Membungkus `stdout` menjadi envelope `{"log":"...","stream":"stdout","attrs":{"com.clm.collect":"true",...},"time":"..."}`.
3. **Fluent Bit**: `tail` membaca perubahan file dan mencatat offset di SQLite `tail.db`; `enrich.lua` mengambil `container_id` dari path file; `grep` membuang container non-bisnis; `parser` memecah field `log` tanpa menimpa `timestamp`; chunk ditulis ke `/fluent-bit/buffer` sebelum dikirim via HTTP POST.
4. **Go Log Ingestion Gateway**: Mengamankan memori lewat semaphore `64` in-flight & `MaxBytesReader 5 MiB`, menormalisasi schema (membuat UUIDv5 deterministik jika `event_id` tidak ada), memetakan routing key (`logs.error`, `logs.audit`, `logs.application`), dan menunggu **publisher confirms** RabbitMQ sebelum mengembalikan HTTP `200`.
5. **RabbitMQ**: Menyimpan pesan persistent di queue durable untuk meredam burst traffic dan menjaga ketersediaan saat DB atau consumer terganggu.
6. **Go Log Processor**: Pesan malformed langsung di-`Nack(requeue=false)` menuju DLQ. Pesan valid dikumpulkan menjadi micro-batch (`100` event / `500ms`), disimpan dalam satu transaksi PostgreSQL, dan di-`Ack` ke RabbitMQ hanya setelah `tx.Commit()` sukses.
7. **PostgreSQL (`clm_logs`)**: Menyimpan record secara idempoten dengan `created_at` otomatis untuk mengukur pipeline lag (`created_at - timestamp`).

---

## 2. E-Commerce Order Saga & Distributed Trace Propagation

Diagram berikut menunjukkan bagaimana `X-Correlation-ID` dan W3C `traceparent` (`00-<trace_id>-<span_id>-01`) diteruskan di seluruh microservice, termasuk skenario **kompensasi saga** ketika otorisasi pembayaran gagal atau timeout.

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client / LoadGen
    participant Order as Order Service (:8081)
    participant Inv as Inventory Service (:8083)
    participant Pay as Payment Service (:8082)
    participant Tempo as Grafana Tempo (:4318)

    Client->>Order: POST /api/v1/orders (X-Correlation-ID)
    Note over Order: Start OTel Server Span (root trace_id) and bind trace_id/span_id/order_id to logger ctx

    Order->>Inv: POST /api/v1/inventory/reserve (traceparent + X-Correlation-ID)
    Note over Inv: Child Span POST /api/v1/inventory/reserve — Log INFO "inventory reserved"
    Inv-->>Order: 200 OK (reservation_id)

    Order->>Pay: POST /api/v1/payments (traceparent + X-Correlation-ID)
    Note over Pay: Child Span POST /api/v1/payments — Simulate latency, decline, or timeout

    alt Payment Authorized (200 OK)
        Pay-->>Order: 200 OK (payment_id)
        Note over Order: Mark CONFIRMED + Log AUDIT "order confirmed"
        Order-->>Client: 201 Created (order_id, payment_id, trace_id)
    else Payment Declined (402) or Gateway Timeout (504)
        Pay-->>Order: 402 / 504 (STATUS_CODE_ERROR)
        Note over Order: Span Event: saga.inventory_compensation_triggered
        Order->>Inv: POST /api/v1/inventory/release (detached 3s ctx, same trace_id)
        Note over Inv: Child Span POST /api/v1/inventory/release — Log AUDIT "inventory reservation released"
        Inv-->>Order: 200 OK (RELEASED)
        Note over Order: Log ERROR + AUDIT "order failed; inventory released"
        Order-->>Client: 402 / 504 (order_id, trace_id, failure_reason)
    end

    Order-->>Tempo: Async OTLP Spans (root + 2-3 client spans)
    Inv-->>Tempo: Async OTLP Spans (reserve + optional release)
    Pay-->>Tempo: Async OTLP Span (authorize)
```

Satu query SQL di PostgreSQL langsung merekonstruksi kronologi saga lintas 3 microservice menggunakan `trace_id` atau `correlation_id`:

```sql
SELECT timestamp, service_name, level, category, span_id, order_id, container_id, message
FROM clm_logs
WHERE trace_id = '<trace-id>'
ORDER BY timestamp ASC;
```

---

## 3. Three-Pillar Observability Correlation (Metrics ↔ Traces ↔ Logs)

```mermaid
flowchart LR
    subgraph apps["Instrumented Go Services (5 Services)"]
        svc["HTTP Middleware + OTel SDK + Structured Logger\nShared W3C trace_id across ALL 3 Signals"]
    end

    subgraph metrics["Pillar 1: Metrics (Prometheus)"]
        prom["Prometheus (:9090)\nRED Metrics + Pipeline Metrics\nOpenMetrics Exemplars (trace_id)"]
    end

    subgraph traces["Pillar 2: Distributed Traces (Tempo)"]
        tempo["Grafana Tempo (:3200 / :4318)\n7-Span Saga Waterfall\nmetrics_generator: Service Graph & Span Metrics"]
    end

    subgraph logs["Pillar 3: Centralized Logs (PostgreSQL)"]
        pg[("PostgreSQL clm_logs\nIndexed trace_id, span_id,\ncorrelation_id, order_id, JSONB")]
    end

    subgraph ui["Unified Root-Cause Analysis (Grafana Dashboard 6)"]
        rca["Grafana (:3000)\n1. Detect latency/error spike in Metrics\n2. Click Exemplar dot -> Open Tempo Waterfall\n3. Search clm_logs by trace_id/order_id/JSONB\n4. Click trace_id link -> Jump back to Tempo"]
    end

    svc -->|"Scraped /metrics + Exemplars"| prom
    svc -->|"Async OTLP HTTP Spans"| tempo
    svc -->|"stdout -> Fluent Bit -> GW -> RMQ -> Proc"| pg

    tempo -->|"Remote Write\n(traces_service_graph_* & traces_spanmetrics_*)"| prom
    prom <-->|"Exemplar trace_id <-> tracesToMetrics"| rca
    tempo <-->|"TraceQL Waterfall & Service Map"| rca
    pg <-->|"Read-Only SQL/JSONB Search (clm_exporter)"| rca
```

---

## 4. Timestamp Preservation & End-to-End Lag Measurement

- **Application `timestamp`**: Dicatat oleh `internal/logger` dalam UTC RFC3339Nano, dijaga tidak tertimpa oleh Fluent Bit (`Time_Keep On`, `Json_Date_Key fluentbit_ingested_at`), dinormalisasi ke UTC oleh Gateway, dan disimpan di `clm_logs.timestamp`.
- **Persistence `created_at`**: Dicatat oleh PostgreSQL (`NOW()`) saat transaksi batch commit.
- **Query pengukuran pipeline lag (p50 & p95)**:
  ```sql
  SELECT
      percentile_cont(0.50) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (created_at - timestamp))) AS p50_lag_sec,
      percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (created_at - timestamp))) AS p95_lag_sec
  FROM clm_logs
  WHERE created_at > NOW() - INTERVAL '10 minutes';
  ```

---

## 5. Prometheus Targets & Low-Cardinality Policy

Prometheus melakukan scraping terhadap **11 target** setiap 5 detik:
- **Business Services**: `order-service:8081`, `payment-service:8082`, `inventory-service:8083`
- **Logging Pipeline**: `log-ingestion-gateway:8084`, `log-processor:8085`, `fluent-bit:2020`
- **Infrastructure & Tracing**: `rabbitmq:15692`, `postgres-exporter:9187`, `cadvisor:8080`, `tempo:3200`, `prometheus:9090`

Kebijakan kardinalitas label:
- **Label yang diizinkan**: `service`, `method`, `route` (template Go 1.22+ seperti `/api/v1/orders/{id}`), `status_code`, `status_class`, `operation`, `outcome`, `queue`, `routing_key`, `error_type`, `source_service`, `level`.
- **Label yang dilarang**: `order_id`, `trace_id`, `span_id`, `correlation_id`, `event_id`, `customer_id`, dan raw URL path. Identifier ber-kardinalitas tinggi seperti `trace_id` hanya boleh dibawa melalui **Exemplars**, **Logs**, dan **Traces**.
