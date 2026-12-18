# Architecture Specification — Mini CLM Platform

Dokumen ini menjelaskan **System Design** lengkap Mini CLM Platform (Centralized Logging, Monitoring & Distributed Tracing) beserta batas isolasi jaringan, peran setiap komponen, topologi RabbitMQ, skema PostgreSQL, konfigurasi Fluent Bit, dan integrasi OpenTelemetry + Grafana Tempo.

---

## 1. High-Level System Architecture

```mermaid
flowchart TB
    client["Client / Go Load Generator"]

    subgraph appNet["clm-app-net (Business Microservices — Isolated from Broker & DB)"]
        direction LR
        order["Order Service (:8081)\nSaga Orchestrator + Bounded Store"]
        inv["Inventory Service (:8083)\nStock Validation + Reserve/Release"]
        pay["Payment Service (:8082)\nLatency, Decline & Timeout Sim"]
        order -->|"POST /api/v1/inventory/reserve & /release\n(W3C traceparent + X-Correlation-ID)"| inv
        order -->|"POST /api/v1/payments\n(W3C traceparent + X-Correlation-ID)"| pay
    end

    dockerLog["Docker Engine json-file Driver\n/var/lib/docker/containers/*/*-json.log\n(10m x 3 rotation + com.clm.* labels)"]

    subgraph pipeNet["clm-pipeline-net (Centralized Logging Pipeline)"]
        direction LR
        fb["Fluent Bit (:2020)\nTail + Lua + Grep + JSON Parser"]
        taildb[("SQLite Tail DB\n/fluent-bit/state/tail.db")]
        fsbuf[("Filesystem Buffer\n/fluent-bit/buffer (256M cap)")]
        gw["Go Log Ingestion Gateway (:8084)\nValidate, Normalize, Backpressure (64)"]
        rmq["RabbitMQ (:5672 / :15692)\nDurable Exchange, Queues, Retry & DLQ"]
        proc["Go Log Processor (:8085)\n4 Workers, Micro-Batch (100/500ms)"]
        pg[("PostgreSQL 16 (:5432)\nclm_logs + JSONB + Retention")]

        fb --- taildb
        fb --- fsbuf
        fb -->|"HTTP POST /api/v1/logs\n(JSON Batch + Bounded Retry)"| gw
        gw -->|"AMQP 0-9-1 Persistent\n(Publisher Confirms + Mandatory)"| rmq
        rmq -->|"AMQP Deliver (prefetch=200)\nManual Ack AFTER Commit"| proc
        proc -->|"pgxpool Single TX Batch\nON CONFLICT (event_id) DO NOTHING"| pg
    end

    subgraph monNet["clm-monitoring-net (Observability & 3-Pillar Correlation)"]
        direction TB
        tempo["Grafana Tempo (:4318 / :3200)\nOTLP Trace Store + Metrics Generator"]
        prom["Prometheus (:9090)\n11 Targets + 12 Alerts + Exemplars"]
        pgexp["Postgres Exporter (:9187)\nRead-Only pg_monitor"]
        cadv["cAdvisor (:8080)\nContainer CPU & Memory cgroups v2"]
        graf["Grafana (:3000)\n6 Provisioned Dashboards\nMetrics <-> Logs <-> Traces"]

        tempo -->|"Remote Write\n(Service Graph + RED Span Metrics)"| prom
        prom -->|"Scrape /metrics (5s)"| pgexp
        prom -->|"Scrape /metrics (5s)"| cadv
        prom -->|"Scrape /metrics (5s)"| tempo
        graf -->|"PromQL + Exemplars"| prom
        graf -->|"TraceQL + Service Map"| tempo
    end

    client -->|"POST /api/v1/orders\n(127.0.0.1:8081)"| order
    order -.->|"JSON stdout"| dockerLog
    inv -.->|"JSON stdout"| dockerLog
    pay -.->|"JSON stdout"| dockerLog
    dockerLog -->|"Read-Only Tail (:ro)\nNo docker.sock"| fb

    order -.->|"OTLP HTTP Spans (100%)"| tempo
    inv -.->|"OTLP HTTP Spans (100%)"| tempo
    pay -.->|"OTLP HTTP Spans (100%)"| tempo
    gw -.->|"OTLP HTTP Spans (20%)"| tempo
    proc -.->|"OTLP HTTP Spans (20%)"| tempo

    pgexp -->|"Read-Only Metrics"| pg
    graf -->|"Read-Only SQL/JSONB Log Search\n(clm_exporter)"| pg
    prom -.->|"Scrape /metrics (5s)"| order
    prom -.->|"Scrape /metrics (5s)"| inv
    prom -.->|"Scrape /metrics (5s)"| pay
    prom -.->|"Scrape /metrics (5s)"| fb
    prom -.->|"Scrape /metrics (5s)"| gw
    prom -.->|"Scrape /metrics (5s)"| rmq
    prom -.->|"Scrape /metrics (5s)"| proc
```

---

## 2. Penjelasan Detail Setiap Komponen

### A. Business Microservices Layer (`clm-app-net`)
Seluruh microservice bisnis terisolasi dari RabbitMQ dan PostgreSQL. Aplikasi **hanya** menulis log JSON terstruktur ke `stdout` via `internal/logger` (sampling `DEBUG` dapat dikonfigurasi, namun `ERROR` dan `AUDIT` tidak pernah di-drop) serta mengirim trace OTel secara asynchronous non-blocking.

| Komponen | Port / Exposure | Tanggung Jawab Utama | Guardrail & Reliabilitas |
| :--- | :--- | :--- | :--- |
| **Order Service** (`services/order-service`) | `8081` (`127.0.0.1:8081`) | Menerima order (`POST /api/v1/orders`, `GET /api/v1/orders/{id}`), menghasilkan UUID `order_id`, meneruskan `X-Correlation-ID` & W3C `traceparent`, mengorkestrasi `inventory.reserve` → `payment.authorize`, dan mengeksekusi kompensasi saga `inventory.release` bila payment gagal/timeout. | Bounded in-memory FIFO store (`ORDER_MAX_IN_MEMORY=50000`) agar tidak OOM saat load test; kompensasi memakai `context.WithoutCancel` dengan timeout 3s; request body limit `1 MiB`; graceful shutdown. |
| **Payment Service** (`services/payment-service`) | `8082` (internal only) | Mensimulasikan otorisasi pembayaran (`POST /api/v1/payments`) dengan latensi terkonfigurasi (`15–60ms`), rasio decline (`5%` → HTTP `402`), dan timeout gateway (`2%`, delay `3.5s` → HTTP `504`). | Context-aware delay (langsung batal jika caller timeout); mendukung flag deterministik (`simulate_failure`, `simulate_timeout`) untuk pengujian dan demo; menandai span OTel `STATUS_CODE_ERROR`. |
| **Inventory Service** (`services/inventory-service`) | `8083` (internal only) | Memvalidasi stok SKU, melakukan reservasi (`POST /api/v1/inventory/reserve`) dan pelepasan stok (`POST /api/v1/inventory/release`), serta mensimulasikan konflik stok (`3%` atau `SKU-CONFLICT` → HTTP `409`). | Operasi `reserve`/`release` bersifat **idempoten** per `order_id`, atomik dengan `sync.Mutex`, dan tracking reservasi dibatasi maksimal `50,000` entri untuk menjaga batas memori. |

---

### B. Centralized Logging Pipeline Layer (`clm-pipeline-net`)

| Komponen | Port / Exposure | Tanggung Jawab Utama | Guardrail & Reliabilitas |
| :--- | :--- | :--- | :--- |
| **Docker Engine `json-file` Driver** | Host runtime | Menangkap `stdout` container ke `/var/lib/docker/containers/<cid>/<cid>-json.log` dan menyuntikkan label container (`com.clm.collect`, `com.clm.service`, `com.clm.env`) ke field `attrs`. | Rotasi otomatis `max-size: 10m`, `max-file: 3` per container agar disk host tidak penuh. |
| **Fluent Bit** (`deployments/fluent-bit`) | `2020` (internal metrics) | Membaca file log container secara independen (`tail`), mengekstrak `container_id` & `attrs` lewat Lua (`enrich.lua`), memfilter hanya `com.clm.collect=true` (mencegah feedback loop), mem-parse inner JSON, mem-buffer ke disk, dan mengirim batch HTTP ke Gateway. | Read-only mount `/var/lib/docker/containers:ro` (**tanpa `/var/run/docker.sock`**); SQLite Tail DB (`/fluent-bit/state/tail.db`); filesystem buffer (`256M` cap, `max_chunks_up=128`); `Rotate_Wait 30`; `Retry_Limit False` dengan `Scheduler.Base 2` / `Scheduler.Cap 10`. |
| **Go Log Ingestion Gateway** (`services/log-ingestion-gateway`) | `8084` (internal only) | Layer integrasi HTTP-to-AMQP (`POST /api/v1/logs`). Memvalidasi & menormalisasi skema log, mempertahankan `timestamp` asli, menghasilkan UUIDv5 deterministik jika `event_id` kosong, menentukan routing key, dan menerbitkan ke RabbitMQ. | Semaphore konkurensi terbatas (`GATEWAY_MAX_IN_FLIGHT=64`); limit body `5 MiB`; **pipelined publisher confirms** + flag `mandatory=true`; hanya return HTTP `200` setelah broker mengonfirmasi semua pesan, atau HTTP `503` + `Retry-After` saat broker gagal (tidak pernah silent drop). |
| **RabbitMQ** (`deployments/rabbitmq`) | `5672` / `15692` (internal only) | Broker pesan durable yang memisahkan lonjakan traffic ingestion dari kecepatan tulis PostgreSQL, mengisolasi stream error (`clm.logs.error.queue`), menyediakan retry tertunda berbasis TTL, dan dead-letter queue (`clm.logs.dlq`). | Akun `guest` dihapus; least-privilege user (`clm_gateway` publish-only, `clm_processor` consume+retry/DLX only); `vm_memory_high_watermark=0.7`, `disk_free_limit=256MB`; plugin `rabbitmq_prometheus` aktif. |
| **Go Log Processor** (`services/log-processor`) | `8085` (internal metrics) | Worker consumer dengan 2 pool terpisah (`2 app workers` + `2 error workers`, `prefetch=200`). Memvalidasi pesan, mengumpulkan micro-batch (`100` event / `500ms`), menulis transaksional ke PostgreSQL, lalu mengirim manual AMQP `Ack`. | **Manual Ack hanya setelah `tx.Commit()`**; idempoten dengan `ON CONFLICT (event_id) DO NOTHING`; pesan rusak langsung `Nack(requeue=false)` → DLQ; saat PostgreSQL mati, batch ditahan **unacked** dengan exponential backoff (`500ms -> 10s`); background retention purger (`purge_expired_logs`). |
| **PostgreSQL 16** (`deployments/postgres`) | `5432` (internal only) | Penyimpanan log terpusat (`clm_logs`) yang mendukung pencarian cepat berdasarkan waktu, service, level, `trace_id`, `correlation_id`, `order_id`, dan metadata terstruktur `JSONB`. | Connection pooling (`pgxpool`, max 20 conn); role `clm_processor` (`INSERT/SELECT/DELETE` saja) dan `clm_exporter` (read-only `SELECT` + `pg_monitor`); retensi chunked `10,000` baris per transaksi. |

---

### C. Monitoring, Tracing & Visualization Layer (`clm-monitoring-net`)

| Komponen | Port / Exposure | Tanggung Jawab Utama | Guardrail & Reliabilitas |
| :--- | :--- | :--- | :--- |
| **Grafana Tempo** (`deployments/tempo`) | `4318` / `3200` (internal only) | Menerima distributed trace OTLP HTTP/gRPC dari kelima Go services, menyimpan trace block di volume `tempo_data`, serta menjalankan `metrics_generator` untuk membuat **Service Graph** dan **RED span metrics**. | Non-blocking export dari sisi aplikasi; retensi compactor `24h`; resource limit `0.75 CPU / 384 MiB RAM`; dipantau Prometheus via alert `TempoUnavailable`. |
| **Prometheus** (`deployments/prometheus`) | `9090` (`127.0.0.1:9090`) | Melakukan scraping 11 target setiap 5 detik, menyimpan **OpenMetrics Exemplars** (`--enable-feature=exemplar-storage`), menerima remote-write dari Tempo (`--web.enable-remote-write-receiver`), dan mengevaluasi 12 alerting rules. | Aturan ketat **low-cardinality labels** (dilarang memasukkan `order_id`, `trace_id`, atau raw URL sebagai label metrik); retensi TSDB `3d`. |
| **Postgres Exporter & cAdvisor** | `9187` / `8080` (internal only) | Mengekspos kesehatan koneksi/tuple PostgreSQL (`pg_up`, `pg_stat_activity_count`) dan konsumsi CPU/memory working set setiap container melalui cgroups v2 (`id=~"/docker/.+"`). | `postgres-exporter` memakai role read-only `clm_exporter`; `cadvisor` membaca cgroups langsung tanpa mount `docker.sock`. |
| **Grafana** (`deployments/grafana`) | `3000` (`127.0.0.1:3000`) | Visualisasi terpadu dengan 3 datasource auto-provisioned (**Prometheus**, **Tempo**, **PostgreSQL Logs**) dan 6 dashboard siap pakai termasuk **6. Observability Correlation (Metrics + Logs + Traces)**. | Sign-up & anonymous access dimatikan; akses ke PostgreSQL hanya read-only (`clm_exporter`); link dua arah antar Exemplar → Tempo → SQL Log Search → Tempo. |

---

## 3. RabbitMQ Exchange, Queue, Retry & DLQ Topology

```mermaid
flowchart LR
    gw["Go Log Ingestion Gateway\n(user: clm_gateway)"]
    exLogs["Exchange: clm.logs.exchange\n(type: topic, durable)"]
    qApp["Queue: clm.logs.queue\n(durable, DLX -> clm.logs.dlx)"]
    qErr["Queue: clm.logs.error.queue\n(durable, DLX -> clm.logs.dlx)"]
    procApp["Processor App Workers (x2)\n(prefetch=200, manual ack)"]
    procErr["Processor Error Workers (x2)\n(prefetch=200, manual ack)"]
    pg[("PostgreSQL clm_logs\nON CONFLICT DO NOTHING")]

    exRetry["Exchange: clm.logs.retry.exchange\n(type: topic, durable)"]
    qRetry["Queue: clm.logs.retry.queue\n(durable, x-message-ttl=10000ms)\nDLX -> clm.logs.exchange"]

    exDLX["Exchange: clm.logs.dlx\n(type: direct, durable)"]
    qDLQ["Queue: clm.logs.dlq\n(durable — Dead Letter Queue)"]

    gw -->|"Publisher Confirms + Mandatory"| exLogs
    exLogs -->|"logs.application\nlogs.audit"| qApp
    exLogs -->|"logs.error"| qErr

    qApp --> procApp
    qErr --> procErr

    procApp -->|"TX Commit OK -> Ack"| pg
    procErr -->|"TX Commit OK -> Ack"| pg

    procApp -.->|"Transient Record Error\n(x-retry-count < 5)"| exRetry
    procErr -.->|"Transient Record Error\n(x-retry-count < 5)"| exRetry
    exRetry -->|"routing key: #"| qRetry
    qRetry -->|"TTL Expired\n(Preserves Original Routing Key)"| exLogs

    procApp -.->|"Malformed JSON: Nack(requeue=false)\nOR Retries Exhausted (>=5)"| exDLX
    procErr -.->|"Malformed JSON: Nack(requeue=false)\nOR Retries Exhausted (>=5)"| exDLX
    exDLX -->|"logs.dlq"| qDLQ
```

**Penjelasan Isolasi Stream & Retry**:
- **`clm.logs.error.queue` dipisahkan** dari `clm.logs.queue` sehingga lonjakan ribuan log `INFO` tidak pernah menghambat persistensi dan alerting log `ERROR`.
- **`clm.logs.retry.queue` tidak mengatur `x-dead-letter-routing-key`**, sehingga saat TTL `10s` habis, RabbitMQ otomatis meneruskan pesan kembali ke `clm.logs.exchange` dengan **routing key aslinya** (`logs.error`, `logs.audit`, atau `logs.application`).
- **Tidak ada infinite requeue loop**: pesan malformed langsung masuk DLQ (`0` retry); error per-record dibatasi maksimal `5` retry lalu masuk DLQ beserta header diagnostik (`x-failure-reason`, `x-retry-count`, `x-original-queue`).

---

## 4. PostgreSQL Schema & Indexing Design (`clm_logs`)

```mermaid
erDiagram
    CLM_LOGS {
        BIGSERIAL id PK "Auto-increment primary key"
        UUID event_id UK "Unique constraint uq_clm_logs_event_id (Idempotency)"
        TIMESTAMPTZ timestamp "Indexed (DESC) — original app event time"
        VARCHAR_64 service_name "Composite index (service_name, timestamp DESC)"
        VARCHAR_32 environment "Deployment environment (local/staging/prod)"
        VARCHAR_16 level "Composite index (level, timestamp DESC)"
        VARCHAR_32 category "application | error | audit"
        TEXT message "Human-readable log summary"
        VARCHAR_64 trace_id "Partial B-tree index (WHERE NOT NULL)"
        VARCHAR_32 span_id "Active OTel span identifier"
        VARCHAR_64 correlation_id "Partial B-tree index (WHERE NOT NULL)"
        VARCHAR_64 order_id "Partial B-tree index (WHERE NOT NULL)"
        VARCHAR_64 container_id "Enriched by Fluent Bit from Docker log path"
        JSONB metadata "Structured domain & HTTP/container attributes"
        TIMESTAMPTZ created_at "PostgreSQL persistence timestamp (lag = created_at - timestamp)"
    }
```

Referensi SQL: [deployments/postgres/01-schema.sql](../deployments/postgres/01-schema.sql).
- `uq_clm_logs_event_id` memastikan `INSERT ... ON CONFLICT (event_id) DO NOTHING` mencegah duplikasi data pada pengiriman ulang (*at-least-once*).
- Partial index pada `trace_id`, `correlation_id`, dan `order_id` menghemat RAM/disk dengan tidak mengindeks nilai kosong.
- Index `GIN` global pada `metadata` sengaja tidak dipasang default untuk menghindari *write amplification* saat burst 1,000 req/s.

---

## 5. Network Isolation & Security Model

| Docker Network | Member Services | Tujuan Isolasi |
| :--- | :--- | :--- |
| `clm-app-net` | `order-service`, `payment-service`, `inventory-service`, `tempo` (OTLP ingest), `prometheus` (scrape) | Mengisolasi traffic e-commerce dari RabbitMQ dan PostgreSQL sambil mengizinkan OTLP export & scraping metrik. |
| `clm-pipeline-net` | `fluent-bit`, `log-ingestion-gateway`, `rabbitmq`, `rabbitmq-init`, `log-processor`, `postgres`, `postgres-exporter`, `tempo`, `prometheus`, `grafana` (read-only `clm_exporter`) | Jalur internal ingestion, buffering, pemrosesan, dan penyimpanan log. |
| `clm-monitoring-net` | `prometheus`, `tempo`, `grafana`, `postgres-exporter`, `cadvisor` | Jalur observabilitas (metrics, traces, dashboards). |

### Kebijakan Port & Least-Privilege Credentials
- **Expose ke `127.0.0.1` saja**: `order-service` (`8081`), `prometheus` (`9090`), `grafana` (`3000`).
- **Internal-only secara default**: `payment-service`, `inventory-service`, `log-ingestion-gateway`, `log-processor`, `fluent-bit`, `rabbitmq` (`5672`/`15672`), `postgres` (`5432`), `tempo` (`3200`/`4318`), `postgres-exporter`, `cadvisor`. Gunakan `docker-compose.debug.yml` (`make up-debug`) bila perlu akses debug lokal `127.0.0.1`.
- **RabbitMQ (`vhost: clm`, `guest` dihapus)**:
  - `clm_gateway`: `configure=^$`, `write=^clm\.logs\.exchange$`, `read=^clm\.logs\.exchange$`
  - `clm_processor`: `configure=^$`, `write=^(clm\.logs\.retry\.exchange|clm\.logs\.dlx)$`, `read=^(clm\.logs\.queue|clm\.logs\.error\.queue|clm\.logs\.dlq|clm\.logs\.retry\.queue)$`
- **PostgreSQL (`clm_logs_db`)**:
  - `clm_processor`: `INSERT, SELECT, DELETE` pada `clm_logs` + `EXECUTE` pada `purge_expired_logs()` (tidak bisa `DROP`/`ALTER`).
  - `clm_exporter`: `pg_monitor` + read-only `SELECT` pada `clm_logs`.

---

## 6. Fluent Bit Configuration Reference

File konfigurasi: [fluent-bit.conf](../deployments/fluent-bit/fluent-bit.conf), [parsers.conf](../deployments/fluent-bit/parsers.conf), [enrich.lua](../deployments/fluent-bit/enrich.lua).

| Directive | Nilai Konfigurasi | Fungsi & Alasan Arsitektur |
| :--- | :--- | :--- |
| `Flush` | `1` | Flush chunk setiap 1 detik untuk visibilitas log mendekati real-time. |
| `Scheduler.Base` / `Scheduler.Cap` | `2` / `10` | Membatasi retry backoff maksimal 10 detik agar recovery pasca-outage RabbitMQ selalu cepat. |
| `HTTP_Server` / `HTTP_Port` | `On` / `2020` | Mengekspos `/api/v1/metrics/prometheus` dan `/api/v1/health` untuk self-monitoring pipeline. |
| `storage.path` / `storage.type` | `/fluent-bit/buffer` / `filesystem` | Mem-buffer chunk ke persistent volume saat Gateway/RabbitMQ down tanpa OOM. |
| `storage.max_chunks_up` / `backlog.mem_limit` | `128` / `16M` | Membatasi jumlah chunk aktif di RAM baik saat operasi normal maupun replay pasca-restart. |
| `Path` + `Path_Key` | `/var/lib/docker/containers/*/*-json.log` + `log_file_path` | Menemukan log container otomatis dan memungkinkan `enrich.lua` mengekstrak `container_id` tanpa `docker.sock`. |
| `DB` + `DB.Sync` + `DB.locking` | `/fluent-bit/state/tail.db`, `Normal`, `true` | Menyimpan inode dan byte offset secara persisten lintas restart container Fluent Bit. |
| `Refresh_Interval` / `Rotate_Wait` | `5` / `30` | Mendeteksi container baru tiap 5s dan menunggu 30s untuk menyelesaikan pembacaan file yang baru dirotasi Docker. |
| `[FILTER] lua` (`enrich.lua`) | `enrich_container_metadata` | Mengekstrak `container_id` & `attrs` Docker secara dinamis tanpa hardcode nama aplikasi. |
| `[FILTER] grep` | `Regex clm_collect ^true$` | Hanya mengirim log business microservices; mencegah circular log storm dari komponen pipeline. |
| `[FILTER] parser` (`app_json`) | `Reserve_Data On`, `Preserve_Key Off` | Mem-parse JSON `stdout` sambil mempertahankan metadata container & `timestamp` asli. |
| `[OUTPUT] http` + `Json_Date_Key` | `log-ingestion-gateway:8084`, `fluentbit_ingested_at` | Batch HTTP keep-alive (`Workers 2`); key tanggal terpisah agar `timestamp` asli aplikasi tidak tertimpa. |
| `Retry_Limit` + `storage.total_limit_size` | `False` + `256M` | Retry tanpa batas pada HTTP 5xx (e.g., `503`), namun dibatasi kuota disk 256 MB demi keamanan host. |

---

## 7. Service API Contracts

- **Order Service (`:8081`)**: `POST /api/v1/orders` (`201`/`400`/`402`/`409`/`502`/`504`), `GET /api/v1/orders/{id}` (`200`/`404`), `GET /health`, `GET /ready`, `GET /metrics`.
- **Payment Service (`:8082`)**: `POST /api/v1/payments` (`200`/`400`/`402`/`504`), `GET /health`, `GET /ready`, `GET /metrics`.
- **Inventory Service (`:8083`)**: `POST /api/v1/inventory/reserve` (`200`/`400`/`409`), `POST /api/v1/inventory/release` (`200`/`400`), `GET /health`, `GET /ready`, `GET /metrics`.
- **Log Ingestion Gateway (`:8084`)**: `POST /api/v1/logs` (`200` setelah broker confirm, `400`, `413`, `503` + `Retry-After`), `GET /health`, `GET /ready`, `GET /metrics`.
- **Log Processor (`:8085`)**: `GET /health`, `GET /ready` (PostgreSQL `Ping` + worker RabbitMQ aktif > 0), `GET /metrics`.
