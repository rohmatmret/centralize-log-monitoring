# Reliability, Failure Recovery & Benchmark Report

Dokumen ini menjelaskan kontrak reliabilitas **at-least-once + idempotent persistence**, perbedaan **Publisher Confirms** vs **Consumer Acknowledgements**, mekanisme backpressure dan retry/DLQ, serta hasil pengujian failure simulation (`A–G`) dan benchmark terukur (`100 / 500 / 1,000 req/s`).

---

## 1. Publisher Confirms vs. Consumer Acknowledgements (At-Least-Once + Idempotency)

```mermaid
sequenceDiagram
    autonumber
    participant FB as Fluent Bit (FS Buffer)
    participant GW as Log Ingestion Gateway
    participant RMQ as RabbitMQ (Durable Queues)
    participant Proc as Log Processor
    participant PG as PostgreSQL (UNIQUE event_id)

    Note over FB,RMQ: Segment 1: PUBLISHER CONFIRMS (Producer -> Broker)
    FB->>GW: HTTP POST /api/v1/logs (Batch N records)
    GW->>RMQ: Basic.Publish (Persistent, Mandatory=true)
    alt Broker Accepts & Persists All N Messages
        RMQ-->>GW: Publisher Confirm ACK (xN)
        GW-->>FB: HTTP 200 OK
        Note over FB: Safe to delete buffered chunk from disk
    else RabbitMQ Down / NACK / Unroutable Return
        RMQ--xGW: Confirm Error / Basic.Return / Disconnected
        GW-->>FB: HTTP 503 Service Unavailable (Retry-After: 1)
        Note over FB: Retain chunk in /fluent-bit/buffer & retry (2s..10s cap)
    end

    Note over RMQ,PG: Segment 2: CONSUMER ACKNOWLEDGEMENTS (Broker -> Consumer)
    RMQ->>Proc: Basic.Deliver (prefetch=200, autoAck=false)
    Proc->>PG: BEGIN TX -> INSERT ... ON CONFLICT (event_id) DO NOTHING -> COMMIT
    alt Normal Path (Commit OK)
        PG-->>Proc: TX Committed
        Proc->>RMQ: Basic.Ack (Message deleted from queue)
    else Crash AFTER DB Commit, BEFORE AMQP Ack (Scenario F)
        PG-->>Proc: TX Committed (Row saved)
        Note over Proc: Process crashes before Basic.Ack!
        RMQ->>Proc: Redeliver same message (redelivered=true)
        Proc->>PG: INSERT ... ON CONFLICT (event_id) DO NOTHING
        PG-->>Proc: 0 rows inserted (Duplicate safely ignored)
        Proc->>RMQ: Basic.Ack (Queue clean, strictly 1 DB row)
    end
```

### Ringkasan Kontrak Delivery
- **Publisher Confirms (`Gateway -> RabbitMQ`)**: Menjamin broker menerima, merutekan (`mandatory=true`), dan mencatat pesan persistent ke queue durable sebelum Gateway mengembalikan HTTP `200` ke Fluent Bit.
- **Consumer Acknowledgements (`RabbitMQ -> Processor`)**: Menjamin pesan hanya dihapus dari RabbitMQ setelah transaksi PostgreSQL (`tx.Commit()`) berhasil.
- **Mengapa At-Least-Once + Idempotency (bukan klaim "Exactly-Once")**: Tanpa distributed two-phase commit antara AMQP broker dan database relasional, crash dapat terjadi di antara `tx.Commit()` dan `Basic.Ack`. Sistem menerima redelivery tersebut dan menjamin **effectively-once storage** melalui `UNIQUE (event_id)` + `ON CONFLICT (event_id) DO NOTHING`.

---

## 2. Log Processor Error Handling, Backpressure, Retry & DLQ Decision Flow

```mermaid
flowchart TD
    inMsg["Receive AMQP Delivery\n(manual ack, prefetch=200)"]
    valid{"Valid JSON &\nCanonical Schema?"}
    nackDLQ["Nack(multiple=false, requeue=false)\nBroker DLX -> clm.logs.dlq\n(Zero Retry Loop)"]
    batch["Append to Micro-Batch\nFlush at 100 events OR 500ms"]
    tx{"PostgreSQL TX\nInsertBatch Succeeds?"}
    ackAll["Ack(false) all messages\nRecord inserted & duplicates skipped"]
    ping{"PostgreSQL\nrepo.Ping() OK?"}
    hold["DB Outage Mode (Scenario C)\nHOLD batch UNACKNOWLEDGED\nExponential backoff 500ms -> 10s\nRetry InsertBatch until DB recovers"]
    isolate["DB Up: Isolate per-record TX\nAck healthy records"]
    retryChk{"x-retry-count\n< MaxRetries (5)?"}
    pubRetry["Publish to clm.logs.retry.exchange\n(x-retry-count + 1, confirm)\nTTL 10s -> redeliver to clm.logs.exchange\nThen Ack original"]
    pubDLQ["Publish to clm.logs.dlx -> clm.logs.dlq\nAttach x-failure-reason, x-retry-count\n(Confirm) Then Ack original"]

    inMsg --> valid
    valid -->|"No (Poison Pill)"| nackDLQ
    valid -->|"Yes"| batch
    batch --> tx
    tx -->|"Yes"| ackAll
    tx -->|"No"| ping
    ping -->|"No (DB Down)"| hold
    hold -->|"DB Recovers & Commit OK"| ackAll
    ping -->|"Yes (Isolated Error)"| isolate
    isolate -->|"Failing Record"| retryChk
    retryChk -->|"Yes"| pubRetry
    retryChk -->|"No (Budget Exhausted)"| pubDLQ
```

---

## 3. Outage Buffering & Recovery Boundaries (Scenarios B, C, D, G)

```mermaid
flowchart LR
    apps["Business Services\n(Order / Payment / Inventory)\n100% Unaffected by Logging Outages"]
    fb["Fluent Bit\nScenario B: Buffers in /fluent-bit/buffer (256M)\nScenario G: Offsets saved in /fluent-bit/state/tail.db"]
    gw["Go Ingestion Gateway\nScenario B: Returns HTTP 503 (never silent 200)\nOverload: Semaphore (64) sheds with 503"]
    rmq["RabbitMQ Durable Queues\nScenario C (PG Down): Holds UNACKED deliveries\nScenario D (Processor Down): Absorbs READY backlog"]
    proc["Go Log Processor\nScenario C: Backoff retry without DLQ flood\nScenario F: Idempotent ON CONFLICT"]
    pg[("PostgreSQL clm_logs\nRecovers with 0% loss\n& 0% duplicates")]

    apps --> fb --> gw --> rmq --> proc --> pg
```

| Failure Mode | Immediate Pipeline Behavior | Recovery Mechanism |
| :--- | :--- | :--- |
| **RabbitMQ Down (Scenario B)** | Gateway fails publish confirms, returns HTTP `503` + `Retry-After: 1`. Fluent Bit retains chunks in `/fluent-bit/buffer` (up to `256M`) and retries (`Scheduler.Base 2`, `Scheduler.Cap 10`). | Gateway's `ConfirmPublisher` reconnect loop restores AMQP channels; Fluent Bit flushes all buffered chunks automatically in `<= 10s`. |
| **PostgreSQL Down (Scenario C)** | Processor batch `InsertBatch` fails and `repo.Ping` fails. Workers **hold deliveries unacknowledged** (bounded by `prefetch=200`) and retry with exponential backoff (`500ms -> 10s`), avoiding false DLQ flooding and CPU-burning requeue loops. | When PostgreSQL recovers, the held batch commits atomically, messages are acked, and consumption resumes. |
| **Log Processor Down (Scenario D)** | Gateway continues confirming logs into durable `clm.logs.queue` and `clm.logs.error.queue`; RabbitMQ absorbs the backlog on disk/RAM. | Starting `log-processor` drains the backlog across 4 bounded workers (`2 app + 2 error`). |
| **Malformed / Poison Message** | Processor fails JSON unmarshal or schema `Normalize()`. Immediately calls `Nack(multiple=false, requeue=false)`. | Broker routes directly via `clm.logs.dlx` to `clm.logs.dlq` with zero retry loops. |
| **Tempo Down** | OTel `BatchSpanProcessor` fills bounded queue (`2048` spans) and drops excess spans non-blockingly. | Business APIs, structured logs, and Prometheus metrics remain 100% operational; alert `TempoUnavailable` fires after 30s. |
| **Fluent Bit Restart (Scenario G)** | Persistent SQLite Tail DB (`/fluent-bit/state/tail.db`) preserves per-file inode and byte offset; `/fluent-bit/buffer` preserves unflushed chunks. | Agent resumes from the saved offset without re-reading historical logs; any edge-case re-read is deduplicated by `event_id`. |

### Known Limitation: Docker Log Rotation During Prolonged Agent Outage
If Fluent Bit is stopped long enough for Docker's `json-file` log driver (`max-size: 10m`, `max-file: 3` = 30 MB per container) to rotate and **delete** older log files before Fluent Bit restarts, those deleted lines cannot be recovered from disk. Mitigations in production include larger rotation budgets, alerting on Fluent Bit liveness (`up{job="fluent-bit"} == 0`), and tuning `Rotate_Wait`.

---

## 4. Verified Failure Simulation Results

Executed live via `./scripts/failure-simulation/run-scenarios.sh A B C D F G` against the secured default Docker Compose stack:

- **Scenario A (Normal Operation)**: `POST /api/v1/orders` returned `201` (confirmed) and `402` (simulated decline with saga inventory release); **12** correlated log rows across all **3** business microservices persisted in PostgreSQL; Prometheus counters active.
- **Scenario B (RabbitMQ Unavailable)**: Stopped `clm-rabbitmq`; Gateway returned **HTTP 503** (zero silent 200s); Fluent Bit retried (`fluentbit_output_retries_total` incremented) and buffered chunks on disk; after restarting RabbitMQ, all outage-window logs persisted cleanly in PostgreSQL within `<= 10s`.
- **Scenario C (PostgreSQL Unavailable)**: Stopped `clm-postgres`; RabbitMQ held **38 messages unacknowledged** (`clm.logs.queue unacked=34`, `clm.logs.error.queue unacked=4`) with zero drops and zero DLQ pollution; after restarting PostgreSQL, Processor automatically recovered and persisted all **24** outage-window correlation rows.
- **Scenario D (Consumer Unavailable)**: Stopped `clm-log-processor`; 25 concurrent orders grew RabbitMQ ready backlog to **118 messages** (`102 app`, `16 error`); restarting `clm-log-processor` drained both queues back to **0** and persisted all **100** logs.
- **Scenario F (Duplicate Delivery & Crash-Before-Ack)**: Identical `event_id` delivered twice persisted strictly **1 row** in `clm_logs` (`log_persistence_duplicates_skipped_total = 1`). Unit test `TestProcessorSimulatedCrashBeforeAckPreventsDuplicates` additionally verified crash-after-DB-commit-before-AMQP-Ack redelivery produces zero duplicate rows.
- **Scenario G (Fluent Bit Restart & Tail DB)**: Confirmed persistent `/fluent-bit/state/tail.db` (16 KB); restarted `clm-fluent-bit`; pre-restart row count remained unchanged (`4 -> 4`, zero duplicates) and post-restart logs persisted normally (`4` rows).

---

## 5. Measured Benchmark & Resource Utilization Report (Scenario E)

Measured on macOS ARM64 (Apple Silicon, Docker Desktop) using `./scripts/benchmark/run-benchmark.sh 100 500 1000` (`15s` active send burst per tier, default payment latency `15–60ms`, `5%` payment decline, `2%` `3.5s` payment timeout, `3%` inventory conflict, Docker Compose CPU/memory limits enforced):

| Target RPS | Total Orders (`15s` send) | Send Rate / Overall Rate (incl. `3.5s` tail) | Latency p50 / p95 / p99 | 2xx / 4xx / 5xx / NetErr | Gateway Confirmed | Processor Persisted | PostgreSQL Verified (`clm_logs`) | Peak RabbitMQ Depth | Queue Drain Time |
| :--- | ---: | :---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: |
| **100 req/s** | 1,499 | 99.9 / 82.8 req/s | 38.6 / 60.7 / 3501.9 ms | 1362 / 107 / 30 / 0 | 6,460 | 6,460 | **6,460** (100%) | 46 | 3s |
| **500 req/s** | 7,500 | 500.0 / 406.1 req/s | 38.8 / 60.6 / 3501.8 ms | 6756 / 583 / 161 / 0 | 32,528 | 32,528 | **32,528** (100%) | 151 | 3s |
| **1,000 req/s** | 14,990 | 999.3 / 811.1 req/s | 39.1 / 60.8 / 3502.0 ms | 13513 / 1186 / 291 / 0 | 64,950 | 64,950 | **64,950** (100%) | 565 | 3s |

### Container Resource Utilization & Storage Footprint

| Container | Configured Limits (CPU / RAM) | Measured RAM at 100 RPS | Measured RAM at 500 RPS | Measured RAM at 1,000 RPS | 1m Avg CPU During Bench |
| :--- | :---: | ---: | ---: | ---: | ---: |
| `clm-order-service` | 0.75 / 192 MiB | 15.1 MiB | 32.9 MiB | 53.3 MiB (27.7%) | 0.057 cores |
| `clm-payment-service` | 0.50 / 128 MiB | 15.6 MiB | 19.0 MiB | 23.9 MiB (18.7%) | 0.031 cores |
| `clm-inventory-service` | 0.50 / 128 MiB | 14.5 MiB | 19.7 MiB | 29.9 MiB (23.3%) | 0.021 cores |
| `clm-fluent-bit` | 0.50 / 128 MiB | 31.2 MiB | 52.1 MiB | 60.5 MiB (47.3%) | — |
| `clm-log-ingestion-gateway` | 0.75 / 192 MiB | 15.1 MiB | 19.0 MiB | 23.0 MiB (12.0%) | 0.026 cores |
| `clm-rabbitmq` | 1.00 / 512 MiB | 173.1 MiB | 179.9 MiB | 241.3 MiB (47.1%) | ~0.44–0.59 cores (flush) |
| `clm-log-processor` | 1.00 / 256 MiB | 15.5 MiB | 18.4 MiB | 17.2 MiB (6.7%) | 0.041 cores |
| `clm-postgres` | 1.00 / 512 MiB | 36.6 MiB | 62.5 MiB | 114.5 MiB (22.4%) | — |

**PostgreSQL Storage Footprint (104,167 total rows in `clm_logs`)**: **78 MB** total (`47 MB` table heap + `31 MB` across 7 indexes, ~`785 bytes/row`).

---

## 6. Resource & Cost Optimization Trade-Offs

| Optimization | Throughput | Latency | Memory | Storage / Cost |
| :--- | :--- | :--- | :--- | :--- |
| **DEBUG Log Sampling (`LOG_DEBUG_SAMPLE_RATE=0.2`)** | Reduces pipeline load by up to 80% on noisy debug streams | Slightly lower tail latency under surge | Lower Fluent Bit & broker RAM | Directly cuts PostgreSQL & broker disk I/O (ERROR & AUDIT are **never** sampled) |
| **Micro-Batching (`BATCH_SIZE=100`, `FLUSH=500ms`)** | 10–30x higher PostgreSQL insert rate vs 1-tx-per-row | Adds up to `500ms` persistence delay at low volume | Bounded (`workers x batch_size`) | Cuts PostgreSQL WAL fsync overhead dramatically |
| **Pipelined Publisher Confirms (Gateway)** | 1 RTT per Fluent Bit batch instead of N RTTs | Cuts gateway p95 from ~50ms to <5ms | Tiny deferred-confirm slice | Preserves full broker durability guarantee |
| **RabbitMQ Prefetch (`200`) + Bounded Workers (`2+2`)** | Keeps workers saturated without starving error lane | Low queueing latency | Prevents unbounded consumer heap growth | Protects PostgreSQL from connection/lock storms |
| **PostgreSQL `pgxpool` (`MaxConns=20`) + Partial Indexes** | Eliminates TCP/TLS handshake churn | Faster transactional commits | Predictable PG backend memory | Partial indexes avoid indexing empty `trace_id`/`order_id` values; omitting blanket JSONB GIN cuts write IOPS |
| **Fluent Bit Filesystem Buffering (`max_chunks_up=128`)** | Absorbs broker outages without dropping logs | No extra steady-state latency | Caps agent RAM cleanly | Bounded disk cap (`256M`) avoids host disk exhaustion |
| **Log Retention (`purge_expired_logs`, `7 days`, `10k` chunk)** | Bounded deletes prevent long table locks | Avoids query degradation from unbounded growth | Keeps hot indexes in PG shared buffers | Caps long-term storage growth (in production, replace with daily range partitions + `DROP TABLE`) |
