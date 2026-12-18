-- =============================================================================
-- Mini CLM Platform - PostgreSQL Schema & Indexes
-- =============================================================================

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

-- Time-ordered log scans
CREATE INDEX IF NOT EXISTS idx_clm_logs_timestamp
    ON clm_logs (timestamp DESC);

-- Composite indexes optimize service/severity + time-window queries
CREATE INDEX IF NOT EXISTS idx_clm_logs_service_ts
    ON clm_logs (service_name, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_clm_logs_level_ts
    ON clm_logs (level, timestamp DESC);

-- Partial indexes reduce index memory/storage overhead for optional identifiers
CREATE INDEX IF NOT EXISTS idx_clm_logs_trace_id
    ON clm_logs (trace_id)
    WHERE trace_id IS NOT NULL AND trace_id <> '';

CREATE INDEX IF NOT EXISTS idx_clm_logs_correlation_id
    ON clm_logs (correlation_id)
    WHERE correlation_id IS NOT NULL AND correlation_id <> '';

CREATE INDEX IF NOT EXISTS idx_clm_logs_order_id
    ON clm_logs (order_id)
    WHERE order_id IS NOT NULL AND order_id <> '';

-- Bounded-chunk retention cleanup function to avoid long table locks and WAL spikes.
-- In high-volume production systems, range partitioning by day + DROP TABLE is preferred.
CREATE OR REPLACE FUNCTION purge_expired_logs(
    retention_interval INTERVAL DEFAULT INTERVAL '7 days',
    batch_size         INT DEFAULT 10000
) RETURNS INT
LANGUAGE plpgsql
AS $$
DECLARE
    deleted_count INT := 0;
BEGIN
    WITH expired AS (
        SELECT id
        FROM clm_logs
        WHERE timestamp < NOW() - retention_interval
        ORDER BY id
        LIMIT batch_size
    )
    DELETE FROM clm_logs
    WHERE id IN (SELECT id FROM expired);

    GET DIAGNOSTICS deleted_count = ROW_COUNT;
    RETURN deleted_count;
END;
$$;
