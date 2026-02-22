-- =============================================================
-- Heartbeat Monitoring System — Database Schema
-- =============================================================

CREATE TABLE IF NOT EXISTS heartbeat_records (
    id          SERIAL          PRIMARY KEY,
    customer_id VARCHAR(50)     NOT NULL,
    timestamp   TIMESTAMPTZ     NOT NULL,
    heart_rate  INTEGER         NOT NULL,
    is_anomaly  BOOLEAN         NOT NULL DEFAULT FALSE,
    ingested_at TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE(customer_id, timestamp)
);

-- Efficient time-range queries (most common access pattern)
CREATE INDEX IF NOT EXISTS idx_heartbeat_timestamp
    ON heartbeat_records (timestamp DESC);

-- Efficient per-customer queries
CREATE INDEX IF NOT EXISTS idx_heartbeat_customer
    ON heartbeat_records (customer_id);

-- Composite index for customer + time queries
CREATE INDEX IF NOT EXISTS idx_heartbeat_customer_timestamp
    ON heartbeat_records (customer_id, timestamp DESC);
