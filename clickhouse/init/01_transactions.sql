CREATE DATABASE IF NOT EXISTS events;

-- Target table for the Go sink (Kafka -> go-sink -> ClickHouse).
-- ReplacingMergeTree dedups rows with the same sorting key at merge time,
-- so a replayed batch (at-least-once delivery) does not create duplicates
-- once parts are merged. Use `FROM events.transactions FINAL` for exact reads.
CREATE TABLE IF NOT EXISTS events.transactions
(
    event_id        String,
    transaction_id  String,
    user_id         String,
    merchant_id     Nullable(String),
    tx_type         LowCardinality(String),
    status          LowCardinality(String),
    failure_reason  LowCardinality(Nullable(String)),
    amount          Int64,
    currency        LowCardinality(String),
    payment_method  LowCardinality(String),
    channel         LowCardinality(String),
    city            LowCardinality(String),
    device_id       String,
    ip              String,
    event_time      DateTime64(3, 'UTC'),
    produced_at     DateTime64(3, 'UTC'),
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (toStartOfMinute(event_time), tx_type, event_id);
