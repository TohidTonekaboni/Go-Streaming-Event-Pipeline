CREATE DATABASE IF NOT EXISTS events;

CREATE TABLE IF NOT EXISTS events.user_events
(
    event_id    String,
    user_id     String,
    event_type  LowCardinality(String),
    payload     String,
    event_time  DateTime64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time);