CREATE TABLE IF NOT EXISTS events.user_events_queue
(
    event_id    String,
    user_id     String,
    event_type  String,
    payload     String,
    event_time  DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-1:9092,kafka-2:9092',
    kafka_topic_list = 'user-events',
    kafka_group_name = 'clickhouse-user-events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS events.user_events_mv
TO events.user_events AS
SELECT * FROM events.user_events_queue;