-- Dead letter: every message that failed validation, kept verbatim so it can be
-- inspected and replayed. The consumer never stops on a bad message; it lands here.
--
-- Idempotency: a Kafka message is identified by (topic, partition, offset). If the
-- consumer re-reads a block after a crash, the duplicate collapses on merge.
--
-- Retention: 30 days after it was received. received_at is wall-clock time, so the
-- TTL behaves the same on replayed historical data as on live data.

CREATE TABLE IF NOT EXISTS orderbook.order_dead_letter
(
    received_at      DateTime64(3, 'Asia/Tehran'),
    error            LowCardinality(String),   -- first validation rule that failed
    raw              String,                    -- message exactly as received
    kafka_topic      LowCardinality(String),
    kafka_partition  UInt32,
    kafka_offset     UInt64,
    kafka_key        String,
    kafka_ts         Nullable(DateTime64(3, 'Asia/Tehran'))
)
ENGINE = ReplacingMergeTree
ORDER BY (kafka_topic, kafka_partition, kafka_offset)
TTL toDateTime(received_at) + INTERVAL 30 DAY;
