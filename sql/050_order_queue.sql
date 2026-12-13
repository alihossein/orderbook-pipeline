-- Kafka queue table: a consumer, not storage. Each message is read as one raw
-- String (RawBLOB), so no message can fail at the format level, not even binary
-- garbage. All parsing happens in SQL (060), where failures become dead-letter
-- rows instead of consumer errors.
--
-- Delivery is at-least-once: offsets are committed after the block has been
-- written to the target tables, so a crash can re-deliver a block. Both targets
-- are idempotent (the mirror dedups on (market_id, id) by lsn, the dead letter
-- on (topic, partition, offset)).
--
-- A new consumer group starts from the earliest offset, so the whole topic is
-- read the first time this table is created.

CREATE TABLE IF NOT EXISTS orderbook.order_queue
(
    raw String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'order_order',
    kafka_group_name = 'clickhouse-order-mirror',
    kafka_format = 'RawBLOB',
    kafka_num_consumers = 1,          -- topic has 3 partitions; 1 is plenty for the sample
    kafka_max_block_size = 65536,
    kafka_flush_interval_ms = 1000;   -- flush at least every second: keeps lag low
