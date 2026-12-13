-- Invalid events go to the dead letter, verbatim.

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook.mv_parsed_to_dead_letter
TO orderbook.order_dead_letter
AS
SELECT
    received_at, error, raw,
    kafka_topic, kafka_partition, kafka_offset, kafka_key, kafka_ts
FROM orderbook.order_events_parsed
WHERE error != '';
