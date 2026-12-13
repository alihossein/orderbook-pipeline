-- Valid events go to the mirror.

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook.mv_parsed_to_mirror
TO orderbook.order_mirror
AS
SELECT
    id, market_id, lsn, op,
    toUInt8(op = 'd') AS is_deleted,
    type, mode, state,
    price, amount1, amount2, exchanged1, exchanged2,
    user_id, service, bot, bot_type, req_to_cancel, settled_in_match, is_from_api, symbol,
    created_at, updated_at, closed_at, event_ts, kafka_event_ts,
    kafka_partition, kafka_offset,
    received_at AS ingested_at
FROM orderbook.order_events_parsed
WHERE error = '';
