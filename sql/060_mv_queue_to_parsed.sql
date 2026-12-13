-- Parse and validate every Kafka message. Created last: as soon as this view
-- exists, ClickHouse starts consuming the topic, so every target must exist first.
--
-- Validation is strict on purpose. A message is valid only if every field the
-- pipeline uses is present and well-formed. Money strings must be plain decimals
-- with no more digits than the column holds (price <= 7 dp, amounts <= 18 dp):
-- toDecimal*OrNull would otherwise truncate extra digits silently.
-- The first rule that fails is recorded as the error.

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook.mv_queue_to_parsed
TO orderbook.order_events_parsed
AS
WITH
    isValidJSON(raw)                                       AS is_json,
    JSONExtract(raw, 'id', 'Nullable(UInt64)')             AS j_id,
    JSONExtract(raw, '__LSN', 'Nullable(UInt64)')          AS j_lsn,
    JSONExtractString(raw, '__op')                         AS j_op,
    JSONExtract(raw, 'market_id', 'Nullable(UInt16)')      AS j_market_id,
    JSONExtract(raw, 'user_id', 'Nullable(UInt64)')        AS j_user_id,
    JSONExtractString(raw, 'type')                         AS j_type,
    JSONExtractString(raw, 'mode')                         AS j_mode,
    JSONExtractString(raw, 'state')                        AS j_state,
    JSONExtractString(raw, 'price')                        AS s_price,
    JSONExtractString(raw, 'amount1')                      AS s_amount1,
    JSONExtractString(raw, 'amount2')                      AS s_amount2,
    JSONExtractString(raw, 'exchanged1')                   AS s_exchanged1,
    JSONExtractString(raw, 'exchanged2')                   AS s_exchanged2,
    JSONExtract(raw, 'bot', 'Nullable(Bool)')              AS j_bot,
    JSONExtract(raw, 'req_to_cancel', 'Nullable(Bool)')    AS j_req_to_cancel,
    JSONExtract(raw, 'settled_in_match', 'Nullable(Bool)') AS j_settled,
    JSONExtract(raw, 'is_from_api', 'Nullable(Bool)')      AS j_is_from_api,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'created_at'), 3, 'Asia/Tehran') AS j_created_at,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'updated_at'), 3, 'Asia/Tehran') AS j_updated_at,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'closed_at'), 3, 'Asia/Tehran')  AS j_closed_at,
    JSONExtract(raw, '__EVENT_TS', 'Nullable(Int64)')       AS j_event_ms,
    JSONExtract(raw, '__KAFKA_EVENT_TS', 'Nullable(Int64)') AS j_kafka_event_ms,
    '^[0-9]{1,31}(\\.[0-9]{1,7})?$'                         AS price_re,
    '^[0-9]{1,20}(\\.[0-9]{1,18})?$'                        AS amount_re
SELECT
    multiIf(
        NOT is_json,                                   'invalid_json',
        j_id IS NULL,                                  'bad:id',
        j_lsn IS NULL,                                 'bad:__LSN',
        j_op NOT IN ('c', 'u', 'd', 'r'),              'bad:__op',
        j_market_id IS NULL,                           'bad:market_id',
        j_user_id IS NULL,                             'bad:user_id',
        j_type NOT IN ('buy', 'sell'),                 'bad:type',
        j_mode NOT IN ('limit', 'market', 'stop_limit', 'oco'), 'bad:mode',
        j_state NOT IN ('active', 'closed'),           'bad:state',
        NOT match(s_price, price_re),                  'bad:price',
        NOT match(s_amount1, amount_re),               'bad:amount1',
        NOT match(s_amount2, amount_re),               'bad:amount2',
        NOT match(s_exchanged1, amount_re),            'bad:exchanged1',
        NOT match(s_exchanged2, amount_re),            'bad:exchanged2',
        j_bot IS NULL,                                 'bad:bot',
        j_req_to_cancel IS NULL,                       'bad:req_to_cancel',
        j_settled IS NULL,                             'bad:settled_in_match',
        j_is_from_api IS NULL,                         'bad:is_from_api',
        j_created_at IS NULL,                          'bad:created_at',
        j_updated_at IS NULL,                          'bad:updated_at',
        j_event_ms IS NULL,                            'bad:__EVENT_TS',
        j_kafka_event_ms IS NULL,                      'bad:__KAFKA_EVENT_TS',
        ''
    ) AS error,
    raw,

    ifNull(j_id, 0)                                   AS id,
    ifNull(j_market_id, 0)                            AS market_id,
    ifNull(j_lsn, 0)                                  AS lsn,
    j_op                                              AS op,
    j_type                                            AS type,
    j_mode                                            AS mode,
    j_state                                           AS state,
    toDecimal128OrZero(s_price, 7)                    AS price,
    toDecimal128OrZero(s_amount1, 18)                 AS amount1,
    toDecimal128OrZero(s_amount2, 18)                 AS amount2,
    toDecimal128OrZero(s_exchanged1, 18)              AS exchanged1,
    toDecimal128OrZero(s_exchanged2, 18)              AS exchanged2,
    ifNull(j_user_id, 0)                              AS user_id,
    JSONExtractString(raw, 'service')                 AS service,
    ifNull(j_bot, false)                              AS bot,
    JSONExtractString(raw, 'bot_type')                AS bot_type,
    ifNull(j_req_to_cancel, false)                    AS req_to_cancel,
    ifNull(j_settled, false)                          AS settled_in_match,
    ifNull(j_is_from_api, false)                      AS is_from_api,
    JSONExtractString(raw, 'symbol')                  AS symbol,
    ifNull(j_created_at, toDateTime64(0, 3, 'Asia/Tehran')) AS created_at,
    ifNull(j_updated_at, toDateTime64(0, 3, 'Asia/Tehran')) AS updated_at,
    j_closed_at                                       AS closed_at,
    fromUnixTimestamp64Milli(ifNull(j_event_ms, 0), 'Asia/Tehran')       AS event_ts,
    fromUnixTimestamp64Milli(ifNull(j_kafka_event_ms, 0), 'Asia/Tehran') AS kafka_event_ts,

    _topic                                            AS kafka_topic,
    _partition                                        AS kafka_partition,
    _offset                                           AS kafka_offset,
    ifNull(_key, '')                                  AS kafka_key,
    toTimeZone(_timestamp_ms, 'Asia/Tehran')          AS kafka_ts,
    now64(3, 'Asia/Tehran')                           AS received_at
FROM orderbook.order_queue;
