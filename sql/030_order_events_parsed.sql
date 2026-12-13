-- Parsed events: a Null-engine table. It stores nothing; it only exists so that
-- parsing and validation are written once (in 060) and two views can fan out
-- from it: valid rows to the mirror (040), invalid rows to the dead letter (041).
--
-- Columns hold safe defaults for invalid rows; only rows with error = '' are trusted.

CREATE TABLE IF NOT EXISTS orderbook.order_events_parsed
(
    error             String,                   -- '' = valid, otherwise the failed rule
    raw               String,

    id                UInt64,
    market_id         UInt16,
    lsn               UInt64,
    op                LowCardinality(String),
    type              LowCardinality(String),
    mode              LowCardinality(String),
    state             LowCardinality(String),
    price             Decimal(38, 7),
    amount1           Decimal(38, 18),
    amount2           Decimal(38, 18),
    exchanged1        Decimal(38, 18),
    exchanged2        Decimal(38, 18),
    user_id           UInt64,
    service           LowCardinality(String),
    bot               Bool,
    bot_type          LowCardinality(String),
    req_to_cancel     Bool,
    settled_in_match  Bool,
    is_from_api       Bool,
    symbol            LowCardinality(String),
    created_at        DateTime64(3, 'Asia/Tehran'),
    updated_at        DateTime64(3, 'Asia/Tehran'),
    closed_at         Nullable(DateTime64(3, 'Asia/Tehran')),
    event_ts          DateTime64(3, 'Asia/Tehran'),
    kafka_event_ts    DateTime64(3, 'Asia/Tehran'),

    kafka_topic       LowCardinality(String),
    kafka_partition   UInt32,
    kafka_offset      UInt64,
    kafka_key         String,
    kafka_ts          Nullable(DateTime64(3, 'Asia/Tehran')),
    received_at       DateTime64(3, 'Asia/Tehran')
)
ENGINE = Null;
