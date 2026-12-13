-- Order mirror: one row per version of every order, converging to one row per order.
--
-- Dedup key (sorting key): (market_id, id). One order never changes market, and
--   putting market_id first keeps each market's orders physically together, which
--   is what the book query reads.
-- Version column: lsn (__LSN, the source commit sequence). On merge, the row with
--   the highest lsn wins, regardless of arrival order. updated_at, __EVENT_TS and
--   __KAFKA_EVENT_TS are NOT used: in this data they disagree with commit order.
-- is_deleted: 1 for Debezium deletes (op = 'd'). With FINAL, an order whose latest
--   version is a delete disappears.
--
-- Money: Decimal, never Float. Precision matches the source (price 7 dp, amounts 18 dp).
-- Time: every timestamp column names Asia/Tehran explicitly, independent of the
--   server time zone (which is UTC).
--
-- No partitioning and no TTL yet: background merges never cross partitions, so the
-- versions of an order must share one partition or the old ones are never removed
-- (FINAL still reads across partitions, but pays for it on every query, and dropping
-- a partition could bring a closed order back). Retention is decided in a later
-- migration.

CREATE TABLE IF NOT EXISTS orderbook.order_mirror
(
    id                UInt64,
    market_id         UInt16,
    lsn               UInt64,
    op                LowCardinality(String),
    is_deleted        UInt8,

    type              LowCardinality(String),   -- buy = bid, sell = ask
    mode              LowCardinality(String),   -- limit, market, stop_limit, oco
    state             LowCardinality(String),   -- active, closed

    price             Decimal(38, 7),
    amount1           Decimal(38, 18),          -- base ordered
    amount2           Decimal(38, 18),          -- quote ordered
    exchanged1        Decimal(38, 18),          -- base filled
    exchanged2        Decimal(38, 18),          -- quote filled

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
    event_ts          DateTime64(3, 'Asia/Tehran'),  -- __EVENT_TS: source commit time
    kafka_event_ts    DateTime64(3, 'Asia/Tehran'),  -- __KAFKA_EVENT_TS: broker append time

    kafka_partition   UInt32,
    kafka_offset      UInt64,
    ingested_at       DateTime64(3, 'Asia/Tehran')
)
ENGINE = ReplacingMergeTree(lsn, is_deleted)
ORDER BY (market_id, id);
