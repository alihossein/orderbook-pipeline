-- History of the book: one row per market per refresh (see 110).
--
-- snapshot_at  wall-clock time the refresh ran. Drives partitioning, TTL and the
--              current-book freshness check ("is this market still being computed?").
-- as_of        stream watermark the book reflects (data time). In production it trails
--              snapshot_at by the pipeline lag; in a replay of old data it is far behind.
--              Charting by as_of shows the market's day; snapshot_at shows our own uptime.
--
-- Partitioning: by day of snapshot_at. A day-range query reads only those days' parts,
--   and expired days are dropped as whole partitions, which is cheap.
-- Order key: (market_id, snapshot_at). Queries are almost always "one market, a time range".
-- Retention: 30 days. At a 5 s cadence that is 36 markets * 17,280 = ~622k rows per day.
--   TTL is on snapshot_at, a wall-clock column, on purpose: a TTL on as_of would delete a
--   replay of old data the moment it was written.
--
-- Money is stored as Decimal(38, 8): the view computes notional at 25 dp, which costs
-- 32 bytes per value; 8 dp is finer than either quote currency needs.

CREATE TABLE IF NOT EXISTS orderbook.book_snapshots
(
    snapshot_at            DateTime64(3, 'Asia/Tehran'),
    as_of                  DateTime64(3, 'Asia/Tehran'),
    market_id              UInt16,
    market                 LowCardinality(String),
    quote_ccy              LowCardinality(String),
    book_status            LowCardinality(String),
    is_crossed             UInt8,
    n_bid_levels           UInt32,
    n_ask_levels           UInt32,
    best_bid               Nullable(Decimal(38, 7)),
    best_ask               Nullable(Decimal(38, 7)),
    second_bid             Nullable(Decimal(38, 7)),
    second_ask             Nullable(Decimal(38, 7)),
    spread                 Nullable(Decimal(38, 7)),
    spread_rel             Nullable(Float64),
    bid_gap                Nullable(Decimal(38, 7)),
    ask_gap                Nullable(Decimal(38, 7)),
    bid_depth              Map(String, Tuple(levels UInt32, notional Decimal(38, 8))),
    ask_depth              Map(String, Tuple(levels UInt32, notional Decimal(38, 8))),
    fill_impact_bid        Map(UInt64, Nullable(Float64)),
    fill_impact_ask        Map(UInt64, Nullable(Float64)),
    bids                   Array(Tuple(price Decimal(38, 7), size_quote Decimal(38, 8))),
    asks                   Array(Tuple(price Decimal(38, 7), size_quote Decimal(38, 8))),
    stale_orders_excluded  UInt32
)
ENGINE = MergeTree
PARTITION BY toDate(snapshot_at)
ORDER BY (market_id, snapshot_at)
TTL toDateTime(snapshot_at) + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;
