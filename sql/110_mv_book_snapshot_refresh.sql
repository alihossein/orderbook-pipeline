-- Recompute the book on a schedule and append it to the history.
--
-- A refreshable materialized view runs its SELECT every 5 seconds, whatever happens to
-- the input, and APPENDs the result to book_snapshots (it never replaces old rows).
--
-- Why 5 seconds: the brief asks for metrics "refreshed every few seconds". One
-- recomputation reads the whole mirror with FINAL; measured on this sample it takes
-- ~70-130 ms and ~70 MiB of memory, i.e. about 2% of one core at this cadence. The cost
-- grows with the mirror, not with traffic, which is why the mirror needs retention.
-- 1 s would be 5x the cost and 5x the history for a change no chart can show; 30 s
-- would make the "current" book visibly late against a fast market.
--
-- No snapshot is written before the mirror holds any data (as_of IS NULL).

CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook.mv_book_snapshot_refresh
REFRESH EVERY 5 SECOND
APPEND TO orderbook.book_snapshots
AS
SELECT
    now64(3, 'Asia/Tehran')         AS snapshot_at,
    assumeNotNull(as_of)            AS as_of,
    market_id,
    market,
    quote_ccy,
    book_status,
    ifNull(is_crossed, 0)           AS is_crossed,
    n_bid_levels,
    n_ask_levels,
    best_bid,
    best_ask,
    second_bid,
    second_ask,
    spread,
    spread_rel,
    bid_gap,
    ask_gap,
    bid_depth,
    ask_depth,
    fill_impact_bid,
    fill_impact_ask,
    bids,
    asks,
    stale_orders_excluded
FROM orderbook.book_metrics
WHERE as_of IS NOT NULL;
